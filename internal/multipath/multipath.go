package multipath

import (
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Lihaila/skylarp/internal/frame"
)

const (
	MaxPaths           = 16
	defaultInitialRTT  = 80 * time.Millisecond
	pathDeadTimeout    = 20 * time.Second
	minRTTWindow       = 10 * time.Second
)

// Path represents one UDP transport path within a single logical skylarp session.
type Path struct {
	ID         uint8
	mu         sync.RWMutex
	remoteAddr *net.UDPAddr
	conn       net.PacketConn // non-nil on client side

	// RTT telemetry (RFC 6298)
	srtt      time.Duration
	rttVar    time.Duration
	minRTT    time.Duration
	minRTTAt  time.Time
	hasRTT    bool

	// Loss telemetry (sender-side view reported by peer, 0.0..1.0)
	txLossRate float64
	// Receiver-side loss tracking for reporting back to peer
	rxTotal    uint32
	rxLost     uint32
	rxMaxSeq   uint64
	rxSeenInit bool

	txPkts     atomic.Uint64
	txBytes    atomic.Uint64
	rxPkts     atomic.Uint64
	rxBytes    atomic.Uint64
	lastRxNano atomic.Int64
	lastTxNano atomic.Int64
}

func newPath(id uint8, conn net.PacketConn, remote *net.UDPAddr) *Path {
	p := &Path{
		ID:         id,
		conn:       conn,
		remoteAddr: remote,
		srtt:       defaultInitialRTT,
		rttVar:     defaultInitialRTT / 2,
		minRTT:     defaultInitialRTT,
		minRTTAt:   time.Now(),
	}
	p.lastRxNano.Store(time.Now().UnixNano())
	return p
}

func (p *Path) RemoteAddr() *net.UDPAddr {
	p.mu.RLock()
	a := p.remoteAddr
	p.mu.RUnlock()
	return a
}

func (p *Path) SetRemoteAddr(addr *net.UDPAddr) {
	p.mu.Lock()
	p.remoteAddr = addr
	p.mu.Unlock()
}

func (p *Path) Conn() net.PacketConn {
	p.mu.RLock()
	c := p.conn
	p.mu.RUnlock()
	return c
}

func (p *Path) SetConn(conn net.PacketConn) {
	p.mu.Lock()
	old := p.conn
	p.conn = conn
	p.mu.Unlock()
	if old != nil && old != conn {
		_ = old.Close()
	}
}

func (p *Path) UpdateRTT(sample time.Duration, now time.Time) {
	if sample <= 0 || sample > 10*time.Second {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.hasRTT {
		p.hasRTT = true
		p.srtt = sample
		p.rttVar = sample / 2
		p.minRTT = sample
		p.minRTTAt = now
		return
	}
	diff := p.srtt - sample
	if diff < 0 {
		diff = -diff
	}
	p.rttVar = (3*p.rttVar + diff) / 4
	p.srtt = (7*p.srtt + sample) / 8
	if sample < p.minRTT || now.Sub(p.minRTTAt) > minRTTWindow {
		p.minRTT = sample
		p.minRTTAt = now
	}
}

func (p *Path) UpdatePeerLoss(lossQ16 uint16) {
	sample := float64(lossQ16) / 65535.0
	p.mu.Lock()
	if p.txLossRate == 0 {
		p.txLossRate = sample
	} else {
		p.txLossRate = 0.5*p.txLossRate + 0.5*sample
	}
	p.mu.Unlock()
}

func (p *Path) RecordRx(bytes int, now time.Time) {
	p.rxPkts.Add(1)
	p.rxBytes.Add(uint64(bytes))
	p.lastRxNano.Store(now.UnixNano())
}

func (p *Path) RecordTx(bytes int, now time.Time) {
	p.txPkts.Add(1)
	p.txBytes.Add(uint64(bytes))
	p.lastTxNano.Store(now.UnixNano())
}

func (p *Path) Metrics() (srtt, rttVar, minRTT time.Duration, loss float64, alive bool) {
	p.mu.RLock()
	srtt = p.srtt
	rttVar = p.rttVar
	minRTT = p.minRTT
	loss = p.txLossRate
	p.mu.RUnlock()
	lastRx := time.Unix(0, p.lastRxNano.Load())
	alive = time.Since(lastRx) < pathDeadTimeout
	return
}

// Manager manages all UDP paths of a single session and performs adaptive scheduling.
type Manager struct {
	mu    sync.RWMutex
	paths []*Path
	byID  [MaxPaths]*Path

	// Session-level RX packet loss tracker using a 128-packet reorder-tolerant bitmap
	rxMu       sync.Mutex
	rxInit     bool
	rxMaxSeq   uint64
	rxBitmap   [2]uint64 // covers [rxMaxSeq-127 .. rxMaxSeq]
	rxEvaluated uint64
	rxLostEval  uint64
	rxLossEWMA float64

	rrCounter atomic.Uint64
}

func NewManager() *Manager {
	return &Manager{}
}

// AddPath registers or updates a path by ID.
func (m *Manager) AddPath(id uint8, conn net.PacketConn, remote *net.UDPAddr) *Path {
	if int(id) >= MaxPaths {
		id = id % MaxPaths
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing := m.byID[id]; existing != nil {
		if remote != nil {
			existing.SetRemoteAddr(remote)
		}
		if conn != nil {
			existing.SetConn(conn)
		}
		return existing
	}
	p := newPath(id, conn, remote)
	m.byID[id] = p
	m.paths = append(m.paths, p)
	return p
}

// GetPath returns the path with the given ID, or nil.
func (m *Manager) GetPath(id uint8) *Path {
	if int(id) >= MaxPaths {
		return nil
	}
	m.mu.RLock()
	p := m.byID[id]
	m.mu.RUnlock()
	return p
}

// AllPaths returns a snapshot slice of all registered paths.
func (m *Manager) AllPaths() []*Path {
	m.mu.RLock()
	out := make([]*Path, len(m.paths))
	copy(out, m.paths)
	m.mu.RUnlock()
	return out
}

// RecordSessionRx updates the receiver's observed packet loss estimator from monotonic session seqs.
func (m *Manager) RecordSessionRx(pathID uint8, seq uint64, bytes int, remote *net.UDPAddr, now time.Time) *Path {
	p := m.GetPath(pathID)
	if p == nil && remote != nil {
		p = m.AddPath(pathID, nil, remote)
	}
	if p != nil {
		if remote != nil {
			p.SetRemoteAddr(remote)
		}
		p.RecordRx(bytes, now)
	}

	m.rxMu.Lock()
	if !m.rxInit {
		m.rxInit = true
		m.rxMaxSeq = seq
		m.rxBitmap[(seq/64)%2] = uint64(1) << (seq % 64)
	} else if seq > m.rxMaxSeq {
		// Retire slots falling off the 128-packet trailing edge: any 0-bit was genuinely lost!
		advance := seq - m.rxMaxSeq
		if advance > 256 {
			advance = 256
		}
		for step := uint64(1); step <= advance; step++ {
			cur := m.rxMaxSeq + step
			if cur >= 128 {
				oldSeq := cur - 128
				w := (oldSeq / 64) % 2
				bit := uint64(1) << (oldSeq % 64)
				m.rxEvaluated++
				if (m.rxBitmap[w] & bit) == 0 {
					m.rxLostEval++
				}
				m.rxBitmap[w] &^= bit
			}
		}
		m.rxMaxSeq = seq
		m.rxBitmap[(seq/64)%2] |= uint64(1) << (seq % 64)
		if m.rxEvaluated >= 64 {
			sample := float64(m.rxLostEval) / float64(m.rxEvaluated)
			if m.rxLossEWMA == 0 {
				m.rxLossEWMA = sample
			} else {
				m.rxLossEWMA = 0.65*m.rxLossEWMA + 0.35*sample
			}
			m.rxEvaluated = 0
			m.rxLostEval = 0
		}
	} else if m.rxMaxSeq-seq < 128 {
		m.rxBitmap[(seq/64)%2] |= uint64(1) << (seq % 64)
	}
	m.rxMu.Unlock()
	return p
}

// RxLossQ16 returns our current measured inbound loss rate scaled to [0, 65535] for peer feedback.
func (m *Manager) RxLossQ16() uint16 {
	m.rxMu.Lock()
	loss := m.rxLossEWMA
	if loss == 0 && m.rxEvaluated >= 16 {
		loss = float64(m.rxLostEval) / float64(m.rxEvaluated)
	}
	m.rxMu.Unlock()
	if loss < 0 {
		loss = 0
	}
	if loss > 1 {
		loss = 1
	}
	return uint16(math.Round(loss * 65535.0))
}

// BuildPathStats builds a compact PathStats report for peer feedback.
func (m *Manager) BuildPathStats() []frame.PathStatEntry {
	paths := m.AllPaths()
	lossQ16 := m.RxLossQ16()
	out := make([]frame.PathStatEntry, 0, len(paths))
	for _, p := range paths {
		out = append(out, frame.PathStatEntry{
			PathID:  p.ID,
			RxPkts:  uint32(p.rxPkts.Load()),
			LossQ16: lossQ16,
		})
	}
	return out
}

// PickBulk selects the next path for bulk stream/data packets using loss-and-RTT-weighted striping.
func (m *Manager) PickBulk() *Path {
	m.mu.RLock()
	paths := m.paths
	m.mu.RUnlock()

	n := len(paths)
	if n == 0 {
		return nil
	}
	if n == 1 {
		return paths[0]
	}

	var scores [MaxPaths]float64
	var total float64
	var bestAlive *Path
	var bestScore float64 = -1

	for i, p := range paths {
		srtt, _, _, loss, alive := p.Metrics()
		if !alive {
			scores[i] = 0.01 // tiny probe weight so recovered paths rejoin
		} else {
			surv := 1.0 - loss
			if surv < 0.05 {
				surv = 0.05
			}
			rttMs := float64(srtt.Milliseconds())
			if rttMs < 5 {
				rttMs = 5
			}
			sc := (surv * surv * surv) / (rttMs / 50.0)
			if sc < 0.02 {
				sc = 0.02
			}
			scores[i] = sc
			if sc > bestScore {
				bestScore = sc
				bestAlive = p
			}
		}
		total += scores[i]
	}

	if total <= 0 {
		if bestAlive != nil {
			return bestAlive
		}
		return paths[0]
	}

	// Deterministic low-overhead weighted stride using golden-ratio hash on rrCounter
	tick := m.rrCounter.Add(1)
	frac := float64((tick*2654435761)&0xffff) / 65536.0
	target := frac * total
	var acc float64
	for i, p := range paths {
		acc += scores[i]
		if acc >= target {
			return p
		}
	}
	return paths[n-1]
}

// PickControl returns the best 1 path (or top 2 paths if loss > 3%) for latency-critical control frames.
func (m *Manager) PickControl() []*Path {
	m.mu.RLock()
	paths := m.paths
	m.mu.RUnlock()

	if len(paths) == 0 {
		return nil
	}
	if len(paths) == 1 {
		return []*Path{paths[0]}
	}

	var first, second *Path
	bestCost := math.MaxFloat64
	secondCost := math.MaxFloat64
	bestLoss := 0.0

	for _, p := range paths {
		srtt, _, _, loss, alive := p.Metrics()
		cost := float64(srtt.Milliseconds()) * (1.0 + 6.0*loss)
		if !alive {
			cost += 10000
		}
		if cost < bestCost {
			second = first
			secondCost = bestCost
			first = p
			bestCost = cost
			bestLoss = loss
		} else if cost < secondCost {
			second = p
			secondCost = cost
		}
	}
	if bestLoss > 0.03 && second != nil {
		return []*Path{first, second}
	}
	return []*Path{first}
}

// AggregateTelemetry returns (minRTT, srtt, rttVar, avgLoss) across alive paths.
func (m *Manager) AggregateTelemetry() (minRTT, srtt, rttVar time.Duration, avgLoss float64) {
	m.mu.RLock()
	paths := m.paths
	m.mu.RUnlock()

	if len(paths) == 0 {
		return defaultInitialRTT, defaultInitialRTT, defaultInitialRTT / 2, 0
	}

	minRTT = time.Hour
	var sumSRTT, sumVar time.Duration
	var sumLoss float64
	aliveCnt := 0

	for _, p := range paths {
		s, v, mr, l, alive := p.Metrics()
		if !alive {
			continue
		}
		aliveCnt++
		if mr < minRTT {
			minRTT = mr
		}
		sumSRTT += s
		sumVar += v
		sumLoss += l
	}
	if aliveCnt == 0 {
		s, v, mr, l, _ := paths[0].Metrics()
		return mr, s, v, l
	}
	return minRTT, sumSRTT / time.Duration(aliveCnt), sumVar / time.Duration(aliveCnt), sumLoss / float64(aliveCnt)
}

// CloseAll closes all client-owned UDP sockets.
func (m *Manager) CloseAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.paths {
		if c := p.Conn(); c != nil {
			_ = c.Close()
		}
	}
}
