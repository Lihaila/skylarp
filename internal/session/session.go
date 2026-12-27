package session

import (
	"context"
	"crypto/cipher"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	scrypto "github.com/Lihaila/skylarp/internal/crypto"
	"github.com/Lihaila/skylarp/internal/fec"
	"github.com/Lihaila/skylarp/internal/frame"
	"github.com/Lihaila/skylarp/internal/mimic"
	"github.com/Lihaila/skylarp/internal/multipath"
	"github.com/Lihaila/skylarp/internal/profile"
	"github.com/Lihaila/skylarp/internal/shaper"
	"github.com/Lihaila/skylarp/internal/stream"
)

const (
	defaultKeepalive   = 15 * time.Second
	defaultIdleTimeout = 120 * time.Second
	pqChunkSize        = 400
)

var (
	ErrSessionClosed = errors.New("skylarp: session closed")
	ErrDialRejected  = errors.New("skylarp: remote rejected stream")
)

// Options configures a Session instance (used on both client and server).
type Options struct {
	IsClient       bool
	Mode           mimic.Mode
	ObfsAES        cipher.Block
	FECEnabled     bool
	FECGenSize     int
	FECMinRepairs  int
	FECTargetLoss  float64
	HARQEnabled    bool
	EnablePQ       bool
	EnableCalib    bool
	InitialMTU     int
	MaxRateBps     float64 // outbound stream pacing ceiling (bytes/sec)
	MaxStreamWin   uint32
	Keepalive      time.Duration
	IdleTimeout    time.Duration
	SendPacketFn   func(path *multipath.Path, wire []byte) error
	OnIncomingSYN  func(s *Session, st *stream.Stream, addr frame.Addr) error
	OnIncomingUDP  func(s *Session, assocID uint32, addr frame.Addr, data []byte)
	OnClosed       func(sessionID [8]byte)
	LocalAddr      net.Addr
	RemoteAddr     net.Addr
}

// Stats holds live session telemetry.
type Stats struct {
	SessionID [8]byte
	PQActive  bool
	Paths     int
	MinRTT    time.Duration
	SRTT      time.Duration
	LossRate  float64
	PMTU      int
	DropMin   int
	DropMax   int
	Streams   int
	TxBytes   uint64
	RxBytes   uint64
}

// Session is the central bidirectional skylarp transport state machine.
type Session struct {
	opts    Options
	cipher  *scrypto.SessionCipher
	paths   *multipath.Manager
	shaper  *shaper.Shaper
	fecEnc  *fec.Encoder
	fecDec  *fec.Decoder

	// Streams
	streamMu    sync.RWMutex
	streams     map[uint32]*stream.Stream
	synWaiters  map[uint32]chan uint8
	nextStream  atomic.Uint32
	globalMem   atomic.Int64

	// Client-side UDP associations
	udpMu       sync.RWMutex
	udpAssocs   map[uint32]*UDPConn
	nextAssoc   atomic.Uint32

	// Async ML-KEM-768 post-quantum upgrade state
	pqMu        sync.Mutex
	pqInit      *scrypto.PQInitiator
	pqChunks    map[uint8][]byte
	pqTotal     uint8
	pqRespCT    []byte // cached server ciphertext for retrying if PQResp chunks were lost
	pqDone      atomic.Bool

	// Shaper probe state
	probeCounter atomic.Uint32
	calibDone    atomic.Bool

	// Activity & lifecycle
	lastActive atomic.Int64
	txBytes    atomic.Uint64
	rxBytes    atomic.Uint64
	closed     atomic.Bool
	closeOnce  sync.Once
	doneCh     chan struct{}
	bufPool    sync.Pool
}

func New(c *scrypto.SessionCipher, paths *multipath.Manager, opts Options) *Session {
	if opts.Keepalive <= 0 {
		opts.Keepalive = defaultKeepalive
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = defaultIdleTimeout
	}
	if opts.MaxStreamWin == 0 {
		opts.MaxStreamWin = profile.DefaultStreamWindow
	}
	if opts.InitialMTU <= 0 {
		opts.InitialMTU = shaper.DefaultMTU
	}
	s := &Session{
		opts:       opts,
		cipher:     c,
		paths:      paths,
		shaper:     shaper.New(opts.InitialMTU),
		streams:    make(map[uint32]*stream.Stream),
		synWaiters: make(map[uint32]chan uint8),
		udpAssocs:  make(map[uint32]*UDPConn),
		pqChunks:   make(map[uint8][]byte),
		doneCh:     make(chan struct{}),
		bufPool: sync.Pool{
			New: func() any {
				b := make([]byte, 0, profile.PacketPoolSize)
				return &b
			},
		},
	}
	if opts.FECEnabled {
		s.fecEnc = fec.NewEncoder(opts.FECGenSize, opts.FECMinRepairs, opts.FECTargetLoss)
		s.fecDec = fec.NewDecoder(opts.HARQEnabled)
	}
	s.lastActive.Store(time.Now().UnixNano())

	go s.maintenanceLoop()
	if opts.IsClient {
		if opts.EnablePQ {
			go s.startPQUpgrade()
		}
		if opts.EnableCalib {
			go s.runCalibration()
		}
	}
	return s
}

func (s *Session) ID() [8]byte { return s.cipher.SessionID }
func (s *Session) Paths() *multipath.Manager { return s.paths }
func (s *Session) IsClosed() bool { return s.closed.Load() }

// Stats returns a snapshot of live session telemetry.
func (s *Session) Stats() Stats {
	minRTT, srtt, _, loss := s.paths.AggregateTelemetry()
	dmin, dmax := s.shaper.DropWindow()
	s.streamMu.RLock()
	scnt := len(s.streams)
	s.streamMu.RUnlock()
	return Stats{
		SessionID: s.cipher.SessionID,
		PQActive:  s.cipher.IsPQActive(),
		Paths:     len(s.paths.AllPaths()),
		MinRTT:    minRTT,
		SRTT:      srtt,
		LossRate:  loss,
		PMTU:      s.shaper.PMTU(),
		DropMin:   dmin,
		DropMax:   dmax,
		Streams:   scnt,
		TxBytes:   s.txBytes.Load(),
		RxBytes:   s.rxBytes.Load(),
	}
}

// HandlePacket decrypts and dispatches a data packet (already unwrapped from outer obfs).
func (s *Session) HandlePacket(packet []byte, remote *net.UDPAddr) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	bp := s.bufPool.Get().(*[]byte)
	defer s.bufPool.Put(bp)

	plain, pathID, seq, err := s.cipher.Open(*bp, packet)
	if err != nil {
		return err
	}
	now := time.Now()
	s.lastActive.Store(now.UnixNano())
	s.rxBytes.Add(uint64(len(packet)))
	s.paths.RecordSessionRx(pathID, seq, len(packet), remote, now)

	return frame.Walk(plain, s)
}

// OpenStream opens a new reliable paced stream to addr (client -> server).
func (s *Session) OpenStream(ctx context.Context, addr frame.Addr) (*stream.Stream, error) {
	if s.closed.Load() {
		return nil, ErrSessionClosed
	}
	sid := s.nextStream.Add(1)
	st := s.createStream(sid)
	waitCh := make(chan uint8, 1)

	s.streamMu.Lock()
	s.streams[sid] = st
	s.synWaiters[sid] = waitCh
	s.streamMu.Unlock()

	defer func() {
		s.streamMu.Lock()
		delete(s.synWaiters, sid)
		s.streamMu.Unlock()
	}()

	synPayload := frame.AppendStreamSYN(nil, sid, addr)
	s.sendControlPayload(synPayload)

	// Retransmit SYN on packet loss until SYNACK arrives or ctx expires
	retryTicker := time.NewTicker(120 * time.Millisecond)
	defer retryTicker.Stop()

	for {
		select {
		case status := <-waitCh:
			if status != 0 {
				st.Close()
				return nil, ErrDialRejected
			}
			return st, nil
		case <-retryTicker.C:
			if s.closed.Load() {
				st.Close()
				return nil, ErrSessionClosed
			}
			s.sendControlPayload(synPayload)
		case <-ctx.Done():
			st.Reset(1)
			return nil, ctx.Err()
		case <-s.doneCh:
			st.Close()
			return nil, ErrSessionClosed
		}
	}
}

// SendUDP sends a UDP datagram through the adaptive FEC + HARQ pipeline (or raw if FEC disabled).
func (s *Session) SendUDP(assocID uint32, addr frame.Addr, data []byte) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	inner := frame.AppendUDPData(make([]byte, 0, len(data)+32), assocID, addr, data)
	if !s.opts.FECEnabled || s.fecEnc == nil {
		return s.sendBulkPayload(inner)
	}

	_, _, _, loss := s.paths.AggregateTelemetry()
	now := time.Now()
	genID, idx, repairs := s.fecEnc.AddSource(inner, loss, now)

	// Systematic source packet sent immediately (0 added latency)
	srcFrame := frame.AppendFECData(make([]byte, 0, len(inner)+10), genID, idx, inner)
	if err := s.sendBulkPayload(srcFrame); err != nil {
		return err
	}
	s.sendRepairs(repairs)
	return nil
}

func (s *Session) sendRepairs(repairs []fec.RepairPacket) {
	for _, r := range repairs {
		rf := frame.AppendFECRepair(make([]byte, 0, len(r.Coded)+12), r.GenID, r.K, r.RepairIdx, r.Seed, r.Coded)
		_ = s.sendBulkPayload(rf)
	}
}

func (s *Session) createStream(sid uint32) *stream.Stream {
	return stream.NewStream(sid, stream.TransportCallbacks{
		SendData: func(streamID uint32, offset uint64, fin bool, data []byte, redundant bool) {
			p := frame.AppendStreamDATA(make([]byte, 0, len(data)+20), streamID, offset, fin, data)
			if redundant {
				s.sendControlPayload(p)
			} else {
				_ = s.sendBulkPayload(p)
			}
		},
		SendSACK: func(streamID uint32, cumAck uint64, window uint32, ranges []frame.SACKRange) {
			p := frame.AppendStreamSACK(make([]byte, 0, 20+len(ranges)*16), streamID, cumAck, window, ranges)
			s.sendControlPayload(p)
		},
		SendRST: func(streamID uint32, code uint16) {
			p := frame.AppendStreamRST(make([]byte, 0, 8), streamID, code)
			s.sendControlPayload(p)
		},
		GetRTTLoss: func() (time.Duration, time.Duration, float64) {
			_, srtt, rttVar, loss := s.paths.AggregateTelemetry()
			return srtt, rttVar, loss
		},
		OnClosed: func(streamID uint32) {
			s.streamMu.Lock()
			delete(s.streams, streamID)
			s.streamMu.Unlock()
		},
		LocalAddr:  s.opts.LocalAddr,
		RemoteAddr: s.opts.RemoteAddr,
	}, s.opts.MaxRateBps, s.opts.MaxStreamWin, &s.globalMem)
}

func (s *Session) sendOnPath(path *multipath.Path, inner []byte, applyShaper bool) error {
	if path == nil || s.closed.Load() {
		return ErrSessionClosed
	}

	payload := inner
	if applyShaper {
		wireEst := len(inner) + scrypto.EnvelopeOverhead
		if s.opts.Mode == mimic.ModeTLS {
			wireEst += 5
		}
		if pad := s.shaper.PadBytes(wireEst); pad > 0 {
			payload = make([]byte, len(inner), len(inner)+pad+3)
			copy(payload, inner)
			payload = frame.AppendPad(payload, pad)
		}
	}

	bp := s.bufPool.Get().(*[]byte)
	defer s.bufPool.Put(bp)

	sealed, _ := s.cipher.Seal(*bp, payload, path.ID)
	wire := mimic.WrapDataPacket(s.opts.Mode, s.opts.ObfsAES, sealed)

	now := time.Now()
	path.RecordTx(len(wire), now)
	s.txBytes.Add(uint64(len(wire)))

	if s.opts.SendPacketFn != nil {
		return s.opts.SendPacketFn(path, wire)
	}
	if conn := path.Conn(); conn != nil {
		_, err := conn.WriteTo(wire, path.RemoteAddr())
		return err
	}
	return ErrSessionClosed
}

func (s *Session) sendBulkPayload(inner []byte) error {
	p := s.paths.PickBulk()
	if p == nil {
		return ErrSessionClosed
	}
	return s.sendOnPath(p, inner, true)
}

func (s *Session) sendControlPayload(inner []byte) {
	targets := s.paths.PickControl()
	for _, p := range targets {
		_ = s.sendOnPath(p, inner, true)
	}
}

func (s *Session) maintenanceLoop() {
	fastTick := time.NewTicker(10 * time.Millisecond)
	slowTick := time.NewTicker(300 * time.Millisecond)
	defer fastTick.Stop()
	defer slowTick.Stop()

	lastPing := time.Time{}
	lastStats := time.Time{}

	for {
		select {
		case <-s.doneCh:
			return
		case now := <-fastTick.C:
			// 1. Tick all active streams outside streamMu to prevent RLock->Lock deadlock on linger close!
			s.streamMu.RLock()
			var activeStreams []*stream.Stream
			if len(s.streams) > 0 {
				activeStreams = make([]*stream.Stream, 0, len(s.streams))
				for _, st := range s.streams {
					activeStreams = append(activeStreams, st)
				}
			}
			s.streamMu.RUnlock()
			for _, st := range activeStreams {
				st.Tick(now)
			}

			// 2. FEC idle flush + HARQ polling
			if s.opts.FECEnabled {
				minRTT, _, _, loss := s.paths.AggregateTelemetry()
				if s.fecEnc != nil {
					if repairs := s.fecEnc.FlushIfIdle(loss, now); len(repairs) > 0 {
						s.sendRepairs(repairs)
					}
				}
				if s.fecDec != nil {
					if reqs := s.fecDec.PollHARQ(now, minRTT); len(reqs) > 0 {
						var buf []byte
						for _, rq := range reqs {
							buf = frame.AppendHARQReq(buf, rq.GenID, rq.Deficit)
						}
						s.sendControlPayload(buf)
					}
				}
			}

		case now := <-slowTick.C:
			// Check idle timeout
			lastAct := time.Unix(0, s.lastActive.Load())
			if now.Sub(lastAct) > s.opts.IdleTimeout {
				s.Close()
				return
			}

			// Per-path ping + loss telemetry feedback:
			// Fast convergence (every 500ms when active, every Keepalive when idle)
			active := now.Sub(lastAct) < 5*time.Second
			pingInterval := s.opts.Keepalive
			if active {
				pingInterval = 500 * time.Millisecond
			}
			if s.opts.IsClient {
				if lastPing.IsZero() || now.Sub(lastPing) >= pingInterval {
					lastPing = now
					stats := s.paths.BuildPathStats()
					for _, p := range s.paths.AllPaths() {
						var buf []byte
						buf = frame.AppendPing(buf, now.UnixNano(), p.ID)
						if len(stats) > 0 {
							buf = frame.AppendPathStats(buf, stats)
						}
						_ = s.sendOnPath(p, buf, false)
					}
				}
			} else if active && (lastStats.IsZero() || now.Sub(lastStats) >= 500*time.Millisecond) {
				lastStats = now
				stats := s.paths.BuildPathStats()
				if len(stats) > 0 {
					buf := frame.AppendPathStats(nil, stats)
					s.sendControlPayload(buf)
				}
			}
		}
	}
}

// startPQUpgrade runs the non-blocking ML-KEM-768 post-quantum key exchange in the background.
func (s *Session) startPQUpgrade() {
	pqInit, ekBytes, err := scrypto.NewPQInitiator()
	if err != nil {
		return
	}
	s.pqMu.Lock()
	s.pqInit = pqInit
	s.pqMu.Unlock()

	total := (len(ekBytes) + pqChunkSize - 1) / pqChunkSize
	for attempt := 0; attempt < 5 && !s.pqDone.Load() && !s.closed.Load(); attempt++ {
		for i := 0; i < total; i++ {
			start := i * pqChunkSize
			end := start + pqChunkSize
			if end > len(ekBytes) {
				end = len(ekBytes)
			}
			buf := frame.AppendPQChunk(nil, frame.TypePQInit, uint8(i), uint8(total), ekBytes[start:end])
			s.sendControlPayload(buf)
		}
		select {
		case <-s.doneCh:
			return
		case <-time.After(400 * time.Millisecond):
		}
	}
}

// runCalibration probes PMTU and middlebox drop-window sizes asynchronously after startup.
func (s *Session) runCalibration() {
	// Wait briefly so initial handshake & path discovery settles
	select {
	case <-s.doneCh:
		return
	case <-time.After(250 * time.Millisecond):
	}
	for round := 0; round < 2; round++ {
		for _, targetWire := range shaper.ProbeSizes {
			if s.closed.Load() {
				return
			}
			overhead := scrypto.EnvelopeOverhead + 9 // 9 bytes for ProbeReq header
			if s.opts.Mode == mimic.ModeTLS {
				overhead += 5
			}
			padLen := targetWire - overhead
			if padLen < 0 {
				padLen = 0
			}
			pid := s.probeCounter.Add(1)
			buf := frame.AppendProbeReq(nil, pid, uint16(targetWire), padLen)
			s.shaper.RecordSent(targetWire)
			if p := s.paths.PickBulk(); p != nil {
				_ = s.sendOnPath(p, buf, false)
			}
		}
		select {
		case <-s.doneCh:
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
	s.shaper.Calibrate()
	s.calibDone.Store(true)
}

// Close terminates the session, all streams, and all UDP associations.
func (s *Session) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.doneCh)

		s.streamMu.Lock()
		streams := make([]*stream.Stream, 0, len(s.streams))
		for _, st := range s.streams {
			streams = append(streams, st)
		}
		s.streams = make(map[uint32]*stream.Stream)
		s.streamMu.Unlock()
		for _, st := range streams {
			st.OnRST(0)
		}

		s.udpMu.Lock()
		udps := make([]*UDPConn, 0, len(s.udpAssocs))
		for _, u := range s.udpAssocs {
			udps = append(udps, u)
		}
		s.udpAssocs = make(map[uint32]*UDPConn)
		s.udpMu.Unlock()
		for _, u := range udps {
			_ = u.Close()
		}

		if s.opts.IsClient {
			s.paths.CloseAll()
		}
		if s.opts.OnClosed != nil {
			s.opts.OnClosed(s.cipher.SessionID)
		}
	})
	return nil
}

// --- frame.Visitor implementation ---

func (s *Session) OnPing(tsNano int64, pathID uint8) {
	lossQ16 := s.paths.RxLossQ16()
	pong := frame.AppendPong(nil, tsNano, pathID, lossQ16)
	if p := s.paths.GetPath(pathID); p != nil {
		_ = s.sendOnPath(p, pong, false)
	} else {
		s.sendControlPayload(pong)
	}
}

func (s *Session) OnPong(echoTsNano int64, rxPathID uint8, rxLossQ16 uint16) {
	now := time.Now()
	rtt := time.Duration(now.UnixNano() - echoTsNano)
	if p := s.paths.GetPath(rxPathID); p != nil {
		p.UpdateRTT(rtt, now)
		p.UpdatePeerLoss(rxLossQ16)
	}
}

func (s *Session) OnPathStats(stats []frame.PathStatEntry) {
	for _, st := range stats {
		if p := s.paths.GetPath(st.PathID); p != nil {
			p.UpdatePeerLoss(st.LossQ16)
		}
	}
}

func (s *Session) OnProbeReq(probeID uint32, wireLen uint16) {
	resp := frame.AppendProbeResp(nil, probeID, wireLen)
	s.sendControlPayload(resp)
}

func (s *Session) OnProbeResp(probeID uint32, wireLen uint16) {
	s.shaper.RecordAck(int(wireLen))
}

func (s *Session) OnClose(code uint16) {
	_ = s.Close()
}

func (s *Session) OnPQInit(seq, total uint8, chunk []byte) {
	if s.opts.IsClient || total == 0 || total > 16 {
		return
	}
	s.pqMu.Lock()
	// If already encapsulated and client retransmits PQInit (because PQResp was lost), re-send PQResp!
	if s.pqDone.Load() && len(s.pqRespCT) > 0 {
		ct := s.pqRespCT
		s.pqMu.Unlock()
		if seq == 0 {
			s.sendPQRespChunks(ct)
		}
		return
	}
	if _, exists := s.pqChunks[seq]; !exists {
		cp := make([]byte, len(chunk))
		copy(cp, chunk)
		s.pqChunks[seq] = cp
		s.pqTotal = total
	}
	if len(s.pqChunks) < int(total) {
		s.pqMu.Unlock()
		return
	}
	var full []byte
	for i := uint8(0); i < total; i++ {
		c, ok := s.pqChunks[i]
		if !ok {
			s.pqMu.Unlock()
			return
		}
		full = append(full, c...)
	}

	ss, ct, err := scrypto.PQEncapsulate(full)
	if err != nil {
		s.pqMu.Unlock()
		return
	}
	// Install Epoch 1 on RX while keeping TX on Epoch 0 until client confirms with an Epoch 1 packet!
	if err := s.cipher.InstallPQ(ss, false); err != nil {
		s.pqMu.Unlock()
		return
	}
	s.pqRespCT = ct
	s.pqDone.Store(true)
	s.pqMu.Unlock()

	s.sendPQRespChunks(ct)
}

func (s *Session) sendPQRespChunks(ct []byte) {
	respTotal := (len(ct) + pqChunkSize - 1) / pqChunkSize
	for i := 0; i < respTotal; i++ {
		start := i * pqChunkSize
		end := start + pqChunkSize
		if end > len(ct) {
			end = len(ct)
		}
		buf := frame.AppendPQChunk(nil, frame.TypePQResp, uint8(i), uint8(respTotal), ct[start:end])
		s.sendControlPayload(buf)
	}
}

func (s *Session) OnPQResp(seq, total uint8, chunk []byte) {
	if !s.opts.IsClient || total == 0 || total > 16 || s.pqDone.Load() {
		return
	}
	s.pqMu.Lock()
	if s.pqDone.Load() || s.pqInit == nil {
		s.pqMu.Unlock()
		return
	}
	if _, exists := s.pqChunks[seq]; !exists {
		cp := make([]byte, len(chunk))
		copy(cp, chunk)
		s.pqChunks[seq] = cp
		s.pqTotal = total
	}
	if len(s.pqChunks) < int(total) {
		s.pqMu.Unlock()
		return
	}
	var full []byte
	for i := uint8(0); i < total; i++ {
		c, ok := s.pqChunks[i]
		if !ok {
			s.pqMu.Unlock()
			return
		}
		full = append(full, c...)
	}
	pqInit := s.pqInit
	s.pqMu.Unlock()

	ss, err := pqInit.Decapsulate(full)
	if err != nil {
		return
	}
	if err := s.cipher.UpgradePQ(ss); err != nil {
		return
	}
	s.pqDone.Store(true)
}

func (s *Session) OnStreamSYN(streamID uint32, addr frame.Addr) {
	if s.opts.IsClient || s.opts.OnIncomingSYN == nil {
		return
	}
	s.streamMu.Lock()
	if _, exists := s.streams[streamID]; exists {
		// Duplicate SYN (client retransmitted because SYNACK was lost) -> re-send SYNACK!
		s.streamMu.Unlock()
		s.sendControlPayload(frame.AppendStreamSYNACK(nil, streamID, 0))
		return
	}
	st := s.createStream(streamID)
	s.streams[streamID] = st
	s.streamMu.Unlock()

	go func() {
		if err := s.opts.OnIncomingSYN(s, st, addr); err != nil {
			s.sendControlPayload(frame.AppendStreamSYNACK(nil, streamID, 1))
			st.Close()
			return
		}
		s.sendControlPayload(frame.AppendStreamSYNACK(nil, streamID, 0))
	}()
}

func (s *Session) OnStreamSYNACK(streamID uint32, status uint8) {
	s.streamMu.RLock()
	ch := s.synWaiters[streamID]
	s.streamMu.RUnlock()
	if ch != nil {
		select {
		case ch <- status:
		default:
		}
	}
}

func (s *Session) OnStreamDATA(streamID uint32, offset uint64, fin bool, data []byte) {
	s.streamMu.RLock()
	st := s.streams[streamID]
	s.streamMu.RUnlock()
	if st == nil {
		return
	}
	st.OnData(offset, fin, data, time.Now())
}

func (s *Session) OnStreamSACK(streamID uint32, cumAck uint64, window uint32, ranges []frame.SACKRange) {
	s.streamMu.RLock()
	st := s.streams[streamID]
	s.streamMu.RUnlock()
	if st != nil {
		st.OnSACK(cumAck, window, ranges, time.Now())
	}
}

func (s *Session) OnStreamRST(streamID uint32, code uint16) {
	s.streamMu.RLock()
	st := s.streams[streamID]
	s.streamMu.RUnlock()
	if st != nil {
		st.OnRST(code)
	}
}

func (s *Session) OnUDPData(assocID uint32, addr frame.Addr, data []byte) {
	if s.opts.OnIncomingUDP != nil {
		s.opts.OnIncomingUDP(s, assocID, addr, data)
		return
	}
	s.udpMu.RLock()
	uc := s.udpAssocs[assocID]
	s.udpMu.RUnlock()
	if uc != nil {
		uc.deliver(addr, data)
	}
}

func (s *Session) OnFECData(genID uint32, idx uint8, payload []byte) {
	if s.fecDec == nil {
		_ = frame.Walk(payload, s)
		return
	}
	isNew, recovered := s.fecDec.OnSource(genID, idx, payload, time.Now())
	if isNew {
		_ = frame.Walk(payload, s)
	}
	for _, rec := range recovered {
		_ = frame.Walk(rec, s)
	}
}

func (s *Session) OnFECRepair(genID uint32, k, repairIdx uint8, seed uint16, coded []byte) {
	if s.fecDec == nil {
		return
	}
	recovered := s.fecDec.OnRepair(genID, k, repairIdx, seed, coded, time.Now())
	for _, rec := range recovered {
		_ = frame.Walk(rec, s)
	}
}

func (s *Session) OnHARQReq(genID uint32, deficit uint8) {
	if s.fecEnc == nil {
		return
	}
	if repairs := s.fecEnc.HandleHARQ(genID, deficit); len(repairs) > 0 {
		s.sendRepairs(repairs)
	}
}
