package fec

import (
	"encoding/binary"
	"sync"
	"time"

	"github.com/Lihaila/skylarp/internal/profile"
)

const (
	// MaxGenSize is the maximum number of source packets per FEC generation.
	MaxGenSize = 32
	// DefaultGenSize is the default generation size.
	DefaultGenSize = 16
	// DefaultFlushInterval closes a partially filled generation for low-rate traffic.
	DefaultFlushInterval = 20 * time.Millisecond
)

// RepairPacket is a generated GF(2^8) linear combination repair symbol.
type RepairPacket struct {
	GenID     uint32
	K         uint8
	RepairIdx uint8
	Seed      uint16
	Coded     []byte
}

// HARQRequest asks the peer to transmit fresh repairs for an incomplete generation.
type HARQRequest struct {
	GenID   uint32
	Deficit uint8
}

type cachedGen struct {
	genID         uint32
	sources       [][]byte // each entry is [origLen(2B) | payload], padded to maxLen on repair gen
	maxLen        int
	nextRepairIdx uint8
	createdAt     time.Time
}

// Encoder implements systematic RLNC FEC generation encoding with bounded HARQ history cache.
type Encoder struct {
	mu            sync.Mutex
	genSize       int
	minRepairs    int
	targetLoss    float64
	flushInterval time.Duration
	maxCacheGens  int

	nextGenID uint32
	curGen    *cachedGen
	curStart  time.Time

	cache map[uint32]*cachedGen
	order []uint32
}

func NewEncoder(genSize, minRepairs int, targetLoss float64) *Encoder {
	if genSize <= 0 || genSize > MaxGenSize {
		genSize = DefaultGenSize
	}
	if targetLoss <= 0 {
		targetLoss = 0.001
	}
	return &Encoder{
		genSize:       genSize,
		minRepairs:    minRepairs,
		targetLoss:    targetLoss,
		flushInterval: DefaultFlushInterval,
		maxCacheGens:  profile.MaxFECCacheGens,
		nextGenID:     1,
		cache:         make(map[uint32]*cachedGen, profile.MaxFECCacheGens),
	}
}

// AddSource registers a source payload in the current generation.
// Returns (genID, idx, repairs) where repairs is non-nil if the generation just completed.
func (e *Encoder) AddSource(payload []byte, lossRate float64, now time.Time) (uint32, uint8, []RepairPacket) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.curGen == nil {
		e.curGen = &cachedGen{
			genID:     e.nextGenID,
			createdAt: now,
		}
		e.nextGenID++
		e.curStart = now
	}

	idx := uint8(len(e.curGen.sources))
	// Prepend 2-byte exact original length so variable-size packets decode losslessly.
	entry := make([]byte, 2+len(payload))
	binary.BigEndian.PutUint16(entry[0:2], uint16(len(payload)))
	copy(entry[2:], payload)
	e.curGen.sources = append(e.curGen.sources, entry)
	if len(entry) > e.curGen.maxLen {
		e.curGen.maxLen = len(entry)
	}
	genID := e.curGen.genID

	if len(e.curGen.sources) >= e.genSize {
		repairs := e.sealCurrentLocked(lossRate, now)
		return genID, idx, repairs
	}
	return genID, idx, nil
}

// FlushIfIdle seals the open generation if flushInterval has elapsed since its first packet.
func (e *Encoder) FlushIfIdle(lossRate float64, now time.Time) []RepairPacket {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.curGen == nil || len(e.curGen.sources) == 0 {
		return nil
	}
	if now.Sub(e.curStart) < e.flushInterval {
		return nil
	}
	return e.sealCurrentLocked(lossRate, now)
}

// HandleHARQ generates deficit+1 fresh repair symbols for a cached generation.
func (e *Encoder) HandleHARQ(genID uint32, deficit uint8) []RepairPacket {
	e.mu.Lock()
	defer e.mu.Unlock()

	g := e.cache[genID]
	if g == nil && e.curGen != nil && e.curGen.genID == genID {
		g = e.curGen
	}
	if g == nil || len(g.sources) == 0 {
		return nil
	}
	count := int(deficit) + 1
	if count > 8 {
		count = 8
	}
	return generateRepairsForGen(g, count)
}

func (e *Encoder) sealCurrentLocked(lossRate float64, now time.Time) []RepairPacket {
	g := e.curGen
	e.curGen = nil
	if g == nil || len(g.sources) == 0 {
		return nil
	}
	g.createdAt = now

	// Retain in bounded HARQ ring cache
	e.cache[g.genID] = g
	e.order = append(e.order, g.genID)
	for len(e.order) > e.maxCacheGens {
		old := e.order[0]
		e.order = e.order[1:]
		delete(e.cache, old)
	}

	r := ComputeRepairs(len(g.sources), lossRate, e.targetLoss, e.minRepairs)
	if r <= 0 {
		return nil
	}
	return generateRepairsForGen(g, r)
}

func generateRepairsForGen(g *cachedGen, count int) []RepairPacket {
	k := len(g.sources)
	if k == 0 || count <= 0 || g.maxLen == 0 {
		return nil
	}
	out := make([]RepairPacket, 0, count)
	var coeffsBuf [MaxGenSize]byte
	for i := 0; i < count; i++ {
		ridx := g.nextRepairIdx
		g.nextRepairIdx++
		var seed uint16
		if ridx > 0 {
			seed = uint16(g.genID ^ uint32(ridx)*2654435761)
		}
		coeffs := deriveCoeffs(coeffsBuf[:0], g.genID, ridx, seed, k)
		coded := make([]byte, g.maxLen)
		for s := 0; s < k; s++ {
			gfMulAdd(coded, g.sources[s], coeffs[s])
		}
		out = append(out, RepairPacket{
			GenID:     g.genID,
			K:         uint8(k),
			RepairIdx: ridx,
			Seed:      seed,
			Coded:     coded,
		})
	}
	return out
}

// --- Decoder ---

type recvGen struct {
	genID      uint32
	k          int // 0 until a repair packet announces exact k
	maxLen     int
	solved     bool
	delivered  [MaxGenSize]bool
	rowPresent [MaxGenSize]bool
	coeffs     [MaxGenSize][]byte // row i has pivot at column i (row-echelon)
	data       [MaxGenSize][]byte // row i payload (length = maxLen)
	rank       int

	firstSeen   time.Time
	lastSeen    time.Time
	harqSent    int
	lastHARQAt  time.Time
}

// Decoder performs incremental GF(2^8) Gaussian elimination and triggers HARQ on rank deficits.
type Decoder struct {
	mu          sync.Mutex
	maxGens     int
	harqEnabled bool
	gens        map[uint32]*recvGen
	order       []uint32
	highestGen  uint32
}

func NewDecoder(harqEnabled bool) *Decoder {
	return &Decoder{
		maxGens:     profile.MaxFECRecvGens,
		harqEnabled: harqEnabled,
		gens:        make(map[uint32]*recvGen, profile.MaxFECRecvGens),
	}
}

// OnSource processes a systematic source packet. Returns (isNew, recoveredPayloads).
// The caller should deliver the source packet immediately when isNew is true.
func (d *Decoder) OnSource(genID uint32, idx uint8, payload []byte, now time.Time) (bool, [][]byte) {
	if int(idx) >= MaxGenSize {
		return false, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	g := d.getOrCreateLocked(genID, now)
	if g == nil {
		return false, nil
	}
	if g.delivered[idx] {
		return false, nil
	}
	g.delivered[idx] = true
	g.lastSeen = now
	if g.solved {
		return true, nil
	}

	// Build internal [origLen(2B) | payload]
	entry := make([]byte, 2+len(payload))
	binary.BigEndian.PutUint16(entry[0:2], uint16(len(payload)))
	copy(entry[2:], payload)
	g.ensureLen(len(entry))

	kWidth := g.k
	if kWidth < int(idx)+1 {
		kWidth = int(idx) + 1
	}
	rowC := make([]byte, MaxGenSize)
	rowC[idx] = 1
	rowD := make([]byte, g.maxLen)
	copy(rowD, entry)

	g.insertRow(rowC, rowD)
	if g.k > 0 && g.rank >= g.k {
		return true, g.backSubstitute()
	}
	return true, nil
}

// OnRepair processes a coded repair packet and returns any newly recovered source payloads.
func (d *Decoder) OnRepair(genID uint32, k, repairIdx uint8, seed uint16, coded []byte, now time.Time) [][]byte {
	if k == 0 || int(k) > MaxGenSize || len(coded) < 2 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	g := d.getOrCreateLocked(genID, now)
	if g == nil || g.solved {
		return nil
	}
	g.lastSeen = now
	if g.k == 0 {
		g.k = int(k)
	} else if g.k != int(k) {
		return nil
	}
	g.ensureLen(len(coded))

	rowC := make([]byte, MaxGenSize)
	deriveCoeffs(rowC[:0], genID, repairIdx, seed, int(k))
	rowC = rowC[:MaxGenSize]
	rowD := make([]byte, g.maxLen)
	copy(rowD, coded)

	g.insertRow(rowC, rowD)
	if g.rank >= g.k {
		return g.backSubstitute()
	}
	return nil
}

// PollHARQ inspects incomplete generations and returns HARQ requests for any that need extra repairs.
func (d *Decoder) PollHARQ(now time.Time, rtt time.Duration) []HARQRequest {
	if !d.harqEnabled {
		return nil
	}
	wait := rtt / 3
	if wait < 20*time.Millisecond {
		wait = 20 * time.Millisecond
	}
	if wait > 80*time.Millisecond {
		wait = 80 * time.Millisecond
	}
	retryWait := rtt
	if retryWait < 60*time.Millisecond {
		retryWait = 60 * time.Millisecond
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	var reqs []HARQRequest
	for _, gid := range d.order {
		g := d.gens[gid]
		if g == nil || g.solved || g.k == 0 || g.rank >= g.k || g.harqSent >= 2 {
			continue
		}
		// Trigger if newer generation arrived or wait timer expired
		stale := (d.highestGen >= gid+2 && now.Sub(g.lastSeen) >= 10*time.Millisecond) ||
			now.Sub(g.lastSeen) >= wait
		if !stale {
			continue
		}
		if g.harqSent > 0 && now.Sub(g.lastHARQAt) < retryWait {
			continue
		}
		deficit := g.k - g.rank
		if deficit <= 0 {
			continue
		}
		g.harqSent++
		g.lastHARQAt = now
		reqs = append(reqs, HARQRequest{
			GenID:   gid,
			Deficit: uint8(deficit),
		})
	}
	return reqs
}

func (d *Decoder) getOrCreateLocked(genID uint32, now time.Time) *recvGen {
	if g, ok := d.gens[genID]; ok {
		return g
	}
	// Reject very old generations already evicted
	if d.highestGen > uint32(d.maxGens) && genID+uint32(d.maxGens) < d.highestGen {
		return nil
	}
	if genID > d.highestGen {
		d.highestGen = genID
	}
	g := &recvGen{
		genID:     genID,
		firstSeen: now,
		lastSeen:  now,
	}
	d.gens[genID] = g
	d.order = append(d.order, genID)
	for len(d.order) > d.maxGens {
		old := d.order[0]
		d.order = d.order[1:]
		delete(d.gens, old)
	}
	return g
}

func (g *recvGen) ensureLen(n int) {
	if n <= g.maxLen {
		return
	}
	for i := 0; i < MaxGenSize; i++ {
		if g.rowPresent[i] && len(g.data[i]) < n {
			grown := make([]byte, n)
			copy(grown, g.data[i])
			g.data[i] = grown
		}
	}
	g.maxLen = n
}

// insertRow performs forward elimination and inserts rowC/rowD into echelon form if independent.
func (g *recvGen) insertRow(rowC, rowD []byte) bool {
	limit := MaxGenSize
	if g.k > 0 {
		limit = g.k
	}
	for col := 0; col < limit; col++ {
		c := rowC[col]
		if c == 0 {
			continue
		}
		if g.rowPresent[col] {
			// Pivot at col is normalized to 1
			gfMulAdd(rowC[col:limit], g.coeffs[col][col:limit], c)
			gfMulAdd(rowD, g.data[col], c)
			continue
		}
		// New pivot at col: normalize so rowC[col] == 1
		if c != 1 {
			inv := invTable[c]
			gfScale(rowC[col:limit], inv)
			gfScale(rowD, inv)
		}
		g.rowPresent[col] = true
		g.coeffs[col] = rowC
		g.data[col] = rowD
		g.rank++
		return true
	}
	return false
}

// backSubstitute finishes Gauss-Jordan elimination once rank == k and extracts all missing sources.
func (g *recvGen) backSubstitute() [][]byte {
	k := g.k
	// Back-substitute from bottom row upwards
	for pivot := k - 1; pivot >= 0; pivot-- {
		if !g.rowPresent[pivot] {
			return nil
		}
		for row := 0; row < pivot; row++ {
			c := g.coeffs[row][pivot]
			if c == 0 {
				continue
			}
			g.coeffs[row][pivot] = 0
			gfMulAdd(g.data[row], g.data[pivot], c)
		}
	}
	g.solved = true

	var recovered [][]byte
	for i := 0; i < k; i++ {
		if g.delivered[i] {
			continue
		}
		g.delivered[i] = true
		raw := g.data[i]
		if len(raw) < 2 {
			continue
		}
		origLen := int(binary.BigEndian.Uint16(raw[0:2]))
		if 2+origLen > len(raw) {
			continue
		}
		pkt := make([]byte, origLen)
		copy(pkt, raw[2:2+origLen])
		recovered = append(recovered, pkt)
	}
	return recovered
}
