package shaper

import (
	"sync"
)

const (
	DefaultMTU      = 1380
	MinMTU          = 1200
	MaxMTU          = 1452
	DefaultPadSlack = 16
)

// ProbeSizes covers the standard UDP wire-size spectrum to discover PMTU and drop windows.
var ProbeSizes = []int{180, 260, 360, 480, 640, 820, 1000, 1200, 1300, 1380, 1440}

// Shaper auto-calibrates PMTU and middlebox UDP length drop windows, computing inside-AEAD
// padding so wire datagrams never land inside sizes the path silently drops.
type Shaper struct {
	mu      sync.RWMutex
	pmtu    int
	dropMin int
	dropMax int

	sent   map[int]int
	acked  map[int]int
}

func New(initialMTU int) *Shaper {
	if initialMTU < MinMTU || initialMTU > MaxMTU {
		initialMTU = DefaultMTU
	}
	return &Shaper{
		pmtu:  initialMTU,
		sent:  make(map[int]int, len(ProbeSizes)),
		acked: make(map[int]int, len(ProbeSizes)),
	}
}

// RecordSent records a probe sent at wireLen.
func (s *Shaper) RecordSent(wireLen int) {
	s.mu.Lock()
	s.sent[wireLen]++
	s.mu.Unlock()
}

// RecordAck records a probe echoed back at wireLen and recalibrates PMTU/drop-window.
func (s *Shaper) RecordAck(wireLen int) {
	s.mu.Lock()
	s.acked[wireLen]++
	s.recalibrateLocked()
	s.mu.Unlock()
}

// Calibrate runs calibration explicitly (e.g. after probe round completes).
func (s *Shaper) Calibrate() {
	s.mu.Lock()
	s.recalibrateLocked()
	s.mu.Unlock()
}

func (s *Shaper) recalibrateLocked() {
	// 1. Find largest working wire size for PMTU
	bestMTU := 0
	for _, sz := range ProbeSizes {
		if s.acked[sz] > 0 && sz > bestMTU {
			bestMTU = sz
		}
	}
	if bestMTU >= MinMTU {
		s.pmtu = bestMTU
	}

	// 2. Detect contiguous drop window: sizes with >= 2 probes sent and 0 acks,
	// bounded above by a larger size that succeeded.
	var dropMin, dropMax int
	for _, sz := range ProbeSizes {
		if sz >= bestMTU {
			break
		}
		if s.sent[sz] >= 2 && s.acked[sz] == 0 {
			if dropMin == 0 {
				dropMin = sz
			}
			dropMax = sz
		}
	}
	s.dropMin = dropMin
	s.dropMax = dropMax
}

// PMTU returns the current effective wire MTU.
func (s *Shaper) PMTU() int {
	s.mu.RLock()
	v := s.pmtu
	s.mu.RUnlock()
	return v
}

// DropWindow returns the detected [min, max] dropped wire length range (0, 0 if none).
func (s *Shaper) DropWindow() (int, int) {
	s.mu.RLock()
	lo, hi := s.dropMin, s.dropMax
	s.mu.RUnlock()
	return lo, hi
}

// PadBytes returns how many padding bytes (inside FramePad) should be added so that
// a packet of currentWireLen avoids the drop window without exceeding PMTU.
func (s *Shaper) PadBytes(currentWireLen int) int {
	s.mu.RLock()
	lo, hi, mtu := s.dropMin, s.dropMax, s.pmtu
	s.mu.RUnlock()

	if lo == 0 || hi == 0 {
		return 0
	}
	if currentWireLen >= lo-8 && currentWireLen <= hi+8 {
		target := hi + DefaultPadSlack
		if target > mtu {
			return 0
		}
		pad := target - currentWireLen
		// Subtract 3 bytes for FramePad header (type + uint16 len)
		if pad > 3 {
			return pad - 3
		}
		return 1
	}
	return 0
}
