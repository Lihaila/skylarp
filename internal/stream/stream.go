package stream

import (
	"errors"
	"io"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Lihaila/skylarp/internal/frame"
	"github.com/Lihaila/skylarp/internal/profile"
)

const (
	MaxSegmentPayload = 1220 // leaves room for headers + AEAD + mimicry under 1380 MTU
	minRTO            = 70 * time.Millisecond
	maxRTO            = 1500 * time.Millisecond
	sackDelay         = 4 * time.Millisecond
)

var (
	ErrStreamClosed = errors.New("skylarp: stream closed")
	ErrStreamReset  = errors.New("skylarp: stream reset by peer")
	ErrTimeout      = timeoutError{}
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "skylarp: i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

// TransportCallbacks connects a Stream to its parent Session for sending frames & reading RTT/loss.
type TransportCallbacks struct {
	SendData   func(streamID uint32, offset uint64, fin bool, data []byte, redundant bool)
	SendSACK   func(streamID uint32, cumAck uint64, window uint32, ranges []frame.SACKRange)
	SendRST    func(streamID uint32, code uint16)
	GetRTTLoss func() (srtt, rttVar time.Duration, loss float64)
	OnClosed   func(streamID uint32)
	LocalAddr  net.Addr
	RemoteAddr net.Addr
}

type sendSeg struct {
	offset    uint64
	data      []byte
	fin       bool
	firstSent time.Time
	lastSent  time.Time
	retrans   int
	dupSacks  int
	acked     bool
}

// Stream implements a full-duplex, loss-tolerant, BBR-paced reliable net.Conn over skylarp UDP.
type Stream struct {
	ID    uint32
	cb    TransportCallbacks
	pacer *Pacer

	maxRecvWin uint32
	globalSem  *atomic.Int64 // optional shared connection receive window budget

	// Send side
	sendMu        sync.Mutex
	sendNextOff   uint64
	sendUna       uint64 // lowest unacked offset
	peerWindow    uint32
	inFlightBytes int64
	unacked       []*sendSeg // ordered by offset ascending
	sendFin       bool
	writeClosed   bool
	writeDeadline time.Time
	sendNotify    chan struct{}

	// Receive side
	recvMu       sync.Mutex
	recvNextOff  uint64            // next contiguous byte expected
	recvBuf      []byte            // contiguous unread bytes ready for Read()
	ooo          map[uint64][]byte // out-of-order segments keyed by offset
	oooBytes     int64
	recvFin      bool
	recvFinOff   uint64
	readDeadline time.Time
	recvNotify   chan struct{}
	needSACK     bool
	lastSACKAt   time.Time
	pktsSinceAck int

	// Lifecycle
	closed      atomic.Bool
	lingering   atomic.Bool
	lingerUntil time.Time
	resetErr    atomic.Pointer[error]
	closeOnce   sync.Once
	doneCh      chan struct{}
}

func NewStream(id uint32, cb TransportCallbacks, maxRateBps float64, maxRecvWin uint32, globalSem *atomic.Int64) *Stream {
	if maxRecvWin == 0 {
		maxRecvWin = profile.DefaultStreamWindow
	}
	s := &Stream{
		ID:         id,
		cb:         cb,
		pacer:      NewPacer(maxRateBps),
		maxRecvWin: maxRecvWin,
		globalSem:  globalSem,
		peerWindow: maxRecvWin,
		sendNotify: make(chan struct{}, 1),
		recvNotify: make(chan struct{}, 1),
		ooo:        make(map[uint64][]byte),
		doneCh:     make(chan struct{}),
	}
	return s
}

// Tick drives RTO/TLP retransmissions and delayed SACKs. Called periodically (e.g. every 10ms)
// by the parent Session's single timer goroutine (avoids per-stream goroutine overhead!).
func (s *Stream) Tick(now time.Time) {
	if s.closed.Load() {
		return
	}
	if s.lingering.Load() {
		s.sendMu.Lock()
		empty := len(s.unacked) == 0
		expired := !s.lingerUntil.IsZero() && now.After(s.lingerUntil)
		s.sendMu.Unlock()
		if empty || expired {
			s.closeInternal(true)
			return
		}
	}
	srtt, rttVar, loss := s.cb.GetRTTLoss()
	rto := srtt + 4*rttVar
	if rto < minRTO {
		rto = minRTO
	}
	if rto > maxRTO {
		rto = maxRTO
	}
	tlpTimeout := srtt/2 + rttVar
	if tlpTimeout < 30*time.Millisecond {
		tlpTimeout = 30 * time.Millisecond
	}
	if tlpTimeout > 120*time.Millisecond {
		tlpTimeout = 120 * time.Millisecond
	}

	// 1. Check retransmissions & TLP
	type toSend struct {
		off uint64
		fin bool
		dat []byte
		dup bool
	}
	var retrans []toSend

	s.sendMu.Lock()
	if len(s.unacked) > 0 {
		// Retransmit timed-out segments (up to 8 per tick to avoid burst storms)
		budget := 8
		for _, seg := range s.unacked {
			if seg.acked {
				continue
			}
			age := now.Sub(seg.lastSent)
			if age >= rto {
				seg.lastSent = now
				seg.retrans++
				retrans = append(retrans, toSend{
					off: seg.offset,
					fin: seg.fin,
					dat: seg.data,
					dup: (loss > 0.08 && seg.retrans >= 1) || (loss > 0.04 && seg.retrans >= 2),
				})
				budget--
				if budget == 0 {
					break
				}
			}
		}
		// Tail Loss Probe: if nothing timed out via RTO yet, but the newest segment has waited >= tlpTimeout
		if len(retrans) == 0 && len(s.unacked) <= 4 {
			head := s.unacked[0]
			if !head.acked && now.Sub(head.lastSent) >= tlpTimeout {
				head.lastSent = now
				head.retrans++
				retrans = append(retrans, toSend{
					off: head.offset,
					fin: head.fin,
					dat: head.data,
					dup: loss > 0.04,
				})
			}
		}
	}
	s.sendMu.Unlock()

	for _, r := range retrans {
		s.cb.SendData(s.ID, r.off, r.fin, r.dat, r.dup)
	}

	// 2. Flush delayed SACK
	s.recvMu.Lock()
	if s.needSACK && now.Sub(s.lastSACKAt) >= sackDelay {
		cum, win, ranges := s.buildSACKLocked()
		s.needSACK = false
		s.pktsSinceAck = 0
		s.lastSACKAt = now
		s.recvMu.Unlock()
		s.cb.SendSACK(s.ID, cum, win, ranges)
		return
	}
	s.recvMu.Unlock()
}

// OnData handles an incoming FrameStreamDATA from the peer.
func (s *Stream) OnData(offset uint64, fin bool, data []byte, now time.Time) {
	if s.closed.Load() {
		return
	}

	var sendAckNow bool
	var cum uint64
	var win uint32
	var ranges []frame.SACKRange

	s.recvMu.Lock()
	end := offset + uint64(len(data))

	// Check stream window bound
	if end > s.recvNextOff+uint64(s.maxRecvWin) {
		// Beyond advertised window; send SACK with current window and drop excess
		cum, win, ranges = s.buildSACKLocked()
		s.lastSACKAt = now
		s.needSACK = false
		s.recvMu.Unlock()
		s.cb.SendSACK(s.ID, cum, win, ranges)
		return
	}

	if fin {
		s.recvFin = true
		s.recvFinOff = end
	}

	if end > s.recvNextOff {
		if offset <= s.recvNextOff {
			// Contiguous (possibly overlapping prefix)
			skip := s.recvNextOff - offset
			chunk := data[skip:]
			if len(chunk) > 0 {
				s.recvBuf = append(s.recvBuf, chunk...)
				s.recvNextOff += uint64(len(chunk))
				if s.globalSem != nil {
					s.globalSem.Add(int64(len(chunk)))
				}
			}
			// Drain any now-contiguous out-of-order segments
			s.drainOOOLocked()
			signalChan(s.recvNotify)
		} else {
			// Out-of-order segment: store copy if not already present
			if existing, ok := s.ooo[offset]; !ok || len(data) > len(existing) {
				cp := make([]byte, len(data))
				copy(cp, data)
				diff := int64(len(cp) - len(existing))
				s.ooo[offset] = cp
				s.oooBytes += diff
				if s.globalSem != nil && diff > 0 {
					s.globalSem.Add(diff)
				}
			}
			// Send SACK immediately on out-of-order gap to trigger fast selective retransmit!
			sendAckNow = true
		}
	} else {
		// Duplicate packet: immediately ACK so peer stops retransmitting
		sendAckNow = true
	}

	if s.recvFin && s.recvNextOff >= s.recvFinOff {
		signalChan(s.recvNotify)
		sendAckNow = true
	}

	s.pktsSinceAck++
	if sendAckNow || s.pktsSinceAck >= 2 {
		cum, win, ranges = s.buildSACKLocked()
		s.needSACK = false
		s.pktsSinceAck = 0
		s.lastSACKAt = now
		sendAckNow = true
	} else {
		s.needSACK = true
	}
	s.recvMu.Unlock()

	if sendAckNow {
		s.cb.SendSACK(s.ID, cum, win, ranges)
	}
}

func (s *Stream) drainOOOLocked() {
	for len(s.ooo) > 0 {
		progressed := false
		for off, seg := range s.ooo {
			end := off + uint64(len(seg))
			if end <= s.recvNextOff {
				delete(s.ooo, off)
				s.oooBytes -= int64(len(seg))
				if s.globalSem != nil {
					s.globalSem.Add(-int64(len(seg)))
				}
				progressed = true
				continue
			}
			if off <= s.recvNextOff {
				skip := s.recvNextOff - off
				chunk := seg[skip:]
				s.recvBuf = append(s.recvBuf, chunk...)
				s.recvNextOff += uint64(len(chunk))
				delete(s.ooo, off)
				s.oooBytes -= int64(len(seg))
				if s.globalSem != nil {
					s.globalSem.Add(int64(len(chunk)) - int64(len(seg)))
				}
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}
}

func (s *Stream) buildSACKLocked() (uint64, uint32, []frame.SACKRange) {
	buffered := int64(len(s.recvBuf)) + s.oooBytes
	avail := int64(s.maxRecvWin) - buffered
	if s.globalSem != nil {
		globalUsed := s.globalSem.Load()
		globalAvail := int64(profile.DefaultConnWindow) - globalUsed
		if globalAvail < avail {
			avail = globalAvail
		}
	}
	if avail < 0 {
		avail = 0
	}

	var ranges []frame.SACKRange
	if len(s.ooo) > 0 {
		raw := make([]frame.SACKRange, 0, len(s.ooo))
		for off, seg := range s.ooo {
			if off+uint64(len(seg)) > s.recvNextOff {
				raw = append(raw, frame.SACKRange{Start: off, End: off + uint64(len(seg))})
			}
		}
		sort.Slice(raw, func(i, j int) bool { return raw[i].Start < raw[j].Start })
		for _, r := range raw {
			if len(ranges) > 0 && r.Start <= ranges[len(ranges)-1].End {
				if r.End > ranges[len(ranges)-1].End {
					ranges[len(ranges)-1].End = r.End
				}
			} else {
				ranges = append(ranges, r)
				if len(ranges) >= 16 {
					break
				}
			}
		}
	}
	cumAck := s.recvNextOff
	if s.recvFin && s.recvNextOff >= s.recvFinOff {
		cumAck = s.recvFinOff + 1
	}
	return cumAck, uint32(avail), ranges
}

// OnSACK processes an incoming FrameStreamSACK from the peer, advancing sendUna, updating the
// BBR pacer, and immediately retransmitting any segments skipped by 2+ SACKs.
func (s *Stream) OnSACK(cumAck uint64, window uint32, ranges []frame.SACKRange, now time.Time) {
	if s.closed.Load() {
		return
	}

	var newlyAcked int64
	var rttSample time.Duration
	type fastRetrans struct {
		off uint64
		fin bool
		dat []byte
	}
	var fast []fastRetrans

	maxSacked := cumAck
	for _, r := range ranges {
		if r.End > maxSacked {
			maxSacked = r.End
		}
	}

	s.sendMu.Lock()
	if cumAck > s.sendUna {
		s.sendUna = cumAck
	}
	s.peerWindow = window

	keep := 0
	for _, seg := range s.unacked {
		segEnd := seg.offset + uint64(len(seg.data))
		ackTarget := segEnd
		if seg.fin {
			ackTarget = segEnd + 1
		}
		if ackTarget <= cumAck {
			if !seg.acked {
				seg.acked = true
				newlyAcked += int64(len(seg.data))
				s.inFlightBytes -= int64(len(seg.data))
				if seg.retrans == 0 {
					rttSample = now.Sub(seg.firstSent)
				}
			}
			continue
		}

		// Check SACK ranges
		if !seg.acked && isCoveredBySACK(seg.offset, segEnd, ranges) {
			seg.acked = true
			newlyAcked += int64(len(seg.data))
			s.inFlightBytes -= int64(len(seg.data))
			if seg.retrans == 0 {
				rttSample = now.Sub(seg.firstSent)
			}
		} else if !seg.acked && segEnd <= maxSacked {
			// Segment was skipped by later received data -> fast selective retransmit!
			seg.dupSacks++
			if seg.dupSacks >= 2 && now.Sub(seg.lastSent) >= 15*time.Millisecond {
				seg.lastSent = now
				seg.retrans++
				seg.dupSacks = 0
				fast = append(fast, fastRetrans{off: seg.offset, fin: seg.fin, dat: seg.data})
			}
		}

		s.unacked[keep] = seg
		keep++
	}
	s.unacked = s.unacked[:keep]
	if s.inFlightBytes < 0 {
		s.inFlightBytes = 0
	}
	signalChan(s.sendNotify)
	s.sendMu.Unlock()

	if newlyAcked > 0 {
		srtt, _, _ := s.cb.GetRTTLoss()
		if rttSample <= 0 {
			rttSample = srtt
		}
		s.pacer.OnAck(newlyAcked, rttSample, now)
	}

	for _, f := range fast {
		s.cb.SendData(s.ID, f.off, f.fin, f.dat, false)
	}
}

// OnRST handles a remote stream reset.
func (s *Stream) OnRST(code uint16) {
	err := ErrStreamReset
	s.resetErr.CompareAndSwap(nil, &err)
	s.closeInternal(false)
}

// Read implements net.Conn.
func (s *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		s.recvMu.Lock()
		if len(s.recvBuf) > 0 {
			n := copy(p, s.recvBuf)
			// Compact recvBuf
			if n == len(s.recvBuf) {
				s.recvBuf = s.recvBuf[:0]
			} else {
				copy(s.recvBuf, s.recvBuf[n:])
				s.recvBuf = s.recvBuf[:len(s.recvBuf)-n]
			}
			if s.globalSem != nil {
				s.globalSem.Add(-int64(n))
			}
			// If window reopened significantly, schedule SACK update
			if int64(len(s.recvBuf)) < int64(s.maxRecvWin)/2 {
				s.needSACK = true
			}
			s.recvMu.Unlock()
			return n, nil
		}
		if s.recvFin && s.recvNextOff >= s.recvFinOff {
			s.recvMu.Unlock()
			return 0, io.EOF
		}
		if errPtr := s.resetErr.Load(); errPtr != nil {
			s.recvMu.Unlock()
			return 0, *errPtr
		}
		if s.closed.Load() {
			s.recvMu.Unlock()
			return 0, io.EOF
		}
		dl := s.readDeadline
		s.recvMu.Unlock()

		var timer *time.Timer
		var timerCh <-chan time.Time
		if !dl.IsZero() {
			rem := time.Until(dl)
			if rem <= 0 {
				return 0, ErrTimeout
			}
			timer = time.NewTimer(rem)
			timerCh = timer.C
		}

		select {
		case <-s.recvNotify:
			if timer != nil {
				timer.Stop()
			}
		case <-s.doneCh:
			if timer != nil {
				timer.Stop()
			}
		case <-timerCh:
			return 0, ErrTimeout
		}
	}
}

// Write implements net.Conn with BBR-inspired delivery-rate pacing and flow control.
func (s *Stream) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	written := 0
	for len(p) > 0 {
		if errPtr := s.resetErr.Load(); errPtr != nil {
			return written, *errPtr
		}
		if s.closed.Load() {
			return written, ErrStreamClosed
		}

		srtt, _, loss := s.cb.GetRTTLoss()
		cwnd := s.pacer.Cwnd(srtt)

		s.sendMu.Lock()
		if s.writeClosed {
			s.sendMu.Unlock()
			return written, ErrStreamClosed
		}
		dl := s.writeDeadline
		// Effective window = min(cwnd, peerWindow)
		effWin := cwnd
		if int64(s.peerWindow) < effWin {
			effWin = int64(s.peerWindow)
		}
		// Always allow at least 1 MSS probe if nothing is in flight (prevents zero-window deadlock)
		if effWin < MaxSegmentPayload && len(s.unacked) == 0 {
			effWin = MaxSegmentPayload
		}
		avail := effWin - s.inFlightBytes
		if avail <= 0 {
			s.sendMu.Unlock()
			var timer *time.Timer
			var timerCh <-chan time.Time
			if !dl.IsZero() {
				rem := time.Until(dl)
				if rem <= 0 {
					return written, ErrTimeout
				}
				timer = time.NewTimer(rem)
				timerCh = timer.C
			}
			select {
			case <-s.sendNotify:
				if timer != nil {
					timer.Stop()
				}
			case <-s.doneCh:
				if timer != nil {
					timer.Stop()
				}
				return written, ErrStreamClosed
			case <-timerCh:
				return written, ErrTimeout
			}
			continue
		}

		chunkLen := len(p)
		if chunkLen > MaxSegmentPayload {
			chunkLen = MaxSegmentPayload
		}
		if int64(chunkLen) > avail {
			chunkLen = int(avail)
		}

		chunk := make([]byte, chunkLen)
		copy(chunk, p[:chunkLen])
		off := s.sendNextOff
		s.sendNextOff += uint64(chunkLen)
		now := time.Now()
		seg := &sendSeg{
			offset:    off,
			data:      chunk,
			firstSent: now,
			lastSent:  now,
		}
		s.unacked = append(s.unacked, seg)
		s.inFlightBytes += int64(chunkLen)
		s.sendMu.Unlock()

		// Pace transmission smoothly
		if wait := s.pacer.Reserve(chunkLen, now); wait > 0 {
			time.Sleep(wait)
		}

		// Small interactive burst under loss gets proactive dual-path send (0-RTT loss recovery!)
		proactiveDup := loss > 0.02 && chunkLen <= 400 && len(p) == chunkLen
		s.cb.SendData(s.ID, off, false, chunk, proactiveDup)

		p = p[chunkLen:]
		written += chunkLen
	}
	return written, nil
}

// CloseWrite sends a graceful FIN while still allowing reads to drain.
func (s *Stream) CloseWrite() error {
	s.sendMu.Lock()
	if s.writeClosed {
		s.sendMu.Unlock()
		return nil
	}
	s.writeClosed = true
	s.sendFin = true
	off := s.sendNextOff
	now := time.Now()
	s.unacked = append(s.unacked, &sendSeg{
		offset:    off,
		fin:       true,
		firstSent: now,
		lastSent:  now,
	})
	s.sendMu.Unlock()

	_, _, loss := s.cb.GetRTTLoss()
	s.cb.SendData(s.ID, off, true, nil, loss > 0.01)
	return nil
}

// Close closes the stream gracefully, lingering briefly until pending data/FIN is ACKed
// so the peer never sees a premature RST while draining the final bytes.
func (s *Stream) Close() error {
	_ = s.CloseWrite()
	s.sendMu.Lock()
	hasPending := len(s.unacked) > 0
	if hasPending {
		s.lingerUntil = time.Now().Add(15 * time.Second)
		s.lingering.Store(true)
	}
	s.sendMu.Unlock()
	if !hasPending {
		s.closeInternal(false)
	}
	return nil
}

// Reset abruptly aborts the stream and notifies the peer.
func (s *Stream) Reset(code uint16) {
	s.closeInternal(true)
	if s.cb.SendRST != nil {
		s.cb.SendRST(s.ID, code)
	}
}

func (s *Stream) closeInternal(releaseAll bool) {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.doneCh)
		signalChan(s.recvNotify)
		signalChan(s.sendNotify)
		s.recvMu.Lock()
		if s.globalSem != nil {
			s.globalSem.Add(-(int64(len(s.recvBuf)) + s.oooBytes))
		}
		s.recvBuf = nil
		s.ooo = nil
		s.oooBytes = 0
		s.recvMu.Unlock()
		if s.cb.OnClosed != nil {
			s.cb.OnClosed(s.ID)
		}
	})
	_ = releaseAll
}

func (s *Stream) LocalAddr() net.Addr  { return s.cb.LocalAddr }
func (s *Stream) RemoteAddr() net.Addr { return s.cb.RemoteAddr }

func (s *Stream) SetDeadline(t time.Time) error {
	_ = s.SetReadDeadline(t)
	return s.SetWriteDeadline(t)
}

func (s *Stream) SetReadDeadline(t time.Time) error {
	s.recvMu.Lock()
	s.readDeadline = t
	s.recvMu.Unlock()
	signalChan(s.recvNotify)
	return nil
}

func (s *Stream) SetWriteDeadline(t time.Time) error {
	s.sendMu.Lock()
	s.writeDeadline = t
	s.sendMu.Unlock()
	signalChan(s.sendNotify)
	return nil
}

func isCoveredBySACK(start, end uint64, ranges []frame.SACKRange) bool {
	for _, r := range ranges {
		if r.Start <= start && r.End >= end {
			return true
		}
	}
	return false
}

func signalChan(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
