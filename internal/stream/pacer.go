package stream

import (
	"sync"
	"time"

	"github.com/Lihaila/skylarp/internal/profile"
)

const (
	minPacingRateBps     = 256 * 1024       // 256 KiB/s floor so recovery never stalls
	defaultInitialRate   = 8 * 1024 * 1024  // 8 MiB/s startup probe rate
	defaultMaxRate       = 250 * 1024 * 1024 // 250 MiB/s (~2 Gbps) uncapped ceiling
	bwWindowDuration     = 2 * time.Second
)

type bwSample struct {
	at   time.Time
	rate float64
}

// Pacer implements BBR-inspired delivery-rate congestion control and token-bucket pacing.
// Crucially, random packet loss NEVER halves cwnd or pacing rate; pacing tracks actual
// measured bottleneck bandwidth (BtlBw) and minimum RTT (MinRTT).
type Pacer struct {
	mu           sync.Mutex
	maxRateBps   float64
	btlBw        float64
	minRTT       time.Duration
	samples      []bwSample

	// Delivery tracking window
	winStart     time.Time
	winDelivered int64

	// ProbeBW pacing gain cycle (8 phases like BBRv1/v2)
	cycleIdx     int
	cycleAt      time.Time

	// Token bucket
	nextSendAt   time.Time
}

var probeBWGains = [8]float64{1.25, 0.85, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0}

func NewPacer(maxRateBytesPerSec float64) *Pacer {
	if maxRateBytesPerSec <= 0 {
		maxRateBytesPerSec = defaultMaxRate
	}
	initRate := float64(defaultInitialRate)
	if initRate > maxRateBytesPerSec {
		initRate = maxRateBytesPerSec
	}
	now := time.Now()
	return &Pacer{
		maxRateBps: maxRateBytesPerSec,
		btlBw:      initRate,
		minRTT:     50 * time.Millisecond,
		winStart:   now,
		cycleAt:    now,
		nextSendAt: now,
	}
}

// OnAck updates the delivery-rate estimator and MinRTT when bytes are acknowledged.
func (p *Pacer) OnAck(ackedBytes int64, rtt time.Duration, now time.Time) {
	if ackedBytes <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if rtt > 0 && rtt < p.minRTT {
		p.minRTT = rtt
	}
	p.winDelivered += ackedBytes
	elapsed := now.Sub(p.winStart)
	minInterval := p.minRTT / 2
	if minInterval < 20*time.Millisecond {
		minInterval = 20 * time.Millisecond
	}
	if elapsed >= minInterval {
		rate := float64(p.winDelivered) / elapsed.Seconds()
		p.winStart = now
		p.winDelivered = 0

		// Record in windowed max filter
		p.samples = append(p.samples, bwSample{at: now, rate: rate})
		cutoff := now.Add(-bwWindowDuration)
		keep := 0
		maxRate := 0.0
		for _, s := range p.samples {
			if s.at.After(cutoff) {
				p.samples[keep] = s
				keep++
				if s.rate > maxRate {
					maxRate = s.rate
				}
			}
		}
		p.samples = p.samples[:keep]
		if maxRate > 0 {
			// Blend smoothly upward rapidly, downward slowly
			if maxRate > p.btlBw {
				p.btlBw = maxRate
			} else {
				p.btlBw = 0.8*p.btlBw + 0.2*maxRate
			}
		}
	}

	// Advance ProbeBW phase once per minRTT
	cycleStep := p.minRTT
	if cycleStep < 30*time.Millisecond {
		cycleStep = 30 * time.Millisecond
	}
	if now.Sub(p.cycleAt) >= cycleStep {
		p.cycleIdx = (p.cycleIdx + 1) % len(probeBWGains)
		p.cycleAt = now
	}
}

// RateBps returns the current paced sending rate in bytes/sec.
func (p *Pacer) RateBps() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.btlBw * probeBWGains[p.cycleIdx]
	if r < minPacingRateBps {
		r = minPacingRateBps
	}
	if r > p.maxRateBps {
		r = p.maxRateBps
	}
	return r
}

// Cwnd returns the target congestion window in bytes (BDP * 2.5, immune to random loss).
func (p *Pacer) Cwnd(rtt time.Duration) int64 {
	p.mu.Lock()
	bw := p.btlBw
	mr := p.minRTT
	p.mu.Unlock()

	if rtt > mr {
		mr = rtt
	}
	if mr < 10*time.Millisecond {
		mr = 10 * time.Millisecond
	}
	cwnd := int64(bw * mr.Seconds() * 2.5)
	minCwnd := int64(256 * 1024)
	maxCwnd := int64(profile.DefaultStreamWindow)
	if profile.LowMemory {
		minCwnd = 96 * 1024
	}
	if cwnd < minCwnd {
		cwnd = minCwnd
	}
	if cwnd > maxCwnd {
		cwnd = maxCwnd
	}
	return cwnd
}

// Reserve paces sending `bytes` and returns how long the caller should sleep (0 if ready now).
func (p *Pacer) Reserve(bytes int, now time.Time) time.Duration {
	if bytes <= 0 {
		return 0
	}
	rate := p.RateBps()
	dur := time.Duration(float64(bytes) / rate * float64(time.Second))

	p.mu.Lock()
	if now.After(p.nextSendAt) {
		// Allow small burst credit (up to 4ms) so OS timer jitter doesn't starve throughput
		p.nextSendAt = now.Add(dur)
		p.mu.Unlock()
		return 0
	}
	wait := p.nextSendAt.Sub(now)
	if wait > 20*time.Millisecond {
		// Don't accumulate excessive pacing debt
		p.nextSendAt = now.Add(20 * time.Millisecond)
		wait = 20 * time.Millisecond
	} else {
		p.nextSendAt = p.nextSendAt.Add(dur)
	}
	p.mu.Unlock()
	return wait
}
