package cleaner

import (
	"sync/atomic"
	"time"
)

type Progress struct {
	Total   int64
	Dropped int64 // approximate: incremented by len(chunk) on each successful chunk DROP
	Failed  int64 // number of tables that could not be dropped after all retries
	start   time.Time
}

func newProgress(total int) *Progress {
	return &Progress{Total: int64(total), start: time.Now()}
}

func (p *Progress) AddDropped(n int) {
	atomic.AddInt64(&p.Dropped, int64(n))
}

func (p *Progress) AddFailed(n int) {
	atomic.AddInt64(&p.Failed, int64(n))
}

// runReporter prints a progress line once per interval until done is signalled.
func runReporter(p *Progress, logger *Logger, interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			p.printOnce(logger)
			return
		case <-ticker.C:
			p.printOnce(logger)
		}
	}
}

func (p *Progress) printOnce(logger *Logger) {
	dropped := atomic.LoadInt64(&p.Dropped)
	failed := atomic.LoadInt64(&p.Failed)
	total := p.Total
	elapsed := time.Since(p.start).Seconds()
	if elapsed < 1 {
		elapsed = 1
	}
	rate := float64(dropped) / elapsed
	left := total - dropped
	if left < 0 {
		left = 0
	}
	var etaStr string
	if rate > 0 {
		etaSec := float64(left) / rate
		eta := time.Duration(etaSec) * time.Second
		etaStr = eta.Truncate(time.Second).String()
	} else {
		etaStr = "n/a"
	}
	percent := 0.0
	if total > 0 {
		percent = float64(dropped) * 100 / float64(total)
	}
	logger.Status("Progress: %d/%d (%.2f%%) failed=%d rate=%.2f tbl/s ETA=%s",
		dropped, total, percent, failed, rate, etaStr)
}
