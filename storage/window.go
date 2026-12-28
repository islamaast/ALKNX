package storage

import (
	"sync"
	"time"
)

// Window is a 3-hour rolling in-RAM buffer of raw 15-second buckets.
// It sits on top of layer 1 (disk, 90 days) without touching it.
// Buckets older than windowHours are dropped as new ones arrive.
const windowHours = 3

type Window struct {
	mu      sync.RWmutex
	buckets map[string][]Bucket // symbol -> buckets, newest last
}

func newWindow() *Window {
	return &Window{buckets: make(map[string][]Bucket)}
}

// Add inserts or updates a bucket for symbol at ts. Trims anything older than 3 hours.
func (w *Window) Add(symbol string, price, volume float64, ts time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()

	windowStart := ts.Unix() - (ts.Unix() % 15)
	cutoff := ts.Unix() - int64(windowHours*3600)

	b := w.buckets[symbol]
	found := false
	for i := range b {
		if b[i].Timestamp == windowStart {
			if price > b[i].High {
				b[i].High = price
			}
			if price < b[i].Low || b[i].Low == 0 {
				b[i].Low = price
			}
			b[i].Volume += volume
			found = true
			break
		}
	}
	if !found {
		b = append(b, Bucket{High: price, Low: price, Volume: volume, Timestamp: windowStart})
	}

	// trim anything older than 3 hours
	trimIdx := 0
	for trimIdx < len(b) && b[trimIdx].Timestamp < cutoff {
		trimIdx++
	}
	w.buckets[symbol] = b[trimIdx:]
}

// Get returns the current 3-hour bucket window for symbol (newest last).
func (w *Window) Get(symbol string) []Bucket {
	w.mu.RLock()
	defer w.mu.RUnlock()
	src := w.buckets[symbol]
	out := make([]Bucket, len(src))
	copy(out, src)
	return out
}

// Size returns total buckets held across all symbols.
func (w *Window) Size() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	total := 0
	for _, b := range w.buckets {
		total += len(b)
	}
	return total
}
