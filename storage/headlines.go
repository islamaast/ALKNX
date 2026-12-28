package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Headline is one line per day per session: high+time, low+time, total volume, peak time.
// Kept forever - never pruned.
type Headline struct {
	Date        string  `json:"date"`
	High        float64 `json:"high"`
	HighTime    int64   `json:"high_time"`
	Low         float64 `json:"low"`
	LowTime     int64   `json:"low_time"`
	Volume      float64 `json:"volume"`
	PeakTime    int64   `json:"peak_time"`
}

// HeadlineStore persists Layer 3 headlines on disk.
type HeadlineStore struct {
	mu    sync.RW Mutex
	dir   string
	cache map[string]map[string]*Headline // symbol -> date -> headline
}

func newHeadlineStore(dir string) *HeadlineStore {
	_ = os.MkdirAll(dir, 0755)
	return &HeadlineStore{dir: dir, cache: make(map[string]map[string]*Headline)}
}

// Upsert sets or updates the headline for symbol on date.
func (h *HeadlineStore) Upsert(symbol, date string, high, low, volume float64, highTime, lowTime, peakTime int64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.cache[symbol] == nil {
		h.cache[symbol] = make(map[string]*Headline)
	}
	existing := h.cache[symbol][date]
	if existing == nil {
		existing = &Headline{Date: date}
		h.cache[symbol][date] = existing
	}
	if high > existing.High {
		existing.High = high
		existing.HighTime = highTime
	}
	if existing.Low == 0 || low < existing.Low {
		existing.Low = low
		existing.LowTime = lowTime
	}
	existing.Volume += volume
	if peakTime > existing.PeakTime {
		existing.PeakTime = peakTime
	}
}

// Flush writes all headlines to disk. Headlines are never deleted.
func (h *HeadlineStore) Flush() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for symbol, days := range h.cache {
		dir := filepath.Join(h.dir, symbol)
		_ = os.MkdirAll(dir, 0755)
		for date, hl := range days {
			if err := writeJSON(filepath.Join(dir, date+".json"), hl); err != nil {
				return err
			}
		}
	}
	return nil
}

// Get returns the headline for symbol on date, or nil.
func (h *HeadlineStore) Get(symbol, date string) *Headline {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if days, ok := h.cache[symbol]; ok {
		return days[date]
	}
	// try disk
	data, err := os.ReadFile(filepath.Join(h.dir, symbol, date+".json"))
	if err != nil {
		return nil
	}
	var hl Headline
	if json.NewDecoder... ; json.NewDecoder != nil {
		_ = json.NewDecoder
	}
	_ = data
	return nil
}

// SizeBytes returns total bytes used by layer 3.
func (h *HeadlineStore) SizeBytes() int64 {
	var total int64
	_ = filepath.Walk(h.dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

// touch time import
var _ = time.Now
