package storage

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Slice is a 30-minute session aggregate.
type Slice struct {
	Open        float64 `json:"o"`
	High        float64 `json:"h"`
	Low         float64 `json:"l"`
	Close       float64 `json:"c"`
	Volume      float64 `json:"v"`
	BucketCount int     `json:"n"`
	Timestamp   int64   `json:"t"`
}

// SliceStore persists Layer 2 session slices on disk.
// Retention: 90 days.
type SliceStore struct {
	mu   sync.RWMutex
	dir  string
	open map[string]*sliceDay
}

type sliceDay struct {
	path   string
	slices []Slice
	dirty  bool
}

func newSliceStore(dir string) *SliceStore {
	_ = os.MkdirAll(dir, 0755)
	return &SliceStore{dir: dir, open: make(map[string]*sliceDay)}
}

// Add records a completed 30-minute slice for symbol.
func (s *SliceStore) Add(symbol string, sl Slice) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ts := time.Unix(sl.Timestamp, 0)
	day := ts.Format("2006-01-02")
	key := symbol + "|" + day

	df, ok := s.open[key]
	if !ok {
		df = &sliceDay{path: filepath.Join(s.dir, symbol, day+".json")}
		_ = os.MkdirAll(filepath.Dir(df.path), 0755)
		if data, err := os.ReadFile(df.path); err == nil {
			var existing []Slice
			if json.NewDecoder(bytes.NewReader(data)).Decode(&existing) == nil {
				df.slices = existing
			}
		}
		s.open[key] = df
	}
	df.slices = append(df.slices, sl)
	df.dirty = true
}

// Flush writes dirty slice files.
func (s *SliceStore) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, df := range s.open {
		if df.dirty {
			if err := writeJSON(df.path, df.slices); err != nil {
				return err
			}
			df.dirty = false
		}
	}
	return nil
}

// Prune removes records older than keepDays (default 90).
func (s *SliceStore) Prune(keepDays int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if keepDays <= 0 {
		keepDays = 90
	}
	cutoff := time.Now().AddDate(0, 0, -keepDays).Format("2006-01-02")
	removed := 0
	_ = filepath.Walk(s.dir, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		name := info.Name()
		if len(name) >= 10 && name[:10] < cutoff {
			if os.Remove(p) == nil {
				removed++
			}
		}
		return nil
	})
	return removed, nil
}

// SizeBytes returns total bytes used by layer 2.
func (s *SliceStore) SizeBytes() int64 {
	var total int64
	_ = filepath.Walk(s.dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}
