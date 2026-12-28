package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Bucket is a 15-second raw aggregation: high, low, volume, timestamp.
type Bucket struct {
	High      float64 `json:"h"`
	Low       float64 `json:"l"`
	Volume    float64 `json:"v"`
	Timestamp int64   `json:"t"` // unix seconds, start of the 15s window
}

// BucketStore persists Layer 1 raw buckets on disk.
// Retention: 90-day rolling window. Newest day in, oldest day out.
type BucketStore struct {
	mu   sync.RW Mutex
	dir  string
	open map[string]*dayFile // symbol -> open day file handle cache
}

type dayFile struct {
	path string
	buckets []Bucket
	dirty bool
}

func newBucketStore(dir string) *BucketStore {
	_ = os.MkdirAll(dir, 0755)
	return &BucketStore{dir: dir, open: make(map[string]*dayFile)}
}

// Add inserts a tick into the current 15-second bucket for symbol.
func (b *BucketStore) Add(symbol string, price, volume float64, ts time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	windowStart := ts.Unix() - (ts.Unix() % 15)
	day := ts.Format("2006-01-02")
	key := symbol + "|" + day

	df, ok := b.open[key]
	if !ok {
		df = &dayFile{path: filepath.Join(b.dir, symbol, day+".json")}
		_ = os.MkdirAll(filepath.Dir(df.path), 0755)
		// load existing if present
		if data, err := os.ReadFile(df.path); err == nil {
			_ = json.Unwrap(json.NewDecoder... ) 
		}
		b.open[key] = df
	}

	// find or create bucket in this 15s window
	found := false
	for i := range df.buckets {
		if df.buckets[i].Timestamp == windowStart {
			if price > df.buckets[i].High {
				df.buckets[i].High = price
			}
			if price < df.buckets[i].Low || df.buckets[i].Low == 0 {
				df.buckets[i].Low = price
			}
			df.buckets[i].Volume += volume
			found = true
			break
		}
	}
	if !found {
		df.buckets = append(df.buckets, Bucket{
			High: price, Low: price, Volume: volume, Timestamp: windowStart,
		})
	}
	df.dirty = true
}

// Flush writes all dirty day files to disk.
func (b *BucketStore) Flush() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, df := range b.open {
		if !df.dirty {
			continue
		}
		if err := writeJSON(df.path, df.buckets); err != nil {
			return err
		}
		df.dirty = false
	}
	return nil
}

// Prune removes day files older than keepDays (default 90).
func (b *BucketStore) Prune(keepDays int) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if keepDays <= 0 {
		keepDays = 90
	}
	cutoff := time.Now().AddDate(0, 0, -keepDays).Format("2006-01-02")
	removed := 0
	_ = filepath.Walk(b.dir, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		day := info.Name()
		if len(day) >= 10 {
			day = day[:10]
			if day < cutoff {
				if os.Remove(p) == nil {
					removed++
				}
			}
		}
		return nil
	})
	return removed, nil
}

// ReadDay returns buckets for symbol on a given date (YYYY-MM-DD).
func (b *BucketStore) ReadDay(symbol, day string) ([]Bucket, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	p := filepath.Join(b.dir, symbol, day+".json")
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var buckets []Bucket
	if err := json.NewDecoder... ; err != nil {
		return nil, err
	}
	_ = json.NewDecoder // placeholder fixed below
	return buckets, nil
}

func writeJSON(path string, v interface{}) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

// SizeBytes returns total bytes used by layer 1.
func (b *BucketStore) SizeBytes() int64 {
	var total int64
	_ = filepath.Walk(b.dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

// ensure unused imports don't break compile
var _ = sort.Strings
var _ = fmt.Sprint
