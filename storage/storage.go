package storage

import (
	"os"
	"path/filepath"
	"sync"
)

// Store is the top-level storage system.
// Layer 0: RAM Window   - 3-hour rolling buffer, trims on the fly
// Layer 1: Raw Buckets  - 15s OHLC+volume, 90-day rolling window (disk)
// Layer 2: Session Slices - 30m aggregates, 90 days (disk)
// Layer 3: Headlines     - daily summary per session, kept forever (disk)
type Store struct {
	mu        sync.RWMutex
	root      string
	Window    *Window
	Buckets   *BucketStore
	Slices    *SliceStore
	Headlines *HeadlineStore
	Cleanup   *CleanupJob
}

func New(root string) (*Store, error) {
	if err := os.MkdirAll(root, 0755); err != nil {
		return nil, err
	}
	s := &Store{
		root:      root,
		Window:    newWindow(),
		Buckets:   newBucketStore(filepath.Join(root, "layer1_buckets")),
		Slices:    newSliceStore(filepath.Join(root, "layer2_slices")),
		Headlines: newHeadlineStore(filepath.Join(root, "layer3_headlines")),
	}
	s.Cleanup = newCleanupJob(s)
	return s, nil
}

// DiskFreePercent returns free disk space as a percentage of total.
func DiskFreePercent(path string) (float64, error) {
	var stat syscallStat
	if err := statDisk(path, &stat); err != nil {
		return 0, err
	}
	if stat.Total == 0 {
		return 100, nil
	}
	return float64(stat.Free) / float64(stat.Total) * 100, nil
}
