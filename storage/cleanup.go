package storage

import (
	"log"
	"sync"
	"time"
)

const (
	minFreeDiskPercent = 20.0
	cleanupInterval    = 24 * time.Hour
	bucketKeepDays    = 90
	sliceKeepDays     = 90
)

// CleanupJob runs in the background every 24 hours.
// 1. Prunes layer 1 (buckets) older than 90 days.
// 2. Prunes layer 2 (slices) older than 90 days.
// 3. Headlines are NEVER pruned.
// 4. If free disk still below 20%, aggressively deletes oldest layer-1 days,
//    then oldest layer-2 records, until free space recovers.
type CleanupJob struct {
	store  *Store
	stopCh chan struct{}
	mu     sync. Mutex
	last   time.Time
}

func newCleanupJob(s *Store) *CleanupJob {
	return &CleanupJob{store: s, stopCh: make(chan struct{})}
}

// Start begins the background cleanup loop. Non-blocking.
func (c *CleanupJob) Start() {
	go func() {
		// run once immediately on start
		c.run()
		ticker := time.NewTicker(cleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.run()
			case <-c.stopCh:
				return
			}
		}
	}()
}

// Stop halts the cleanup loop.
func (c *CleanupJob) Stop() {
	close(c.stopCh)
}

func (c *CleanupJob) run() {
	c.mu.Lock()
	defer c.mu.Unlock()

	// flush everything first
	_ = c.store.Buckets.Flush()
	_ = c.store.Slices.Flush()
	_ = c.store.Headlines.Flush()

	// 1. standard 90-day prune on layers 1 and 2
	n1, _ := c.store.Buckets.Prune(bucketKeepDays)
	n2, _ := c.store.Slices.Prune(sliceKeepDays)

	// 2. enforce 20% minimum free disk - emergency purge if needed
	free, err := DiskFreePercent(c.store.root)
	if err == nil && free < minFreeDiskPercent {
		log.Printf("[cleanup] free disk %.1f%% < 20%%, emergency purge started", free)
		c.emergencyPurge()
	}

	free, _ = DiskFreePercent(c.store.root)
	c.last = time.Now()
	log.Printf("[cleanup] done: pruned %d bucket days, %d slice days; free disk now %.1f%%", n1, n2, free)
}

// emergencyPurge deletes oldest layer-1 day files first, then layer-2,
// repeating until free disk >= 20%. Headlines are untouchable.
func (c *CleanupJob) emergencyPurge() {
	for {
		free, err := DiskFreePercent(c.store.root)
		if err != nil || free >= minFreeDiskPercent {
			return
		}
		// try layer 1 first
		removed, _ := c.store.Buckets.Prune(1) // keep only 1 day -> deletes everything older
		if removed > 0 {
			log.Printf("[cleanup] emergency: removed %d oldest bucket day(s)", removed)
			continue
		}
		// layer 1 exhausted, try layer 2
		removed, _ = c.store.Slices.Prune(1)
		if removed > 0 {
			log.Printf("[cleanup] emergency: removed %d oldest slice day(s)", removed)
			continue
		}
		// nothing left to delete
		log.Printf("[cleanup] emergency: no more deletable data; headlines preserved")
		return
	}
}

// LastRun returns when the cleanup last executed.
func (c *CleanupJob) LastRun() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}
