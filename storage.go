package main

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

var (
	storeDB *sql.DB
	storeMu sync.RWMutex
)

// BucketRow is one 15-second bucket persisted to disk.
type BucketRow struct {
	Symbol string
	Bucket int64
	Low    float64
	High   float64
	Volume float64
	Ts     int64
}

// SessionAggRow is a 30-minute aggregated slice inside a session.
type SessionAggRow struct {
	Symbol      string
	Date        string
	Session     string
	Slice       int
	Low         float64
	High        float64
	Volume      float64
	Open        float64
	Close       float64
	BucketCount int
}

// HeadlineRow is the permanent daily summary per symbol per session.
type HeadlineRow struct {
	Symbol     string
	Date       string
	Session    string
	Open       float64
	High       float64
	HighTime   int64
	Low        float64
	LowTime    int64
	Close      float64
	Volume     float64
	PeakBucket int64
}

func openStore(dir string) error {
	path := filepath.Join(dir, "market.db")
	db, err := sql.Open("sqlite", path+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		return err
	}
	if _, err := db.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		return err
	}
	storeDB = db
	return migrate()
}

func migrate() error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS buckets (
			symbol TEXT NOT NULL,
			bucket INTEGER NOT NULL,
			low REAL NOT NULL,
			high REAL NOT NULL,
			volume REAL NOT NULL,
			ts INTEGER NOT NULL,
			PRIMARY KEY (symbol, bucket)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_buckets_ts ON buckets(ts)`,
		`CREATE TABLE IF NOT EXISTS session_aggs (
			symbol TEXT NOT NULL,
			date TEXT NOT NULL,
			session TEXT NOT NULL,
			slice INTEGER NOT NULL,
			low REAL NOT NULL,
			high REAL NOT NULL,
			volume REAL NOT NULL,
			open REAL NOT NULL,
			close REAL NOT NULL,
			bucket_count INTEGER NOT NULL,
			PRIMARY KEY (symbol, date, session, slice)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_aggs_date ON session_aggs(date)`,
		`CREATE TABLE IF NOT EXISTS headlines (
			symbol TEXT NOT NULL,
			date TEXT NOT NULL,
			session TEXT NOT NULL,
			open REAL NOT NULL,
			high REAL NOT NULL,
			high_time INTEGER NOT NULL,
			low REAL NOT NULL,
			low_time INTEGER NOT NULL,
			close REAL NOT NULL,
			volume REAL NOT NULL,
			peak_bucket INTEGER NOT NULL,
			PRIMARY KEY (symbol, date, session)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_headlines_date ON headlines(date)`,
	}
	for _, q := range queries {
		if _, err := storeDB.Exec(q); err != nil {
			return err
		}
	}
	// Add bucket_count column to existing session_aggs tables that lack it.
	_, _ = storeDB.Exec(`ALTER TABLE session_aggs ADD COLUMN bucket_count INTEGER NOT NULL DEFAULT 0`)
	return nil
}

// saveBucket persists a single 15-second bucket (layer 1).
func saveBucket(sym string, bk int64, low, high, vol float64) {
	if storeDB == nil {
		return
	}
	storeMu.Lock()
	defer storeMu.Unlock()
	_, err := storeDB.Exec(
		`INSERT INTO buckets(symbol, bucket, low, high, volume, ts) VALUES(?, ?, ?, ?, ?, ?)
		 ON CONFLICT(symbol, bucket) DO UPDATE SET
			low=MIN(low, excluded.low), high=MAX(high, excluded.high),
			volume=excluded.volume, ts=excluded.ts`,
		sym, bk, low, high, vol, bk*bucketSec,
	)
	if err != nil {
		fmt.Print("store bucket err: ", err, "\n")
	}
}

// saveSessionAgg persists a 30-minute session slice (layer 2).
func saveSessionAgg(sym, date, sess string, slice int, low, high, vol, open, close float64, bucketCount int) {
	if storeDB == nil {
		return
	}
	storeMu.Lock()
	defer storeMu.Unlock()
	_, err := storeDB.Exec(
		`INSERT INTO session_aggs(symbol, date, session, slice, low, high, volume, open, close, bucket_count)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(symbol, date, session, slice) DO UPDATE SET
			low=MIN(low, excluded.low), high=MAX(high, excluded.high),
			volume=excluded.volume, open=excluded.open, close=excluded.close,
			bucket_count=excluded.bucket_count`,
		sym, date, sess, slice, low, high, vol, open, close, bucketCount,
	)
	if err != nil {
		fmt.Print("store agg err: ", err, "\n")
	}
}

// saveHeadline upserts the permanent daily headline (layer 3).
func saveHeadline(h HeadlineRow) {
	if storeDB == nil {
		return
	}
	storeMu.Lock()
	defer storeMu.Unlock()
	_, err := storeDB.Exec(
		`INSERT INTO headlines(symbol, date, session, open, high, high_time, low, low_time, close, volume, peak_bucket)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(symbol, date, session) DO UPDATE SET
			high=MAX(headlines.high, excluded.high),
			high_time=CASE WHEN excluded.high > headlines.high THEN excluded.high_time ELSE headlines.high_time END,
			low=MIN(headlines.low, excluded.low),
			low_time=CASE WHEN excluded.low < headlines.low THEN excluded.low_time ELSE headlines.low_time END,
			close=excluded.close, volume=headlines.volume+excluded.volume,
			peak_bucket=CASE WHEN excluded.volume > headlines.volume THEN excluded.peak_bucket ELSE headlines.peak_bucket END`,
		h.Symbol, h.Date, h.Session, h.Open, h.High, h.HighTime, h.Low, h.LowTime, h.Close, h.Volume, h.PeakBucket,
	)
	if err != nil {
		fmt.Print("store headline err: ", err, "\n")
	}
}

// cleanupLoop enforces the rolling windows and the free-disk floor.
func cleanupLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(24 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			enforceRetention()
		case <-stop:
			return
		}
	}
}

func enforceRetention() {
	if storeDB == nil {
		return
	}
	// Layer 1: buckets older than 90 days (3 months).
	cut1 := time.Now().Add(-90 * 24 * time.Hour).Unix()
	storeMu.Lock()
	storeDB.Exec(`DELETE FROM buckets WHERE ts < ?`, cut1)
	// Layer 2: aggregates older than 90 days (3 months).
	cut2 := time.Now().Add(-90 * 24 * time.Hour).Format("2006-01-02")
	storeDB.Exec(`DELETE FROM session_aggs WHERE date < ?`, cut2)
	storeMu.Unlock()

	// Disk floor: if free space below threshold, purge oldest buckets in batches.
	for {
		free, total := diskFreeRatio()
		if free >= cfg.MinFreeDiskPercent || total == 0 {
			break
		}
		storeMu.Lock()
		res, err := storeDB.Exec(`DELETE FROM buckets WHERE ts = (SELECT MIN(ts) FROM buckets)`)
		storeMu.Unlock()
		if err != nil {
			fmt.Print("disk purge err: ", err, "\n")
			break
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			break
		}
		fmt.Print("disk below floor, purged oldest bucket batch\n")
	}
}

// diskFreeRatio returns free percent and total bytes of the volume holding the db.
func diskFreeRatio() (float64, uint64) {
	dir := "."
	if storeDB != nil {
		// best-effort: use cwd
	}
	var stat os.FileInfo
	var err error
	if stat, err = os.Stat("market.db"); err != nil {
		return 100, 0
	}
	_ = stat
	// Use syscall-free approach: check the data dir.
	usage, err := diskUsage(dir)
	if err != nil {
		return 100, 0
	}
	if usage.Total == 0 {
		return 100, 0
	}
	return float64(usage.Free) / float64(usage.Total) * 100, usage.Total
}

type diskUsageInfo struct {
	Free  uint64
	Total uint64
}

// diskUsage is implemented per-OS in disk_unix.go / disk_windows.go.
