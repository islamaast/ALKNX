package main

import (
	"fmt"
	"net/http"
	"os"
	"time"
)

func main() {
	if err := openStore("."); err != nil {
		fmt.Print("openStore error: ", err, "\n")
		os.Exit(1)
	}
	defer storeDB.Close()

	loadSettings()
	go loadHistory()
	go cleanupLoop(nil)

	go func() {
		mux := http.NewServeMux()
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			if cfg.AuthEnabled && !checkAuth(r) {
				http.Error(w, "Unauthorized", 401)
				return
			}
			fmt.Fprint(w, "OK")
		})
		http.ListenAndServe(":8080", mux)
	}()

	idx := 0
	for {
		if idx >= len(exchanges) {
			idx = 0
		}
		ex := exchanges[idx]
		stop := make(chan struct{})

		if ex.kind != "binance" {
			go func() {
				ticker := time.NewTicker(60 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-ticker.C:
						if testBinance() {
							fmt.Print("Binance is back online, switching back...\n")
							close(stop)
							return
						}
					case <-stop:
						return
					}
				}
			}()
		}

		err := runConn(ex, stop)
		if err != nil {
			fmt.Print("Connection error on ", ex.name, ": ", err, "\n")
		}
		idx++
	}
}

func checkAuth(r *http.Request) bool {
	u, p, ok := r.BasicAuth()
	if !ok {
		return false
	}
	return u == cfg.AuthUsername && p == cfg.AuthPassword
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
	// Layer 1: buckets older than configured retention.
	cut1 := time.Now().Add(-time.Duration(cfg.Layer1RetentionDays) * 24 * time.Hour).Unix()
	storeMu.Lock()
	storeDB.Exec(`DELETE FROM buckets WHERE ts < ?`, cut1)
	// Layer 2: aggregates older than configured retention.
	cut2 := time.Now().Add(-time.Duration(cfg.Layer2RetentionDays) * 24 * time.Hour).Format("2006-01-02")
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
