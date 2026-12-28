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
