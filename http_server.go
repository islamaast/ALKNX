package main

import (
	"encoding/json"
	"net/http"
	"sort"
)

type candle struct {
	Time   int64   `json:"time"`
	Open   float64 `json:"open"`
	High   float64 `json:"high"`
	Low    float64 `json:"low"`
	Volume float64 `json:"volume"`
}

const (
	authUser = "Captainfarag7@gmail.com"
	authPass = "Hggihgpht/01002693887"
)

func init() {
	http.HandleFunc("/buckets", basicAuth(handleBuckets))
	go http.ListenAndServe(":8080", nil)
}

func basicAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != authUser || pass != authPass {
			w.Header().Set("WWW-Authenticate", `Basic realm="restricted"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func handleBuckets(w http.ResponseWriter, r *http.Request) {
	sym := r.URL.Query().Get("symbol")
	if sym == "" {
		http.Error(w, "symbol required", http.StatusBadRequest)
		return
	}
	mu.RLock()
	b := buckets[sym]
	mu.RUnlock()
	out := make([]candle, 0, len(b))
	for _, row := range b {
		out = append(out, candle{
			Time:   int64(row[0]) * bucketSec,
			Open:   row[1],
			High:   row[2],
			Low:    row[1],
			Volume: row[3],
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time < out[j].Time })
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
