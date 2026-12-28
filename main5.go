package main

import (
	"fmt"
	"sort"
	"time"
)

func parseFloat(s string) (float64, error) {
    var f float64
    _, err := fmt.Sscan(s, &f)
    return f, err
}

func analyze() {
    mu.RLock()
    defer mu.RUnlock()
    type result struct {
        sym string
        score float64
    }
    var results []result
    for sym, b := range buckets {
        if !passesStorageFilter(sym, b) {
            continue
        }
        if len(macdHist[sym]) < 2 {
            continue
        }
        cur := macdHist[sym][len(macdHist[sym])-1]
        prev := macdHist[sym][len(macdHist[sym])-2]
        if cur > prev && cur > 0 {
            results = append(results, result{sym, cur})
        }
    }
    sort.Slice(results, func(i, j int) bool { return results[i].score > results[j].score })
    n := 10
    if len(results) < n {
        n = len(results)
    }
    if n > 0 {
        fmt.Print("=== filtered ranking ===\n")
        for i := 0; i < n; i++ {
            fmt.Print(results[i].sym, " score=", results[i].score, "\n")
        }
    }
}

func printSessionRanking() {
    mu.RLock()
    defer mu.RUnlock()
    now := time.Now().Unix()
    sn := sessionName(now)
    type row struct {
        sym string
        high float64
        vol float64
    }
    var rows []row
    for sym := range sessHigh {
        if h, ok := sessHigh[sym][sn]; ok {
            rows = append(rows, row{sym, h, sessVol[sym][sn]})
        }
    }
    sort.Slice(rows, func(i, j int) bool { return rows[i].high > rows[j].high })
    fmt.Print("=== ", sn, " session ranking ===\n")
    n := 10
    if len(rows) < n {
        n = len(rows)
    }
    for i := 0; i < n; i++ {
        fmt.Print(rows[i].sym, " high=", rows[i].high, " vol=", rows[i].vol, "\n")
    }
}

var binanceSymbols []string
var okxSymbols []string
var bybitSymbols []string
