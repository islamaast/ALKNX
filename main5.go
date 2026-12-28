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

type faceRow struct {
	sym     string
	price   float64
	rsi     float64
	rvol    float64
	volume  float64
	moneyIn float64
	macd    float64
	score   float64
}

var lastAnalyze time.Time
var lastSessionRanking time.Time

func analyze() {
	if !historyReady {
		return
	}
	// throttle: at most once per 30 seconds
	if time.Since(lastAnalyze) < 30*time.Second {
		return
	}
	lastAnalyze = time.Now()

	mu.RLock()
	defer mu.RUnlock()

	var rows []faceRow
	for sym, b := range buckets {
		if !passesStorageFilter(sym, b) {
			continue
		}
		if len(b) < 2 {
			continue
		}
		last := b[len(b)-1]
		price := last[2]
		vol := last[3]

		// RSI over last 14 closes from pricesHist
		rsi := 50.0
		ph := pricesHist[sym]
		if len(ph) >= 15 {
			gain, loss := 0.0, 0.0
			for i := len(ph) - 14; i < len(ph); i++ {
				diff := ph[i] - ph[i-1]
				if diff > 0 {
					gain += diff
				} else {
					loss -= diff
				}
			}
			if loss == 0 {
				rsi = 100
			} else {
				rs := gain / loss
				rsi = 100 - 100/(1+rs)
			}
		}

		// RVOL vs average of previous 20 buckets
		rvol := 1.0
		if len(b) >= 21 {
			sum := 0.0
			for i := len(b) - 21; i < len(b)-1; i++ {
				sum += b[i][3]
			}
			avg := sum / 20
			if avg > 0 {
				rvol = vol / avg
			}
		}

		moneyIn := vol * price

		macd := 0.0
		if h, ok := macdHist[sym]; ok && len(h) > 0 {
			macd = h[len(h)-1]
		}

		rows = append(rows, faceRow{sym, price, rsi, rvol, vol, moneyIn, macd, macd})
	}

	sort.Slice(rows, func(i, j int) bool { return rows[i].score > rows[j].score })
	n := 10
	if len(rows) < n {
		n = len(rows)
	}
	if n == 0 {
		return
	}
	fmt.Print("=== filtered ranking ===\n")
	for i := 0; i < n; i++ {
		r := rows[i]
		fmt.Print(r.sym,
			" price=", r.price,
			" rsi=", r.rsi,
			" rvol=", r.rvol,
			" vol=", r.volume,
			" moneyIn=", r.moneyIn,
			" macd=", r.macd,
			" score=", r.score, "\n")
	}
}

func printSessionRanking() {
    // throttle: at most once per 1 minute
    if time.Since(lastSessionRanking) < 1*time.Minute {
        return
    }
    lastSessionRanking = time.Now()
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
