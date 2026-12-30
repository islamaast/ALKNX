package main

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// DailyReport is the stored daily summary for one symbol.
type DailyReport struct {
	Date      string  `json:"date"`
	Symbol    string  `json:"symbol"`
	Score     float64 `json:"score"`
	Direction string  `json:"direction"`
	High      float64 `json:"high"`
	Low       float64 `json:"low"`
	Close     float64 `json:"close"`
	Volume    float64 `json:"volume"`
	VWAP      float64 `json:"vwap"`
	ATR       float64 `json:"atr"`
	Hurst     float64 `json:"hurst"`
	BBPos     string  `json:"bb_pos"`
}

// PeriodReport aggregates daily reports over a window.
type PeriodReport struct {
	Symbol      string  `json:"symbol"`
	Period      string  `json:"period"` // week, month, 2month, 3month, 4month, 5month
	Start       string  `json:"start"`
	End         string  `json:"end"`
	AvgScore    float64 `json:"avg_score"`
	BestDay     string  `json:"best_day"`
	WorstDay    string  `json:"worst_day"`
	Trend       string  `json:"trend"`
	Volatility  float64 `json:"volatility"`
	UpDays      int     `json:"up_days"`
	DownDays    int     `json:"down_days"`
	FlatDays    int     `json:"flat_days"`
	Forecast    string  `json:"forecast"`
	Confidence  float64 `json:"confidence"`
}

var (
	reportsDir string
	reportsMu  sync.RWMutex
)

func initReports(dir string) {
	reportsDir = dir
	_ = os.MkdirAll(dir, 0755)
}

// saveDailyReport appends today's summary for a symbol.
func saveDailyReport(sym string, snap tsSnapshot, high, low, close, vol float64) {
	if reportsDir == "" {
		return
	}
	reportsMu.Lock()
	defer reportsMu.Unlock()

	day := time.Now().Format("2006-01-02")
	symDir := filepath.Join(reportsDir, sym)
	_ = os.MkdirAll(symDir, 0755)

	r := DailyReport{
		Date: day, Symbol: sym, Score: snap.Score, Direction: snap.Direction,
		High: high, Low: low, Close: close, Volume: vol,
		VWAP: snap.VWAP, ATR: snap.ATR, Hurst: snap.Hurst, BBPos: "mid",
	}
	if snap.BBUpper > snap.BBLower {
		if close >= snap.BBUpper {
			r.BBPos = "above_upper"
		} else if close <= snap.BBLower {
			r.BBPos = "below_lower"
		}
	}

	path := filepath.Join(symDir, day+".json")
	data, err := json.Marshal(r)
	if err != nil {
		return
	}
	_ = os.WriteFile(path, data, 0644)
}

// loadDailyReports reads all daily reports for a symbol within the last keepDays.
func loadDailyReports(sym string, keepDays int) []DailyReport {
	if reportsDir == "" {
		return nil
	}
	symDir := filepath.Join(reportsDir, sym)
	entries, err := os.ReadDir(symDir)
	if err != nil {
		return nil
	}
	cutoff := time.Now().AddDate(0, 0, -keepDays).Format("2006-01-02")
	var out []DailyReport
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if len(name) < 10 {
			continue
		}
		day := name[:10]
		if day < cutoff {
			continue
		}
		data, err := os.ReadFile(filepath.Join(symDir, name))
		if err != nil {
			continue
		}
		var r DailyReport
		if json.NewDecoder(bytes.NewReader(data)).Decode(&r) == nil {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Date < out[j].Date })
	return out
}

// buildPeriodReport aggregates daily reports into a period summary and forecast.
func buildPeriodReport(sym string, period string, days int) PeriodReport {
	reps := loadDailyReports(sym, days)
	pr := PeriodReport{Symbol: sym, Period: period, Trend: "flat", Forecast: "insufficient data"}
	if len(reps) < 2 {
		return pr
	}
	pr.Start = reps[0].Date
	pr.End = reps[len(reps)-1].Date

	var sumScore float64
	bestScore, worstScore := reps[0].Score, reps[0].Score
	pr.BestDay, pr.WorstDay = reps[0].Date, reps[0].Date
	var rets []float64
	for i, r := range reps {
		sumScore += r.Score
		if r.Score > bestScore {
			bestScore = r.Score
			pr.BestDay = r.Date
		}
		if r.Score < worstScore {
			worstScore = r.Score
			pr.WorstDay = r.Date
		}
		switch r.Direction {
		case "up":
			pr.UpDays++
		case "down":
			pr.DownDays++
		default:
			pr.FlatDays++
		}
		if i > 0 && reps[i-1].Close > 0 {
			rets = append(rets, (r.Close-reps[i-1].Close)/reps[i-1].Close)
		}
	}
	pr.AvgScore = sumScore / float64(len(reps))

	// volatility
	if len(rets) > 0 {
		var mean float64
		for _, r := range rets {
			mean += r
		}
		mean /= float64(len(rets))
		var variance float64
		for _, r := range rets {
			d := r - mean
			variance += d * d
		}
		pr.Volatility = math.Sqrt(variance/float64(len(rets))) * 100
	}

	// trend: compare first half avg vs second half avg
	half := len(reps) / 2
	if half > 0 {
		var first, second float64
		for i := 0; i < half; i++ {
			first += reps[i].Close
		}
		for i := half; i < len(reps); i++ {
			second += reps[i].Close
		}
		first /= float64(half)
		second /= float64(len(reps) - half)
		if second > first*1.02 {
			pr.Trend = "up"
		} else if second < first*0.98 {
			pr.Trend = "down"
		}
	}

	// forecast based on trend + hurst + recent momentum
	last := reps[len(reps)-1]
	switch {
	case pr.Trend == "up" && last.Hurst > 0.55:
		pr.Forecast = "continuation up"
		pr.Confidence = minF(last.Score+10, 100)
	case pr.Trend == "down" && last.Hurst > 0.55:
		pr.Forecast = "continuation down"
		pr.Confidence = minF(last.Score+10, 100)
	case pr.Trend == "up" && last.Hurst < 0.45:
		pr.Forecast = "possible pullback"
		pr.Confidence = minF(last.Score, 80)
	case pr.Trend == "down" && last.Hurst < 0.45:
		pr.Forecast = "possible bounce"
		pr.Confidence = minF(last.Score, 80)
	default:
		pr.Forecast = "range-bound"
		pr.Confidence = last.Score * 0.6
	}
	return pr
}

// generateAllPeriodReports builds week/month/2m/3m/4m/5m reports for every symbol
// that has daily data, and writes them to disk.
func generateAllPeriodReports() {
	if reportsDir == "" {
		return
	}
	entries, err := os.ReadDir(reportsDir)
	if err != nil {
		return
	}
	periods := []struct {
		name string
		days int
	}{
		{"week", 7}, {"month", 30}, {"2month", 60}, {"3month", 90}, {"4month", 120}, {"5month", 150},
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		sym := e.Name()
		for _, p := range periods {
			pr := buildPeriodReport(sym, p.name, p.days)
			if pr.Forecast == "insufficient data" {
				continue
			}
			savePeriodReport(sym, pr)
		}
	}
}

func savePeriodReport(sym string, pr PeriodReport) {
	reportsMu.Lock()
	defer reportsMu.Unlock()
	dir := filepath.Join(reportsDir, sym, "periods")
	_ = os.MkdirAll(dir, 0755)
	data, err := json.MarshalIndent(pr, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(dir, pr.Period+".json"), data, 0644)
}

// cairoTZ is Egypt local time (UTC+2, no DST since 2016).
var cairoTZ = time.FixedZone("Cairo", 2*60*60)

// isReportTime returns true at Cairo local times 4:00, 5:15, 8:30, 12:30, 16:30, 20:30, 00:30.
func isReportTime(t time.Time) bool {
	h, m := t.Hour(), t.Minute()
	switch h {
	case 4:
		return m == 0
	case 5:
		return m == 15
	case 0, 8, 12, 16, 20:
		return m >= 30 && m < 31
	}
	return false
}

// runReportsLoop saves daily reports at end of each local day and rebuilds
// period reports at Cairo local times 4:00, 5:15, 8:30, 12:30, 16:30, 20:30, 00:30.
func runReportsLoop() {
	lastDay := ""
	lastReportKey := ""
	for {
		now := time.Now().In(cairoTZ)
		day := now.Format("2006-01-02")
		key := now.Format("2006-01-02 15:04")

		// daily snapshot once per local day
		if day != lastDay {
			tsCacheMu.RLock()
			symbols := make([]string, 0, len(tsCache))
			for sym := range tsCache {
				symbols = append(symbols, sym)
			}
			cacheCopy := make(map[string]tsSnapshot, len(tsCache))
			for k, v := range tsCache {
				cacheCopy[k] = v
			}
			tsCacheMu.RUnlock()

			mu.RLock()
			for _, sym := range symbols {
				snap := cacheCopy[sym]
				var high, low, close, vol float64
				if b, ok := buckets[sym]; ok && len(b) > 0 {
					last := b[len(b)-1]
					high, low, close, vol = last[2], last[1], (last[1]+last[2])/2, last[3]
				}
				saveDailyReport(sym, snap, high, low, close, vol)
			}
			mu.RUnlock()
			lastDay = day
		}

		// period reports at 4:00, 5:15, 8:30, 12:30, 16:30, 20:30, 00:30 local Cairo time, once per slot
		if isReportTime(now) && key != lastReportKey {
			generateAllPeriodReports()
			lastReportKey = key
		} else if !isReportTime(now) {
			lastReportKey = ""
		}

		time.Sleep(time.Minute)
	}
}

func minF(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
