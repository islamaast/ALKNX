package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Backtest horizons in hours from each report slot.
var horizons = []struct {
	name string
	hours int
}{
	{"6h", 6}, {"1d", 24}, {"1w", 168}, {"1m", 720}, {"3m", 2160},
}

// Report slots in Cairo local time (hour, minute).
var slots = []struct{ h, m int }{
	{4, 0}, {5, 15}, {8, 30}, {12, 30}, {16, 30}, {20, 30}, {0, 30},
}

type btPrediction struct {
	Symbol     string  `json:"symbol"`
	Slot       string  `json:"slot"`
	MadeAt     string  `json:"made_at"`
	Horizon    string  `json:"horizon"`
	Forecast   string  `json:"forecast"`
	Confidence float64 `json:"confidence"`
	PriceAt    float64 `json:"price_at"`
}

type btResult struct {
	Prediction btPrediction
	ActualPrice float64 `json:"actual_price"`
	ActualRet   float64 `json:"actual_return_pct"`
	Hit         bool    `json:"hit"`
}

type slotStats struct {
	Slot    string
	Horizon string
	Total   int
	Hits    int
	HitRate float64
	AvgConf float64
	MAE     float64
}

type calibBucket struct {
	PredLo, PredHi float64
	Count          int
	Hits           int
	ActualRate     float64
}

func loadAllDailyReports(dir string) map[string][]DailyReport {
	out := map[string][]DailyReport{}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		sym := e.Name()
		symDir := filepath.Join(dir, sym)
		files, err := os.ReadDir(symDir)
		if err != nil {
			continue
		}
		var reps []DailyReport
		for _, f := range files {
			if f.IsDir() || len(f.Name()) < 10 {
				continue
			}
			data, err := os.ReadFile(filepath.Join(symDir, f.Name()))
			if err != nil {
				continue
			}
			var r DailyReport
			if json.NewDecoder(bytesReader(data)).Decode(&r) == nil {
				reps = append(reps, r)
			}
		}
		sort.Slice(reps, func(i, j int) bool { return reps[i].Date < reps[j].Date })
		if len(reps) >= 2 {
			out[sym] = reps
		}
	}
	return out
}

func bytesReader(b []byte) *bytesReaderType { return &bytesReaderType{b: b} }

type bytesReaderType struct{ b []byte; i int }

func (r *bytesReaderType) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, fmt.Err("%w", os.ErrClosed)
	}
	n := copy(p, r.b[r.i:])
	r.i += n
	return n, nil
}

// nearestClose returns the close of the daily report on or just after target date.
func nearestClose(reps []DailyReport, target time.Time) (float64, bool) {
	t := target.Format("2006-01-02")
	for _, r := range reps {
		if r.Date >= t && r.Close > 0 {
			return r.Close, true
		}
	}
	return 0, false
}

func runBacktest(reportsDir string) {
	all := loadAllDailyReports(reportsDir)
	if len(all) == 0 {
		fmt.Print("No daily reports found for backtest\n")
		return
	}

	var results []btResult
	for sym, reps := range all {
		for i := 0; i < len(reps)-1; i++ {
			r := reps[i]
			day, err := time.ParseInLocation("2006-01-02", r.Date, cairoTZ)
			if err != nil {
				continue
			}
			// rebuild a pseudo period report at each slot using data available up to this day
			for _, sl := range slots {
				slotTime := time.Date(day.Year(), day.Month(), day.Day(), sl.h, sl.m, 0, 0, cairoTZ)
				// use only reports up to this day (inclusive) — the engine's real cutoff
				sub := reps[:i+1]
				if len(sub) < 2 {
					continue
				}
				pr := pseudoPeriodReport(sym, sub)
				if pr.Forecast == "insufficient data" || pr.Forecast == "range-bound" && pr.Confidence == 0 {
					continue
				}
				priceAt := r.Close
				for _, hz := range horizons {
					target := slotTime.Add(time.Duration(hz.hours) * time.Hour)
					act, ok := nearestClose(reps, target)
					if !ok || priceAt <= 0 {
						continue
					}
					ret := (act - priceAt) / priceAt * 100
					hit := false
					switch pr.Forecast {
					case "continuation up", "possible bounce":
						hit = ret > 0.5
					case "continuation down", "possible pullback":
						hit = ret < -0.5
					}
					results = append(results, btResult{
						Prediction: btPrediction{
							Symbol: sym, Slot: fmt.Sprint(sl.h, ":", pad(sl.m)),
							MadeAt: slotTime.Format("2006-01-02 15:04"), Horizon: hz.name,
							Forecast: pr.Forecast, Confidence: pr.Confidence, PriceAt: priceAt,
						}, ActualPrice: act, ActualRet: ret, Hit: hit,
					})
				}
			}
		}
	}

	printBacktestReport(results)
	saveBacktestArtifacts(results)
}

func pad(m int) string {
	if m < 10 {
		return fmt.Sprint("0", m)
	}
	return fmt.Sprint(m)
}

// pseudoPeriodReport mimics buildPeriodReport but on a caller-supplied slice
// (so the backtest never peeks into the future).
func pseudoPeriodReport(sym string, reps []DailyReport) PeriodReport {
	pr := PeriodReport{Symbol: sym, Trend: "flat", Forecast: "insufficient data"}
	if len(reps) < 2 {
		return pr
	}
	var sumScore float64
	var rets []float64
	for i, r := range reps {
		sumScore += r.Score
		if i > 0 && reps[i-1].Close > 0 {
			rets = append(rets, (r.Close-reps[i-1].Close)/reps[i-1].Close)
		}
	}
	pr.AvgScore = sumScore / float64(len(reps))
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

func printBacktestReport(results []btResult) {
	if len(results) == 0 {
		fmt.Print("Backtest: no comparable predictions\n")
		return
	}
	fmt.Print("\n=== BACKTEST RESULTS ===\n")
	fmt.Print(fmt.Sprint("Total predictions evaluated: ", len(results), "\n"))

	// per slot x horizon
	type key struct{ slot, hz string }
	acc := map[key]*slotStats
	for _, r := range results {
		k := key{r.Prediction.Slot, r.Prediction.Horizon}
		if acc[k] == nil {
			acc[k] = &slotStats{Slot: r.Prediction.Slot, Horizon: r.Prediction.Horizon}
		}
		s := acc[k]
		s.Total++
		if r.Hit {
			s.Hits++
		}
		s.AvgConf += r.Prediction.Confidence
		s.MAE += math.Abs(r.ActualRet)
	}
	var rows []slotStats
	for _, s := range acc {
		s.HitRate = float64(s.Hits) / float64(s.Total) * 100
		s.AvgConf /= float64(s.Total)
		s.MAE /= float64(s.Total)
		rows = append(rows, *s)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Slot != rows[j].Slot {
			return rows[i].Slot < rows[j].Slot
		}
		return rows[i].Horizon < rows[j].Horizon
	})
	fmt.Print(fmt.Sprint(fmt.Sprint("Slot"), " | Horizon | N | HitRate | AvgConf | MAE\n"))
	for _, s := range rows {
		fmt.Print(fmt.Sprint(s.Slot, " | ", s.Horizon, " | ", s.Total, " | ",
			round1(s.HitRate), "% | ", round1(s.AvgConf), " | ", round1(s.MAE), "\n"))
	}

	// calibration table: bucket by predicted confidence
	fmt.Print("\n=== CALIBRATION (predicted confidence vs actual hit rate) ===\n")
	buckets := []calibBucket{{0, 20, 0, 0, 0}, {20, 40, 0, 0, 0}, {40, 60, 0, 0, 0}, {60, 80, 0, 0, 0}, {80, 100, 0, 0, 0}}
	for _, r := range results {
		c := r.Prediction.Confidence
		for i := range buckets {
			if c >= buckets[i].PredLo && c < buckets[i].PredHi {
				buckets[i].Count++
				if r.Hit {
					buckets[i].Hits++
				}
				break
			}
		}
	}
	for _, b := range buckets {
		if b.Count == 0 {
			fmt.Print(fmt.Sprint(b.PredLo, "-", b.PredHi, ": no samples\n"))
			continue
		}
		b.ActualRate = float64(b.Hits) / float64(b.Count) * 100
		fmt.Print(fmt.Sprint(b.PredLo, "-", b.PredHi, " predicted | actual hit ",
			round1(b.ActualRate), "% | n=", b.Count, "\n"))
	}
}

func saveBacktestArtifacts(results []btResult) {
	if reportsDir == "" {
		return
	}
	outDir := filepath.Join(reportsDir, "backtest")
	_ = os.MkdirAll(outDir, 0755)
	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(outDir, "results.json"), data, 0644)
	fmt.Print(fmt.Sprint("Backtest artifacts saved to ", outDir, "\n"))
}

// runBacktestCLI is the entry point when started with --backtest flag.
func runBacktestCLI() {
	if len(os.Args) < 2 {
		fmt.Print("Usage: alknx --backtest <reports_dir>\n")
		os.Exit(1)
	}
	runBacktest(os.Args[1])
}