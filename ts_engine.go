package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// TS Engine — the maestro
// Runs before filters on all symbols,
// fed from the buckets layer on disk (90 days),
// outputs: score, forecast across four horizons, daily and weekly rank,
// and a report on a specific coin — Arabic and English.

// EngineConfig — adjustable settings
type EngineConfig struct {
	MinCandles     int     // minimum candles for calculation (10)
	WindowCandles  int     // max window (100)
	DiskKeepDays   int     // days of history on disk (90)
	RankDaily      int     // number of daily rank coins (adjustable)
	RankWeekly     int     // number of weekly rank coins
	ScoreThreshold float64 // minimum score to enter rank
	OutDir         string  // output folder
	ProphetScript  string  // path to prophet_model.py
	ProphetTimeout int     // seconds before falling back to Go model
}

func defaultEngineConfig() EngineConfig {
	return EngineConfig{
		MinCandles: 10, WindowCandles: 100, DiskKeepDays: 90,
		RankDaily: 5, RankWeekly: 5, ScoreThreshold: 40,
		OutDir: "ts_output", ProphetScript: "prophet_model.py", ProphetTimeout: 30,
	}
}

var engineCfg = defaultEngineConfig()

// Output types

// HorizonForecast — forecast for one time horizon
type HorizonForecast struct {
	Horizon      string  `json:"horizon"`       // tomorrow / week / month / 3month
	Direction    string  `json:"direction"`     // up / down / flat
	ExpectedPct  float64 `json:"expected_pct"`  // expected % from current price
	MaxRisePct   float64 `json:"max_rise_pct"`  // max expected rise
	MaxDropPct   float64 `json:"max_drop_pct"`  // max drop from peak
	Confidence   float64 `json:"confidence"`    // 0 to 100
	Support      float64 `json:"support"`       // nearest support
	Resistance   float64 `json:"resistance"`    // nearest resistance
	SimilarDates []string `json:"similar_dates"` // two closest historical states
	Model        string  `json:"model"`         // prophet / holt-winters-go / equations
}

// SymbolEngineReport — full report for one coin
type SymbolEngineReport struct {
	Symbol       string                     `json:"symbol"`
	Score        float64                    `json:"score"`
	Direction    string                     `json:"direction"`
	Std          float64                    `json:"std"`
	ATR          float64                    `json:"atr"`
	RVOL         float64                    `json:"rvol"`
	SpotCVD      float64                    `json:"spot_cvd"`
	PumpProb     float64                    `json:"pump_prob"`
	Horizons     map[string]HorizonForecast `json:"horizons"`
	GeneratedAt  string                     `json:"generated_at"`
	TextAR       string                     `json:"text_ar"`
	TextEN       string                     `json:"text_en"`
}

// RankRow — one row in the rank table
type RankRow struct {
	Rank       int     `json:"rank"`
	Symbol     string  `json:"symbol"`
	Direction  string  `json:"direction"`
	ExpectedPct float64 `json:"expected_pct"`
	Score      float64 `json:"score"`
	RangeLow   float64 `json:"range_low"`
	RangeHigh  float64 `json:"range_high"`
	Support    float64 `json:"support"`
	Resistance float64 `json:"resistance"`
	RVOL       float64 `json:"rvol"`
	CVD        string  `json:"cvd"`
	PumpProb   float64 `json:"pump_prob"`
	Similar    string  `json:"similar"`
	Horizon    string  `json:"horizon"`
}

// RankTable — full table
type RankTable struct {
	Kind      string    `json:"kind"` // daily / weekly
	Date      string    `json:"date"`
	Rows      []RankRow `json:"rows"`
	TextAR    string    `json:"text_ar"`
	TextEN    string    `json:"text_en"`
}

// prophetInput — payload sent to prophet_model.py via stdin
type prophetInput struct {
	Symbol       string    `json:"symbol"`
	Timestamps   []int64   `json:"timestamps"`
	Closes       []float64 `json:"closes"`
	HorizonBars  int       `json:"horizon_bars"`
}

// prophetOutput — payload returned by prophet_model.py via stdout
type prophetOutput struct {
	Symbol          string  `json:"symbol"`
	Direction       string  `json:"direction"`
	PredictedClose  float64 `json:"predicted_close"`
	ExpectedRisePct float64 `json:"expected_rise_pct"`
	Confidence      float64 `json:"confidence"`
	Lower           float64 `json:"lower"`
	Upper           float64 `json:"upper"`
	Model           string  `json:"model"`
	Error           string  `json:"error"`
}

// callProphet runs prophet_model.py as a subprocess with a timeout.
// Returns nil on any failure so the caller can fall back.
func callProphet(sym string, buckets [][4]float64, horizonBars int) *prophetOutput {
	if len(buckets) < 30 {
		return nil
	}

	in := prophetInput{Symbol: sym, HorizonBars: horizonBars}
	for _, b := range buckets {
		in.Timestamps = append(in.Timestamps, int64(b[0]))
		in.Closes = append(in.Closes, (b[1]+b[2])/2)
	}

	payload, err := json.Marshal(in)
	if err != nil {
		return nil
	}

	cmd := exec.Command("python3", engineCfg.ProphetScript)
	cmd.Stdin = bytes.NewReader(payload)

  	out, err := cmd.Output()
	if err != nil {
		return nil
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Run() }()

	select {
	case <-time.After(time.Duration(engineCfg.ProphetTimeout) * time.Second):
		_ = cmd.Process.Kill()
		return nil
	case err := <-done:
		if err != nil {
			return nil
		}
	}

	var buf bytes.Buffer
cmd.Stdin = bytes.NewReader(payload)
cmd.stdout = &buf

done := make(chan error, 1)
go func() { done <- cmd.Run() }()

select {
case <-time.After(time.Duration(engineCfg.ProphetTimeout) * time.Second):
	_ = cmd.Process.Kill()
	return nil
case err := <-done:
	if err != nil {
		return nil
	}
}

var result prophetOutput
if err := json.NewDecoder(&buf).Decode(&result); err != nil {
	return nil
}
if result.Error != "" || result.Direction == "no data" {
	return nil
}
return &result
}

func mlForecast(sym string, b [][4]float64, horizonBars int) HorizonForecast {
	h := HorizonForecast{Horizon: fmt.Sprint(horizonBars, "x30m"), Model: "equations"}

	if out := callProphet(sym, b, horizonBars); out != nil {
		h.Direction = out.Direction
		h.ExpectedPct = out.ExpectedRisePct
		h.Confidence = out.Confidence
		h.Model = "prophet"
		last := (b[len(b)-1][1] + b[len(b)-1][2]) / 2
		if last > 0 {
			h.MaxRisePct = math.Max(0, (out.Upper-last)/last*100)
			h.MaxDropPct = math.Max(0, (last-out.Lower)/last*100)
		}
		return h
	}

	// Go fallback: Holt-Winters
	closes := make([]float64, len(b))
	for i, x := range b {
		closes[i] = (x[1] + x[2]) / 2
	}
	period := 48 // one day of 30-min candles
	if len(closes) < period*2 {
		period = len(closes) / 2
	}
	if period < 2 {
		return h
	}
	g := holtWintersForecast(sym, closes, period, horizonBars)
	h.Direction = g.Direction
	h.ExpectedPct = g.RisePct
	h.Confidence = g.Confidence
	h.MaxRisePct = math.Max(0, (g.Upper-(b[len(b)-1][1]+b[len(b)-1][2])/2)/((b[len(b)-1][1]+b[len(b)-1][2])/2)*100)
	h.MaxDropPct = math.Max(0, (((b[len(b)-1][1]+b[len(b)-1][2])/2)-g.Lower)/((b[len(b)-1][1]+b[len(b)-1][2])/2)*100)
	h.Model = "holt-winters-go"
	return h
}

// Prediction equations

// rollingZScore — deviation of last price from window mean
func rollingZScore(prices []float64) float64 {
	return zscore(prices)
}

// robustZScore — deviation using median and MAD, outlier-resistant
func robustZScore(prices []float64) float64 {
	if len(prices) < 2 {
		return 0
	}
	sorted := append([]float64{}, prices...)
	sort.Float64s(sorted)
	median := sorted[len(sorted)/2]
	var absDev []float64
	for _, p := range prices {
		absDev = append(absDev, math.Abs(p-median))
	}
	sort.Float64s(absDev)
	mad := absDev[len(absDev)/2]
	if mad == 0 {
		return 0
	}
	return 0.6745 * (prices[len(prices)-1] - median) / mad
}

// parkinsonVol — volatility estimate from high/low
func parkinsonVol(buckets [][4]float64, n int) float64 {
	if len(buckets) < 2 {
		return 0
	}
	if n <= 0 || n > len(buckets) {
		n = len(buckets)
	}
	start := len(buckets) - n
	var sum float64
	for i := start; i < len(buckets); i++ {
		if buckets[i][1] > 0 {
			r := math.Log(buckets[i][2] / buckets[i][1])
			sum += r * r
		}
	}
	return math.Sqrt(sum / (4 * math.Log(2) * float64(n)))
}

// garmanKlassVol — same idea plus open and close
func garmanKlassVol(buckets [][4]float64, n int) float64 {
	if len(buckets) < 2 {
		return 0
	}
	if n <= 0 || n > len(buckets) {
		n = len(buckets)
	}
	start := len(buckets) - n
	var sum float64
	for i := start; i < len(buckets); i++ {
		b := buckets[i]
		if b[1] <= 0 || b[2] <= 0 {
			continue
		}
		open := (b[1] + b[2]) / 2
		close := open
		u := math.Log(b[2] / open)
		d := math.Log(b[1] / open)
		c := math.Log(close / open)
		sum += 0.5*u*u - (2*math.Log(2)-1)*c*c + d*d
	}
	return math.Sqrt(math.Abs(sum) / float64(n))
}

// realizedVol — sum of squared returns
func realizedVol(prices []float64) float64 {
	if len(prices) < 2 {
		return 0
	}
	var sum float64
	for i := 1; i < len(prices); i++ {
		if prices[i-1] > 0 {
			r := math.Log(prices[i] / prices[i-1])
			sum += r * r
		}
	}
	return math.Sqrt(sum)
}

// trendiness — trend strength vs noise (simplified ADX)
func trendiness(buckets [][4]float64, n int) float64 {
	return adx(buckets, n)
}

// jumpRatio — jump movement ratio of total volatility
func jumpRatio(prices []float64) float64 {
	if len(prices) < 10 {
		return 0
	}
	bpv := bipowerVar(prices)
	rv := realizedVol(prices)
	if rv == 0 {
		return 0
	}
	return math.Max(0, 1-bpv/rv)
}

func bipowerVar(prices []float64) float64 {
	if len(prices) < 3 {
		return 0
	}
	var sum float64
	count := 0
	for i := 2; i < len(prices); i++ {
		if prices[i-2] > 0 && prices[i-1] > 0 {
			r1 := math.Abs(math.Log(prices[i-1] / prices[i-2]))
			r2 := math.Abs(math.Log(prices[i] / prices[i-1]))
			sum += r1 * r2
			count++
		}
	}
	if count == 0 {
		return 0
	}
	return (math.Pi / 2) * (sum / float64(count))
}

// orderImbalance — buy/sell pressure from high/low and volume
func orderImbalance(buckets [][4]float64, n int) float64 {
	if len(buckets) < 2 {
		return 0
	}
	if n <= 0 || n > len(buckets) {
		n = len(buckets)
	}
	start := len(buckets) - n
	var buy, sell float64
	for i := start; i < len(buckets); i++ {
		if i == 0 {
			continue
		}
		mid := (buckets[i][1] + buckets[i][2]) / 2
		prevMid := (buckets[i-1][1] + buckets[i-1][2]) / 2
		if mid > prevMid {
			buy += buckets[i][3]
		} else {
			sell += buckets[i][3]
		}
	}
	total := buy + sell
	if total == 0 {
		return 0
	}
	return (buy - sell) / total
}

// rvolSpot — current volume over 20-day average
func rvolSpot(buckets [][4]float64, days int) float64 {
	if len(buckets) < 2 {
		return 0
	}
	bucketsPerDay := 5760
	window := days * bucketsPerDay
	if window > len(buckets) {
		window = len(buckets)
	}
	start := len(buckets) - window
	var total float64
	for i := start; i < len(buckets); i++ {
		total += buckets[i][3]
	}
	avgPerBucket := total / float64(window)
	last := buckets[len(buckets)-1][3]
	if avgPerBucket == 0 {
		return 0
	}
	return last / avgPerBucket
}

// spotCVD — taker sum (approx from price movement and volume)
func spotCVD(buckets [][4]float64, n int) float64 {
	return orderImbalance(buckets, n)
}

// pumpScore — pump probability from simplified SD-FMM: RVOL + Z-score + CVD
func pumpScore(rvol, z, cvd float64) float64 {
	score := 0.0
	if rvol > 3 {
		score += 40
	} else if rvol > 2 {
		score += 20
	}
	if math.Abs(z) > 2 {
		score += 30
	} else if math.Abs(z) > 1.5 {
		score += 15
	}
	if cvd > 0.3 {
		score += 30
	}
	if score > 100 {
		score = 100
	}
	return score
}

// supportResistance — nearest support and resistance from history
func supportResistance(buckets [][4]float64, last float64) (support, resistance float64) {
	if len(buckets) == 0 {
		return 0, 0
	}
	n := len(buckets) * 3 / 10
	if n < 10 {
		n = 10
	}
	if n > len(buckets) {
		n = len(buckets)
	}
	recent := buckets[len(buckets)-n:]
	support = recent[0][1]
	resistance = recent[0][2]
	for _, b := range recent {
		if b[1] < support {
			support = b[1]
		}
		if b[2] > resistance {
			resistance = b[2]
		}
	}
	_ = last
	return support, resistance
}

// similarStates — two closest historical states from daily reports
func similarStates(sym string, curZ, curATR float64) []string {
	reps := loadDailyReports(sym, engineCfg.DiskKeepDays)
	if len(reps) < 5 {
		return nil
	}
	type cand struct {
		date string
		dist float64
	}
	var cands []cand
	for _, r := range reps {
		d := math.Abs(r.Score-curZ*10) + math.Abs(r.ATR-curATR)*100
		cands = append(cands, cand{r.Date, d})
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].dist < cands[j].dist })
	var out []string
	for i := 0; i < 2 && i < len(cands); i++ {
		out = append(out, cands[i].date)
	}
	return out
}

// Build report for one coin

func buildSymbolReport(sym string) SymbolEngineReport {
	mu.RLock()
	b := buckets[sym]
	mu.RUnlock()

	rep := SymbolEngineReport{
		Symbol: sym, Horizons: make(map[string]HorizonForecast), GeneratedAt: time.Now().UTC().Format(time.RFC3339),
	}
	if len(b) < engineCfg.MinCandles {
		return rep
	}

	closes := make([]float64, len(b))
	for i, x := range b {
		closes[i] = (x[1] + x[2]) / 2
	}
	n := engineCfg.WindowCandles
	if len(closes) < n {
		n = len(closes)
	}
	recent := closes[len(closes)-n:]
	last := recent[len(recent)-1]

	rz := rollingZScore(recent)
	rbz := robustZScore(recent)
	atrV := atr(b, 14)
	_ = parkinsonVol(b, 20)
	_ = garmanKlassVol(b, 20)
	tr := trendiness(b, 14)
	_ = jumpRatio(recent)
	oi := orderImbalance(b, 20)
	hr := hurstExponent(recent)
	rvol := rvolSpot(b, 20)
	cvd := spotCVD(b, 20)
	ps := pumpScore(rvol, rz, cvd)
	sup, res := supportResistance(b, last)

	_ = rbz

	score := math.Abs(rz) * 15
	if tr > 25 {
		score += 15
	}
	if math.Abs(oi) > 0.2 {
		score += 10
	}
	if hr > 0.55 {
		score += 10
	}
	if score > 100 {
		score = 100
	}
	rep.Score = score
	if rz > 0.3 {
		rep.Direction = "up"
	} else if rz < -0.3 {
		rep.Direction = "down"
	} else {
		rep.Direction = "flat"
	}
	rep.Std = stdDev(recent)
	rep.ATR = atrV
	rep.RVOL = rvol
	rep.SpotCVD = cvd
	rep.PumpProb = ps

	// ML-driven horizons: 48 bars = 1 day (tomorrow), 336 = 1 week
	rep.Horizons["tomorrow"] = mlForecast(sym, b, 48)
	rep.Horizons["week"] = mlForecast(sym, b, 336)
	// Longer horizons still use the equation model (Prophet window is limited)
	rep.Horizons["month"] = horizonForecast(rep.Direction, atrV, last, rep.Std, rz, hr, 30)
	rep.Horizons["3month"] = horizonForecast(rep.Direction, atrV, last, rep.Std, rz, hr, 90)

	for k, h := range rep.Horizons {
		h.Support = sup
		h.Resistance = res
		h.SimilarDates = similarStates(sym, rz, atrV)
		rep.Horizons[k] = h
	}

	rep.TextAR = fmt.Sprint("العملة ", sym, " — الاتجاه: ", rep.Direction,
		" — السكور: ", fmt.Sprint(math.Round(rep.Score)),
		" — التوقع لبكرة: ", fmt.Sprint(math.Round(rep.Horizons["tomorrow"].ExpectedPct*100)/100), "٪",
		" — أقصى ارتفاع: ", fmt.Sprint(math.Round(rep.Horizons["tomorrow"].MaxRisePct*100)/100), "٪",
		" — أقصى نزول: ", fmt.Sprint(math.Round(rep.Horizons["tomorrow"].MaxDropPct*100)/100), "٪")
	rep.TextEN = fmt.Sprint("Symbol ", sym, " — direction: ", rep.Direction,
		" — score: ", fmt.Sprint(math.Round(rep.Score)),
		" — tomorrow forecast: ", fmt.Sprint(math.Round(rep.Horizons["tomorrow"].ExpectedPct*100)/100), "pct",
		" — max rise: ", fmt.Sprint(math.Round(rep.Horizons["tomorrow"].MaxRisePct*100)/100), "pct",
		" — max drop: ", fmt.Sprint(math.Round(rep.Horizons["tomorrow"].MaxDropPct*100)/100), "pct")

	return rep
}

func horizonForecast(dir string, atrV, last, std, rz, hr float64, days int) HorizonForecast {
	h := HorizonForecast{Horizon: fmt.Sprint(days, "d"), Direction: dir, Model: "equations"}
	if last <= 0 {
		return h
	}
	base := atrV / last * 100 * math.Sqrt(float64(days))
	if dir == "up" {
		h.ExpectedPct = base * (0.5 + math.Abs(rz)*0.3)
		h.MaxRisePct = base * 1.5
		h.MaxDropPct = base * 0.4
	} else if dir == "down" {
		h.ExpectedPct = -base * (0.5 + math.Abs(rz)*0.3)
		h.MaxRisePct = base * 0.4
		h.MaxDropPct = base * 1.5
	} else {
		h.ExpectedPct = 0
		h.MaxRisePct = base
		h.MaxDropPct = base
	}
	h.Confidence = math.Min(100, math.Abs(rz)*20+hr*30)
	return h
}

func stdDev(prices []float64) float64 {
	if len(prices) < 2 {
		return 0
	}
	var sum float64
	for _, p := range prices {
		sum += p
	}
	mean := sum / float64(len(prices))
	var v float64
	for _, p := range prices {
		d := p - mean
		v += d * d
	}
	return math.Sqrt(v / float64(len(prices)))
}

// Daily and weekly rank

func buildRank(kind string, limit int, horizonKey string) RankTable {
	mu.RLock()
	syms := make([]string, 0, len(buckets))
	for sym := range buckets {
		syms = append(syms, sym)
	}
	mu.RUnlock()

	var rows []RankRow
	for _, sym := range syms {
		rep := buildSymbolReport(sym)
		if rep.Score < engineCfg.ScoreThreshold {
			continue
		}
		h, ok := rep.Horizons[horizonKey]
		if !ok {
			continue
		}
	cvdStr := "سالبة"
		if rep.SpotCVD > 0 {
			cvdStr = "موجبة"
		}
		sim := ""
		if len(h.SimilarDates) > 0 {
			sim = h.SimilarDates[0]
		}
		rows = append(rows, RankRow{
			Symbol: sym, Direction: rep.Direction, ExpectedPct: h.ExpectedPct,
			Score: rep.Score, RangeLow: -h.MaxDropPct, RangeHigh: h.MaxRisePct,
			Support: h.Support, Resistance: h.Resistance, RVOL: rep.RVOL,
			CVD: cvdStr, PumpProb: rep.PumpProb, Similar: sim, Horizon: kind,
		})
	}

	sort.Slice(rows, func(i, j int) bool {
		return math.Abs(rows[i].ExpectedPct) > math.Abs(rows[j].ExpectedPct)
	})
	if limit > 0 && limit < len(rows) {
		rows = rows[:limit]
	}
	for i := range rows {
		rows[i].Rank = i + 1
	}

	t := RankTable{Kind: kind, Date: time.Now().UTC().Format("2006-01-02"), Rows: rows}
	t.TextAR = rankTextAR(t)
	t.TextEN = rankTextEN(t)
	return t
}

func rankTextAR(t RankTable) string {
	s := fmt.Sprint("الرانك ", t.Kind, " — ", t.Date, "\n")
	for _, r := range t.Rows {
		s += fmt.Sprint(r.Rank, ". ", r.Symbol, " — ", r.Direction,
			" — توقع ", fmt.Sprint(math.Round(r.ExpectedPct*100)/100), "٪",
			" — سكور ", fmt.Sprint(math.Round(r.Score)), "\n")
	}
	return s
}

func rankTextEN(t RankTable) string {
	s := fmt.Sprint(t.Kind, " rank — ", t.Date, "\n")
	for _, r := range t.Rows {
		s += fmt.Sprint(r.Rank, ". ", r.Symbol, " — ", r.Direction,
			" — forecast ", fmt.Sprint(math.Round(r.ExpectedPct*100)/100), "pct",
			" — score ", fmt.Sprint(math.Round(r.Score)), "\n")
	}
	return s
}

// Direct question (coin box)

func querySymbol(sym string, question string) SymbolEngineReport {
	return buildSymbolReport(sym)
}

// Save and output

var engineMu sync.RWMutex

func saveEngineReport(rep SymbolEngineReport) {
	engineMu.Lock()
	defer engineMu.Unlock()
	dir := filepath.Join(engineCfg.OutDir, rep.Symbol)
	_ = os.MkdirAll(dir, 0755)
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(dir, "latest.json"), data, 0644)
}

func saveRankTable(t RankTable) {
	engineMu.Lock()
	defer engineMu.Unlock()
	_ = os.MkdirAll(engineCfg.OutDir, 0755)
	data, _ := json.MarshalIndent(t, "", "  ")
	_ = os.WriteFile(filepath.Join(engineCfg.OutDir, t.Kind+"_rank.json"), data, 0644)

	f, err := os.Create(filepath.Join(engineCfg.OutDir, t.Kind+"_rank.csv"))
	if err != nil {
		return
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"rank", "symbol", "direction", "expected_pct", "score", "range_low", "range_high", "support", "resistance", "rvol", "cvd", "pump_prob", "similar", "horizon"})
	for _, r := range t.Rows {
		_ = w.Write([]string{
			fmt.Sprint(r.Rank), r.Symbol, r.Direction,
			fmt.Sprint(r.ExpectedPct), fmt.Sprint(r.Score),
			fmt.Sprint(r.RangeLow), fmt.Sprint(r.RangeHigh),
			fmt.Sprint(r.Support), fmt.Sprint(r.Resistance),
			fmt.Sprint(r.RVOL), r.CVD, fmt.Sprint(r.PumpProb),
			r.Similar, r.Horizon,
		})
	}
	w.Flush()
}

// runEngineLoop — runs the maestro on a schedule
func runEngineLoop() {
	for {
		time.Sleep(time.Minute)
		mu.RLock()
		syms := make([]string, 0, len(buckets))
		for sym := range buckets {
			syms = append(syms, sym)
		}
		mu.RUnlock()

		for _, sym := range syms {
			rep := buildSymbolReport(sym)
			if rep.Score >= engineCfg.ScoreThreshold {
				saveEngineReport(rep)
			}
		}

		daily := buildRank("daily", engineCfg.RankDaily, "tomorrow")
		saveRankTable(daily)
		weekly := buildRank("weekly", engineCfg.RankWeekly, "week")
		saveRankTable(weekly)
	}
}
