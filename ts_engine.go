package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// ─────────────────────────────────────────────
// TS Engine — المايسترو
// يشتغل قبل الفلاتر على كل السيمبلز،
// بيتغذى من طبقة البوكيتس على الديسك (٩٠ يوم)،
// وبيطلع: سكور، توقع بأربع آفاق، رانك يومي وأسبوعي،
// وتقرير على عملة بعينها — عربي وإنجليزي.
// ─────────────────────────────────────────────

// EngineConfig — الإعدادات القابلة للتعديل
type EngineConfig struct {
	MinCandles     int     // أقل عدد شمعات للحساب (١٠)
	WindowCandles  int     // النافذة القصوى (١٠٠)
	DiskKeepDays   int     // أيام الهيستوري على الديسك (٩٠)
	RankDaily      int     // عدد عملات الرانك اليومي (قابل للتعديل)
	RankWeekly     int     // عدد عملات الرانك الأسبوعي
	ScoreThreshold float64 // حد أدنى للسكور عشان تدخل الرانك
	OutDir         string  // مجلد الإخراج
}

func defaultEngineConfig() EngineConfig {
	return EngineConfig{
		MinCandles: 10, WindowCandles: 100, DiskKeepDays: 90,
		RankDaily: 5, RankWeekly: 5, ScoreThreshold: 40,
		OutDir: "ts_output",
	}
}

var engineCfg = defaultEngineConfig()

// ─── أنواع المخرجات ───────────────────────────

// HorizonForecast توقع لأفق زمني واحد
type HorizonForecast struct {
	Horizon      string  `json:"horizon"`       // tomorrow / week / month / 3month
	Direction    string  `json:"direction"`     // up / down / flat
	ExpectedPct  float64 `json:"expected_pct"`  // النسبة المتوقعة من السعر الحالي
	MaxRisePct   float64 `json:"max_rise_pct"`  // أقصى ارتفاع متوقع
	MaxDropPct   float64 `json:"max_drop_pct"`  // أقصى نزول من القمة
	Confidence   float64 `json:"confidence"`    // من صفر لمية
	Support      float64 `json:"support"`       // أقرب دعم
	Resistance   float64 `json:"resistance"`    // أقرب مقاومة
	SimilarDates []string `json:"similar_dates"` // أقرب حالتين تاريخيتين
}

// SymbolEngineReport التقرير الكامل لعملة واحدة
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

// RankRow صف واحد في جدول الرانك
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

// RankTable الجدول الكامل
type RankTable struct {
	Kind      string    `json:"kind"` // daily / weekly
	Date      string    `json:"date"`
	Rows      []RankRow `json:"rows"`
	TextAR    string    `json:"text_ar"`
	TextEN    string    `json:"text_en"`
}

// ─── معادلات التنبؤ ─────────────────────────

// rollingZScore — انحراف آخر سعر عن متوسط النافذة
func rollingZScore(prices []float64) float64 {
	return zscore(prices)
}

// robustZScore — انحراف بالميديان والانحراف المطلق، مقاوم للشواذ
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

// parkinsonVol — تقدير التذبذب من الهااي/الل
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

// garmanKlassVol — نفس الفكرة بيزوّد الأوبن والكوز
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
		// نقدر الأوبن كنقطة وسط اللو والهاي للباكت
		open := (b[1] + b[2]) / 2
		close := open
		u := math.Log(b[2] / open)
		d := math.Log(b[1] / open)
		c := math.Log(close / open)
		sum += 0.5*u*u - (2*math.Log(2)-1)*c*c
	}
	return math.Sqrt(math.Abs(sum) / float64(n))
}

// realizedVol — مجموع مربعات العوائد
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

// trendiness — قوة الاتجاه مقابل الضوضاء (ADX مبسّط)
func trendiness(buckets [][4]float64, n int) float64 {
	return adx(buckets, n)
}

// jumpRatio — نسبة الحركة القفزية من التذبذب الكلي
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

// orderImbalance — ضغط الشراء والبيع من الهااي/الل والفوليوم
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
		// لو الإغلاق فوق نص المدى → شراء، تحت → بيع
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

// rvolSpot — الفوليوم الحالي على متوسط آخر ٢٠ يوم
func rvolSpot(buckets [][4]float64, days int) float64 {
	if len(buckets) < 2 {
		return 0
	}
	// كل يوم ≈ 5760 باكت (١٥ ثانية)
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
	// آخر باكت
	last := buckets[len(buckets)-1][3]
	if avgPerBucket == 0 {
		return 0
	}
	return last / avgPerBucket
}

// spotCVD — مجموع التاكر (تقريبي من حركة السعر والفوليوم)
func spotCVD(buckets [][4]float64, n int) float64 {
	return orderImbalance(buckets, n) // proxy: نفس منطق الـ OI من الفوليوم
}

// pumpScore — احتمال البامب من SD-FMM المبسّط: RVOL + Z-score + CVD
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

// supportResistance — أقرب دعم ومقاومة من الهيستوري
func supportResistance(buckets [][4]float64, last float64) (support, resistance float64) {
	if len(buckets) == 0 {
		return 0, 0
	}
	// أدنى لو في آخر ٣٠٪ من البيانات = دعم، أعلى هاي = مقاومة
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

// similarStates — أقرب حالتين تاريخيتين من التقارير اليومية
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
		// تقريب: نقارن بالسكور والاتجاه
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

// ─── بناء التقرير لعملة واحدة ─────────────────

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

	// الشمع من البوكيتس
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

	// المعادلات الأساسية
	rz := rollingZScore(recent)
	rbz := robustZScore(recent)
	atrV := atr(b, 14)
	pv := parkinsonVol(b, 20)
	gkv := garmanKlassVol(b, 20)
	rv := realizedVol(recent)
	tr := trendiness(b, 14)
	jr := jumpRatio(recent)
	oi := orderImbalance(b, 20)
	hr := hurstExponent(recent)
	rvol := rvolSpot(b, 20)
	cvd := spotCVD(b, 20)
	ps := pumpScore(rvol, rz, cvd)
	sup, res := supportResistance(b, last)

	_ = rbz
	_ = pv
	_ = gkv

	// السكور المركّب: ثقة من الانحراف + الترند + الزخم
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

	// الآفاق الأربعة
	rep.Horizons["tomorrow"] = horizonForecast(rep.Direction, atrV, last, rep.Std, rz, hr, 1)
	rep.Horizons["week"] = horizonForecast(rep.Direction, atrV, last, rep.Std, rz, hr, 7)
	rep.Horizons["month"] = horizonForecast(rep.Direction, atrV, last, rep.Std, rz, hr, 30)
	rep.Horizons["3month"] = horizonForecast(rep.Direction, atrV, last, rep.Std, rz, hr, 90)

	for k, h := range rep.Horizons {
		h.Support = sup
		h.Resistance = res
		h.SimilarDates = similarStates(sym, rz, atrV)
		rep.Horizons[k] = h
	}

	// النصوص عربي وإنجليزي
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
	h := HorizonForecast{Horizon: fmt.Sprint(days, "d"), Direction: dir}
	if last <= 0 {
		return h
	}
	// المدى المتوقع = ATR × √عدد الأيام بالنسبة للسعر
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
	// الثقة: أعلى لو الhurst يدل على استمرارية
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

// ─── الرانك اليومي والأسبوعي ─────────────────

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

	// ترتيب باي بيريوريتي حسب |التوقع|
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

// ─── السؤال المباشر (بوكس العملة) ────────────

func querySymbol(sym string, question string) SymbolEngineReport {
	return buildSymbolReport(sym)
}

// ─── الحفظ والإخراج ─────────────────────────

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

	// CSV
	f, err := os.Create(filepath.Join(engineCfg.OutDir, t.Kind+"_rank.csv"))
	if err != nil {
		return
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	_ = w.Write([]string{"rank", "symbol", "direction", "expected_pct", "score", "range_low", "range_high", "support", "resistance", "rvol", "cvd", "pump_prob", "similar", "horizon"})
	for _, r := range t.Rows {
		_ = w.Write([]string{
			fmt.Sprint(r.Rank), r.Symbol, r.Direction,
			fmt.Sprint(r.ExpectedPct), fmt.Sprint(r.Score),
			fmt.Sprint(r.RangeLow), fmt.Sprint(r.RangeHigh),
			fmt.Sprint(r.Support), fmt.Sprint(r.Resistance),
			fmt.Sprint(r.RVOL), r.CVD, fmt.Sprint(r.PumpProb), r.Similar, r.Horizon,
		})
	}
}

// ─── اللوب الرئيسي — شغال طول الوقت ──────────

func runTSEngine() {
	_ = os.MkdirAll(engineCfg.OutDir, 0755)
	lastDaily := ""
	for {
		now := time.Now().UTC()
		day := now.Format("2006-01-02")

		// الرانك اليومي كل يوم الساعة ٠٠:٠٥ بالتوقيت العالمي
		if day != lastDaily && now.Hour() == 0 && now.Minute() < 5 {
			daily := buildRank("daily", engineCfg.RankDaily, "tomorrow")
			saveRankTable(daily)
			lastDaily = day
		}

		// الرانك الأسبوعي كل أحد
		if now.Weekday() == time.Sunday && now.Hour() == 1 && now.Minute() < 5 {
			weekly := buildRank("weekly", engineCfg.RankWeekly, "week")
			saveRankTable(weekly)
		}

		// تحديث تقارير كل السيمبلز كل ساعة
		if now.Minute() < 2 {
			mu.RLock()
			syms := make([]string, 0, len(buckets))
			for sym := range buckets {
				syms = append(syms, sym)
			}
			mu.RUnlock()
			for _, sym := range syms {
				saveEngineReport(buildSymbolReport(sym))
			}
		}

		time.Sleep(time.Minute)
	}
}
