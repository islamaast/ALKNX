package main

import (
	"math"
	"sort"
)

// bollingerBands returns upper, middle, lower bands for the last n closes.
func bollingerBands(prices []float64, n int, k float64) (upper, mid, lower float64) {
	if len(prices) < n {
		n = len(prices)
	}
	if n == 0 {
		return 0, 0, 0
	}
	recent := prices[len(prices)-n:]
	var sum float64
	for _, p := range recent {
		sum += p
	}
	mid = sum / float64(n)
	var variance float64
	for _, p := range recent {
		d := p - mid
		variance += d * d
	}
	std := math.Sqrt(variance / float64(n))
	return mid + k*std, mid, mid - k*std
}

// atr computes the average true range over n periods.
func atr(buckets [][4]float64, n int) float64 {
	if len(buckets) < 2 {
		return 0
	}
	if n <= 0 || n > len(buckets)-1 {
		n = len(buckets) - 1
	}
	var sum float64
	start := len(buckets) - n
	for i := start; i < len(buckets); i++ {
		tr := buckets[i][2] - buckets[i][1]
		if i > 0 {
			if d := math.Abs(buckets[i][2] - buckets[i-1][2]); d > tr {
				tr = d
			}
			if d := math.Abs(buckets[i][1] - buckets[i-1][2]); d > tr {
				tr = d
			}
		}
		sum += tr
	}
	return sum / float64(n)
}

// vwap computes volume-weighted average price over the given buckets.
func vwap(buckets [][4]float64) float64 {
	if len(buckets) == 0 {
		return 0
	}
	var sumPV, sumV float64
	for _, b := range buckets {
		tp := (b[1] + b[2]) / 2
		sumPV += tp * b[3]
		sumV += b[3]
	}
	if sumV == 0 {
		return 0
	}
	return sumPV / sumV
}

// hurstExponent estimates the Hurst exponent using R/S analysis on log returns.
func hurstExponent(prices []float64) float64 {
	if len(prices) < 20 {
		return 0.5
	}
	n := len(prices) - 1
	ret := make([]float64, n)
	for i := 1; i < len(prices); i++ {
		if prices[i-1] > 0 {
			ret[i-1] = math.Log(prices[i] / prices[i-1])
		}
	}
	mean := 0.0
	for _, r := range ret {
		mean += r
	}
	mean /= float64(n)
	cum := make([]float64, n)
	cum[0] = ret[0] - mean
	for i := 1; i < n; i++ {
		cum[i] = cum[i-1] + ret[i] - mean
	}
	minC, maxC := cum[0], cum[0]
	for _, c := range cum {
		if c < minC {
			minC = c
		}
		if c > maxC {
			minC = c
		}
	}
	R := maxC - minC
	var S float64
	for _, r := range ret {
		d := r - mean
		S += d * d
	}
	S = math.Sqrt(S / float64(n))
	if S == 0 || R == 0 {
		return 0.5
	}
	return math.Log(R/S) / math.Log(float64(n))
}

// zscore returns how many standard deviations the last price is from the mean.
func zscore(prices []float64) float64 {
	if len(prices) < 2 {
		return 0
	}
	var sum float64
	for _, p := range prices {
		sum += p
	}
	mean := sum / float64(len(prices))
	var variance float64
	for _, p := range prices {
		d := p - mean
		variance += d * d
	}
	std := math.Sqrt(variance / float64(len(prices)))
	if std == 0 {
		return 0
	}
	return (prices[len(prices)-1] - mean) / std
}

// stochastic returns %K and %D over n periods.
func stochastic(prices []float64, n int) (k, d float64) {
	if len(prices) < n {
		n = len(prices)
	}
	if n == 0 {
		return 0, 0
	}
	recent := prices[len(prices)-n:]
	minP, maxP := recent[0], recent[0]
	for _, p := range recent {
		if p < minP {
			minP = p
		}
		if p > maxP {
			maxP = p
		}
	}
	if maxP == minP {
		return 50, 50
	}
	k = (recent[len(recent)-1] - minP) / (maxP - minP) * 100
	// %D = 3-period SMA of %K
	if len(prices) >= n+2 {
		var sumK float64
		for i := len(prices) - 3; i < len(prices); i++ {
			start := i - n + 1
			if start < 0 {
				start = 0
			}
			w := prices[start : i+1]
			mn, mx := w[0], w[0]
			for _, p := range w {
				if p < mn {
					mn = p
				}
				if p > mx {
					mx = p
				}
			}
			if mx > mn {
				sumK += (w[len(w)-1] - mn) / (mx - mn) * 100
			} else {
				sumK += 50
			}
		}
		d = sumK / 3
	} else {
		d = k
	}
	return k, d
}

// obv computes on-balance volume direction over the series.
func obv(buckets [][4]float64) float64 {
	if len(buckets) < 2 {
		return 0
	}
	var total float64
	for i := 1; i < len(buckets); i++ {
		if buckets[i][2] > buckets[i-1][2] {
			total += buckets[i][3]
		} else if buckets[i][2] < buckets[i-1][2] {
			total -= buckets[i][3]
		}
	}
	return total
}

// adx estimates trend strength. Simplified: ratio of directional movement to total range.
func adx(buckets [][4]float64, n int) float64 {
	if len(buckets) < n+1 {
		return 0
	}
	var plusDM, minusDM, trSum float64
	start := len(buckets) - n
	for i := start; i < len(buckets); i++ {
		up := buckets[i][2] - buckets[i-1][2]
		down := buckets[i-1][1] - buckets[i][1]
		if up > down && up > 0 {
			plusDM += up
		}
		if down > up && down > 0 {
			minusDM += down
		}
		tr := buckets[i][2] - buckets[i][1]
		if i > 0 {
			if d := math.Abs(buckets[i][2] - buckets[i-1][1]); d > tr {
				tr = d
			}
			if d := math.Abs(buckets[i][1] - buckets[i-1][2]); d > tr {
				tr = d
			}
		}
		trSum += tr
	}
	if trSum == 0 {
		return 0
	}
	dip := plusDM / trSum * 100
	dim := minusDM / trSum * 100
	if dip+dim == 0 {
		return 0
	}
	return math.Abs(dip-dim) / (dip + dim) * 100
}

// ouHalfLife estimates mean-reversion half-life in candles via Ornstein-Uhlenbeck.
func ouHalfLife(prices []float64) float64 {
	if len(prices) < 30 {
		return 0
	}
	// AR(1): price[t] = phi * price[t-1] + eps
	var sumXY, sumX2 float64
	for i := 1; i < len(prices); i++ {
		sumXY += prices[i-1] * prices[i]
		sumX2 += prices[i-1] * prices[i-1]
	}
	if sumX2 == 0 {
		return 0
	}
	phi := sumXY / sumX2
	if phi >= 1 || phi <= 0 {
		return 0
	}
	return math.Log(0.5) / math.Log(phi)
}

// garchForecast returns next-period volatility forecast using simple GARCH(1,1).
func garchForecast(prices []float64) float64 {
	if len(prices) < 30 {
		return 0
	}
	// compute returns
	n := len(prices) - 1
	ret := make([]float64, n)
	for i := 1; i < len(prices); i++ {
		if prices[i-1] > 0 {
			ret[i-1] = math.Log(prices[i] / prices[i-1])
		}
	}
	// initial variance = sample variance
	var sum float64
	for _, r := range ret {
		sum += r * r
	}
	variance := sum / float64(n)
	// GARCH(1,1) params
	alpha, beta := 0.1, 0.85
	omega := variance * (1 - alpha - beta)
	for i := 1; i < n; i++ {
		variance = omega + alpha*ret[i-1]*ret[i-1] + beta*variance
	}
	return math.Sqrt(variance)
}

// tsSnapshot holds the full time-series analysis for one symbol.
type tsSnapshot struct {
	Symbol       string  `json:"symbol"`
	Score        float64 `json:"score"`
	Direction    string  `json:"direction"`
	BBUpper      float64 `json:"bb_upper"`
	BBMid        float64 `json:"bb_mid"`
	BBLower      float64 `json:"bb_lower"`
	ATR          float64 `json:"atr"`
	VWAP         float64 `json:"vwap"`
	Hurst        float64 `json:"hurst"`
	Std          float64 `json:"std"`
	ZScore       float64 `json:"zscore"`
	StochK       float64 `json:"stoch_k"`
	StochD       float64 `json:"stoch_d"`
	OBV          float64 `json:"obv"`
	ADX          float64 `json:"adx"`
	OUHalfLife   float64 `json:"ou_half_life"`
	GarchVol     float64 `json:"garch_vol"`
	ExpectedRise float64 `json:"expected_rise_pct"`
	ExpectedBars float64 `json:"expected_bars"`
	CandleCount  int     `json:"candles"`
}

// forecastTSFull runs the enhanced time-series analysis on up to 100 candles.
func forecastTSFull(sym string, buckets [][4]float64) tsSnapshot {
	snap := tsSnapshot{Symbol: sym, Score: -1, Direction: "no data"}
	if len(buckets) < 10 {
		return snap
	}

	mu.RLock()
	ph := pricesHist[sym]
	mu.RUnlock()

	closes := ph
	if len(closes) < 10 {
		closes = make([]float64, len(buckets))
		for i, b := range buckets {
			closes[i] = (b[1] + b[2]) / 2
		}
	}

	n := 100
	if len(closes) < n {
		n = len(closes)
	}
	recent := closes[len(closes)-n:]
	snap.CandleCount = n

	// linear regression slope
	var sumX, sumY, sumXY, sumX2 float64
	for i, y := range recent {
		x := float64(i)
		sumX += x
		sumY += y
		sumXY += x * y
		sumX2 += x * x
	}
	nf := float64(n)
	slope := (nf*sumXY - sumX*sumY) / (nf*sumX2 - sumX*sumX)
	intercept := (sumY - slope*sumX) / nf
	pred := slope*float64(n-1) + intercept
	last := recent[n-1]

	// standard deviation
	var mean float64
	for _, y := range recent {
		mean += y
	}
	mean /= nf
	var variance float64
	for _, y := range recent {
		d := y - mean
		variance += d * d
	}
	variance /= nf
	std := math.Sqrt(variance)
	snap.Std = std

	var conf float64
	if std > 0 {
		conf = math.Abs(pred-last) / std * 50
	}
	if conf > 100 {
		conf = 100
	}
	snap.Score = conf
	if pred > last {
		snap.Direction = "up"
	} else if pred < last {
		snap.Direction = "down"
	} else {
		snap.Direction = "flat"
	}

	// Bollinger Bands (20, 2)
	snap.BBUpper, snap.BBMid, snap.BBLower = bollingerBands(recent, 20, 2)

	// ATR from buckets
	snap.ATR = atr(buckets, 14)

	// VWAP
	snap.VWAP = vwap(buckets)

	// Hurst
	snap.Hurst = hurstExponent(recent)

	// Z-score
	snap.ZScore = zscore(recent)

	// Stochastic
	snap.StochK, snap.StochD = stochastic(recent, 14)

	// OBV
	snap.OBV = obv(buckets)

	// ADX
	snap.ADX = adx(buckets, 14)

	// OU half-life
	snap.OUHalfLife = ouHalfLife(recent)

	// GARCH volatility forecast
	snap.GarchVol = garchForecast(recent)

	// Expected rise % and bars from OU + ATR
	if snap.OUHalfLife > 0 && snap.ATR > 0 && last > 0 {
		snap.ExpectedRise = snap.ATR / last * 100
		snap.ExpectedBars = snap.OUHalfLife
	}

	return snap
}

// rankSymbolsByVolume returns symbols sorted by 24h volume descending.
func rankSymbolsByVolume() []string {
	mu.RLock()
	defer mu.RUnlock()
	type sv struct {
		sym string
		vol float64
	}
	var list []sv
	for sym, vol := range volumes {
		list = append(list, sv{sym, vol})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].vol > list[j].vol })
	out := make([]string, len(list))
	for i, s := range list {
		out[i] = s.sym
	}
	return out
}

// tsReportBySymbol returns an on-demand report for one symbol.
func tsReportBySymbol(sym string) tsSnapshot {
	mu.RLock()
	b := buckets[sym]
	mu.RUnlock()
	return forecastTSFull(sym, b)
}

// tsReportTopMovers returns on-demand reports for the top volume symbols.
func tsReportTopMovers(limit int) []tsSnapshot {
	syms := rankSymbolsByVolume()
	if limit > 0 && limit < len(syms) {
		syms = syms[:limit]
	}
	out := make([]tsSnapshot, 0, len(syms))
	for _, sym := range syms {
		out = append(out, tsReportBySymbol(sym))
	}
	return out
}

// tsForecastRising returns symbols predicted to rise, sorted by expected rise.
func tsForecastRising(limit int) []tsSnapshot {
	all := tsReportTopMovers(0)
	var rising []tsSnapshot
	for _, s := range all {
		if s.Direction == "up" && s.ExpectedRise > 0 {
			rising = append(rising, s)
		}
	}
	sort.Slice(rising, func(i, j int) bool {
		return rising[i].ExpectedRise > rising[j].ExpectedRise
	})
	if limit > 0 && limit < len(rising) {
		rising = rising[:limit]
	}
	return rising
}
