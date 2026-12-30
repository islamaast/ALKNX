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
// buckets are [timestamp, low, high, volume].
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
		tr := buckets[i][2] - buckets[i][1] // high - low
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
		tp := (b[1] + b[2]) / 2 // typical price
		sumPV += tp * b[3]
		sumV += b[3]
	}
	if sumV == 0 {
		return 0
	}
	return sumPV / sumV
}

// hurstExponent estimates the Hurst exponent using R/S analysis on log returns.
// > 0.5 trending, < 0.5 mean-reverting, ~0.5 random walk.
func hurstExponent(prices []float64) float64 {
	if len(prices) < 20 {
		return 0.5
	}
	// compute log returns
	n := len(prices) - 1
	ret := make([]float64, n)
	for i := 1; i < len(prices); i++ {
		if prices[i-1] > 0 {
			ret[i-1] = math.Log(prices[i] / prices[i-1])
		}
	}
	// R/S over the full series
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
	R := 0.0
	for i := 1; i < n; i++ {
		d := math.Abs(cum[i] - cum[0])
		if d > R {
			R = d
		}
	}
	// max - min of cumulative
	minC, maxC := cum[0], cum[0]
	for _, c := range cum {
		if c < minC {
			minC = c
		}
		if c > maxC {
			mcaxC = c
		}
	}
	R = maxC - minC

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

// tsSnapshot holds the full time-series analysis for one symbol.
type tsSnapshot struct {
	Symbol     string  `json:"symbol"`
	Score      float64 `json:"score"`
	Direction  string  `json:"direction"`
	BBUpper    float64 `json:"bb_upper"`
	BBMid      float64 `json:"bb_mid"`
	BBLower    float64 `json:"bb_lower"`
	ATR        float64 `json:"atr"`
	VWAP       float64 `json:"vwap"`
	Hurst      float64 `json:"hurst"`
	Std        float64 `json:"std"`
	CandleCount int    `json:"candles"`
}

// forecastTSFull runs the enhanced time-series analysis on 100 candles.
func forecastTSFull(sym string, buckets [][4]float64) tsSnapshot {
	snap := tsSnapshot{Symbol: sym, Score: -1, Direction: "no data"}
	if len(buckets) < 10 {
		return snap
	}

	// build close series from buckets (index 2 = high used as proxy; rebuild from pricesHist if available)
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
