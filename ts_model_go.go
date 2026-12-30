package main

import (
	"math"
)

// hwForecast is a fast Go-native fallback: Holt-Winters additive smoothing
// with a fixed seasonal period. Used when the Prophet subprocess is slow or down.
type hwForecast struct {
	Symbol       string  `json:"symbol"`
	Direction    string  `json:"direction"`
	Predicted    float64 `json:"predicted_close"`
	RisePct      float64 `json:"expected_rise_pct"`
	Confidence   float64 `json:"confidence"`
	Lower        float64 `json:"lower"`
	Upper        float64 `json:"upper"`
	Model        string  `json:"model"`
}

// holtWintersForecast runs additive Holt-Winters on closes.
// period = seasonal length in candles (e.g. 48 for one day of 30-min candles).
// horizon = number of steps ahead.
func holtWintersForecast(sym string, closes []float64, period, horizon int) hwForecast {
	out := hwForecast{Symbol: sym, Model: "holt-winters-go", Direction: "flat"}
	n := len(closes)
	if n < period*2 || horizon <= 0 {
		return out
	}

	// init level, trend, seasonal
	level := 0.0
	for i := 0; i < period; i++ {
		level += closes[i]
	}
	level /= float64(period)

	trend := (closes[period] - closes[0]) / float64(period)

	seasonal := make([]float64, period)
	for i := 0; i < period; i++ {
		if level != 0 {
			seasonal[i] = closes[i] - level
		}
	}

	alpha, beta, gamma := 0.3, 0.1, 0.2

	for t := period; t < n; t++ {
		prevLevel := level
		level = alpha*(closes[t]-seasonal[t%period]) + (1-alpha)*(level+trend)
		trend = beta*(level-prevLevel) + (1-beta)*trend
		seasonal[t%period] = gamma*(closes[t]-level) + (1-gamma)*seasonal[t%period]
	}

	// forecast horizon steps
	pred := level + float64(horizon)*trend + seasonal[(n+horizon-1)%period]
	last := closes[n-1]
	rise := 0.0
	if last > 0 {
		rise = (pred - last) / last * 100
	}
	out.Predicted = pred
	out.RisePct = rise
	if rise > 0.05 {
		out.Direction = "up"
	} else if rise < -0.05 {
		out.Direction = "down"
	}

	// residual-based band
	var ss float64
	for t := period; t < n; t++ {
		f := level + float64(t-n)*trend + seasonal[t%period] // rough in-sample
		d := closes[t] - f
		ss += d * d
	}
	std := math.Sqrt(ss / float64(n-period))
	if std == 0 {
		std = last * 0.01
	}
	out.Lower = pred - 1.28*std
	out.Upper = pred + 1.28*std
	out.Confidence = math.Min(math.Abs(rise)/(std/last*100)*50, 100)
	return out
}
