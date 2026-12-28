package main

import (
	"encoding/json"
	"os"
	"time"
)

func loadSettings() {
	cfg = defaults
	if f, err := os.Open("settings.json"); err == nil {
		defer f.Close()
		json.NewDecoder(f).Decode(&cfg)
		for k, v := range defaults.RVOLByTimeframe {
			if _, ok := cfg.RVOLByTimeframe[k]; !ok {
                cfg.RVOLByTimeframe[k] = v
            }
        }
        if cfg.MinFreeDiskPercent == 0 {
            cfg.MinFreeDiskPercent = 20
        }
		if cfg.Layer1RetentionDays == 0 {
            cfg.Layer1RetentionDays = 90
        }
		if cfg.Layer2RetentionDays == 0 {
            cfg.Layer2RetentionDays = 90
        }
		if cfg.AuthUsername == "" {
            cfg.AuthUsername = "admin"
        }
		if cfg.AuthPassword == "" {
            cfg.AuthPassword = "admin"
        }
		if cfg.MinChangePercent == 0 {
            cfg.MinChangePercent = 2.0
        }
    } else {
        f, _ := os.Create("settings.json")
        enc := json.NewEncoder(f)
        enc.SetIndent("", "  ")
        enc.Encode(defaults)
        f.Close()
    }
    windowSec = tfMap[cfg.Timeframe]
    if windowSec == 0 {
        windowSec = 180
    }
    bucketSec = tfMap[cfg.Timeframe]
    if bucketSec == 0 {
        bucketSec = 180
    }
}

func trim[T any](s *[]T, n int) {
    if len(*s) > n {
        *s = (*s)[len(*s)-n:]
    }
}

func ema(prev, price float64, period int) float64 {
    if prev == 0 {
        return price
    }
    k := 2 / (float64(period) + 1)
    return price*k + prev*(1-k)
}

func calcRSI(sym string) float64 {
    ph := pricesHist[sym]
    if len(ph) < 15 {
        return 50.0
    }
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
        return 100
    }
    rs := gain / loss
    return 100 - 100/(1+rs)
}

func passesStorageFilter(sym string, b [][4]float64) bool {
    if len(b) < 2 {
        return false
    }
    if cfg.VolumeFilterEnabled {
        if b[len(b)-1][3] < cfg.VolumeMin {
            return false
        }
    }
    if cfg.RVOLFilterEnabled {
        rv := rvol(sym)
        if rv < 0 || rv < activeRVOL() {
            return false
        }
    }
    if cfg.RSIFilterEnabled {
        rsi := calcRSI(sym)
        if rsi < cfg.RSIMin || rsi > cfg.RSIMax {
            return false
        }
    }
    if cfg.MinChangePercent > 0 {
        mu.RLock()
        openP := sessOpen[sym][sessionName(time.Now().Unix())]
        mu.RUnlock()
        if openP > 0 {
            last := b[len(b)-1]
            chg := (last[2] - openP) / openP * 100
            if chg < cfg.MinChangePercent {
                return false
            }
        }
    }
    return true
}

func sliceIndex(ts int64) int {
	return int((ts % 86400) / 1800)
}

func ensureSliceMaps(sym string) {
	if sliceBuckets[sym] == nil {
		sliceBuckets[sym] = map[int]int{} 
		sliceOpen[sym] = map[int]float64{} 
		sliceLow[sym] = map[int]float64{} 
		sliceHigh[sym] = map[int]float64{} 
		sliceVol[sym] = map[int]float64{} 
	}
}

func ensureSessionMaps(sym string) {
	if sessOpen[sym] == nil {
		sessOpen[sym] = map[string]float64{} 
		sessHigh[sym] = map[string]float64{} 
		sessHighTime[sym] = map[string]int64{} 
		sessLow[sym] = map[string]float64{} 
		sessLowTime[sym] = map[string]int64{} 
        sessClose[sym] = map[string]float64{} 
        sessVol[sym] = map[string]map[string]float64{} 
        sessPeakBucket[sym] = map[string]int64{} 
        sessPeakVol[sym] = map[string]float64{} 
    }
}

func sessionName(ts int64) string {
    t := time.Unix(ts, 0).UTC()
    h := t.Hour()
    switch {
    case h >= 0 && h < 8:
        return "asia"
    case h >= 8 && h < 16:
        return "europe"
    default:
        return "us"
    }
}
