package main

import (
	"strings"
	"time"
)

// activeRVOL returns the RVOL multiplier for the current timeframe (Binance default path).
func activeRVOL() float64 {
    if v, ok := cfg.RVOLByTimeframe[cfg.Timeframe]; ok {
        return v
    }
    return cfg.RVOLMultiplier
}

// activeRVOLForExchange returns per-exchange RVOL criteria. OKX and Bybit each get their own.
func activeRVOLForExchange(kind string) float64 {
	switch kind {
	case "okx":
		if v, ok := cfg.RVOLByTimeframe["okx"]; ok {
            return v
        }
		return 2.5
	case "bybit":
		if v, ok := cfg.RVOLByTimeframe["bybit"]; ok {
            return v
        }
		return 2.5
	default:
		return activeRVOL()
	}
}

func rvol(sym string) float64 {
    hist := volHist[sym]
    if len(hist) < 20 {
        return -1
    }
    var sum float64
    for _, v := range hist {
        sum += v
    }
    avg := sum / float64(len(hist))
    if avg == 0 {
        return -1
    }
    return hist[len(hist)-1] / avg
}

// handle is the Binance path: highest priority, full criteria.
func handle(t miniTicker) {
    price, err := parseFloat(t.Close)
    if err != nil {
        return
    }
    vol, _ := parseFloat(t.QuoteVolume)
    mu.Lock()
    defer mu.Unlock()
    tickers[t.Symbol] = price
    prevVolumes[t.Symbol] = volumes[t.Symbol]
    volumes[t.Symbol] = vol
    now := time.Now().Unix()
    bk := now / bucketSec
    b := buckets[t.Symbol]
    if len(b) == 0 || int64(b[len(b)-1][0]) != bk {
        buckets[t.Symbol] = append(b, [4]float64{float64(bk), price, price, vol})
        saveBucket(t.Symbol, bk, price, price, vol)
    } else {
        last := buckets[t.Symbol][len(buckets[t.Symbol])-1]
        if price < last[1] {
            last[1] = price
        }
        if price > last[2] {
            last[2] = price
        }
        last[3] = vol
        buckets[t.Symbol][len(buckets[t.Symbol])-1] = last
        saveBucket(t.Symbol, bk, last[1], last[2], vol)
    }
    bucketsTmp := buckets[t.Symbol]
    trim(&bucketsTmp, 500)
    buckets[t.Symbol] = bucketsTmp
    pricesHist[t.Symbol] = append(pricesHist[t.Symbol], price)
    pricesHistTmp := pricesHist[t.Symbol]
    trim(&pricesHistTmp, 200)
    pricesHist[t.Symbol] = pricesHistTmp
    volHist[t.Symbol] = append(volHist[t.Symbol], vol)
    volHistTmp := volHist[t.Symbol]
    trim(&volHistTmp, 200)
    volHist[t.Symbol] = volHistTmp
    emaFast[t.Symbol] = ema(emaFast[t.Symbol], price, cfg.MACDFast)
    emaSlow[t.Symbol] = ema(emaSlow[t.Symbol], price, cfg.MACDSlow)
    if emaFast[t.Symbol] != 0 && emaSlow[t.Symbol] != 0 {
        macdHist[t.Symbol] = append(macdHist[t.Symbol], emaFast[t.Symbol]-emaSlow[t.Symbol])
        macdHistTmp := macdHist[t.Symbol]
        trim(&macdHistTmp, 200)
        macdHist[t.Symbol] = macdHistTmp
    }
    ensureSliceMaps(t.Symbol)
    si := sliceIndex(now)
    if sliceOpen[t.Symbol][si] == 0 {
        sliceOpen[t.Symbol][si] = price
    }
    if sliceLow[t.Symbol][si] == 0 || price < sliceLow[t.Symbol][si] {
        sliceLow[t.Symbol][si] = price
    }
    if price > sliceHigh[t.Symbol][si] {
        sliceHigh[t.Symbol][si] = price
    }
    sliceVol[t.Symbol][si] += vol - prevVolumes[t.Symbol]
    if prevVolumes[t.Symbol] == 0 {
        sliceVol[t.Symbol][si] = vol
    }
    sliceBuckets[t.Symbol][si]++
    ensureSessionMaps(t.Symbol)
    sn := sessionName(now)
    if sessOpen[t.Symbol][sn] == 0 {
        sessOpen[t.Symbol][sn] = price
        sessLow[t.Symbol][sn] = price
        sessHigh[t.Symbol][sn] = price
    }
    if price < sessLow[t.Symbol][sn] {
        sessLow[t.Symbol][sn] = price
        sessLowTime[t.Symbol][sn] = now
    }
    if price > sessHigh[t.Symbol][sn] {
        sessHigh[t.Symbol][sn] = price
        sessHighTime[t.Symbol][sn] = now
    }
    sessClose[t.Symbol][sn] = price
    sessVol[t.Symbol][sn] += vol - prevVolumes[t.Symbol]
    if prevVolumes[t.Symbol] == 0 {
        sessVol[t.Symbol][sn] = vol
    }
    if vol > sessPeakVol[t.Symbol][sn] {
        sessPeakVol[t.Symbol][sn] = vol
        sessPeakBucket[t.Symbol][sn] = bk
    }
}

// handleOKX is the OKX-specific path with its own criteria (separate from Binance).
func handleOKX(t okxTicker) {
    price, err := parseFloat(t.Last)
    if err != nil {
        return
    }
    vol, _ := parseFloat(t.Vol24h)
    sym := strings.ReplaceAll(t.InstId, "-", "")
    // OKX-specific: only USDT pairs, skip if symbol empty
    if sym == "" || !strings.HasSuffix(sym, "USDT") {
        return
    }
    mu.Lock()
    defer mu.Unlock()
    tickers[sym] = price
    prevVolumes[sym] = volumes[sym]
    volumes[sym] = vol
    now := time.Now().Unix()
    bk := now / bucketSec
    b := buckets[sym]
    if len(b) == 0 || int64(b[len(b)-1][0]) != bk {
        buckets[sym] = append(b, [4]float64{float64(bk), price, price, vol})
        saveBucket(sym, bk, price, price, vol)
    } else {
        last := buckets[sym][len(buckets[sym])-1]
        if price < last[1] {
            last[1] = price
        }
        if price > last[2] {
            last[2] = price
        }
        last[3] = vol
        buckets[sym][len(buckets[sym])-1] = last
        saveBucket(sym, bk, last[1], last[2], vol)
    }
    bucketsTmp := buckets[sym]
    trim(&bucketsTmp, 500)
    buckets[sym] = bucketsTmp
    pricesHist[sym] = append(pricesHist[sym], price)
    pricesHistTmp := pricesHist[sym]
    trim(&pricesHistTmp, 200)
    pricesHist[sym] = pricesHistTmp
    volHist[sym] = append(volHist[sym], vol)
    volHistTmp := volHist[sym]
    trim(&volHistTmp, 200)
    volHist[sym] = volHistTmp
    emaFast[sym] = ema(emaFast[sym], price, cfg.MACDFast)
    emaSlow[sym] = ema(emaSlow[sym], price, cfg.MACDSlow)
    if emaFast[sym] != 0 && emaSlow[sym] != 0 {
        macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
        macdHistTmp := macdHist[sym]
        trim(&macdHistTmp, 200)
        macdHist[sym] = macdHistTmp
    }
    ensureSliceMaps(sym)
    si := sliceIndex(now)
    if sliceOpen[sym][si] == 0 {
        sliceOpen[sym][si] = price
    }
    if sliceLow[sym][si] == 0 || price < sliceLow[sym][si] {
        sliceLow[sym][si] = price
    }
    if price > sliceHigh[sym][si] {
        sliceHigh[sym][si] = price
    }
    sliceVol[sym][si] += vol - prevVolumes[sym]
    if prevVolumes[sym] == 0 {
        sliceVol[sym][si] = vol
    }
    sliceBuckets[sym][si]++
    ensureSessionMaps(sym)
    sn := sessionName(now)
    if sessOpen[sym][sn] == 0 {
        sessOpen[sym][sn] = price
        sessLow[sym][sn] = price
        sessHigh[sym][sn] = price
    }
    if price < sessLow[sym][sn] {
        sessLow[sym][sn] = price
        sessLowTime[sym][sn] = now
    }
    if price > sessHigh[sym][sn] {
        sessHigh[sym][sn] = price
        sessHighTime[sym][sn] = now
    }
    sessClose[sym][sn] = price
    sessVol[sym][sn] += vol - prevVolumes[sym]
    if prevVolumes[sym] == 0 {
        sessVol[sym][sn] = vol
    }
    if vol > sessPeakVol[sym][sn] {
        sessPeakVol[sym][sn] = vol
        sessPeakBucket[sym][sn] = bk
    }
}
