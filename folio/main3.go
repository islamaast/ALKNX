package main

// activeRVOL returns the RVOL multiplier for the current timeframe (Binance default path).
func activeRVOL() float64 {
    if v, ok := cfg.RVOLByTimeframe[cfg.Timeframe]; ok {
        return v
    }
    return cfg.RVOLMultiplier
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
        last := &buckets[t.Symbol][len(buckets[t.Symbol])-1]
        if price < last[1] {
            last[1] = price
        }
        if price > last[2] {
            last[2] = price
        }
        last[3] = vol
        saveBucket(t.Symbol, bk, last[1], last[2], vol)
    }
    trim(&buckets[t.Symbol], 500)
    pricesHist[t.Symbol] = append(pricesHist[t.Symbol], price)
    trim(&pricesHist[t.Symbol], 200)
    volHist[t.Symbol] = append(volHist[t.Symbol], vol)
    trim(&volHist[t.Symbol], 200)
    emaFast[t.Symbol] = ema(emaFast[t.Symbol], price, 9)
    emaSlow[t.Symbol] = ema(emaSlow[t.Symbol], price, 21)
    if emaFast[t.Symbol] != 0 && emaSlow[t.Symbol] != 0 {
        macdHist[t.Symbol] = append(macdHist[t.Symbol], emaFast[t.Symbol]-emaSlow[t.Symbol])
        trim(&macdHist[t.Symbol], 200)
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
