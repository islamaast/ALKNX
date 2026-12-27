
  }
    vol, _ := parseFloat(t.Vol24h)
    sym := strings.ReplaceAll(t.InstId, "-", "")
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
        last := &buckets[sym][len(buckets[sym])-1]
        if price < last[1] {
            last[1] = price
        }
        if price > last[2] {
            last[2] = price
        }
        last[3] = vol
        saveBucket(sym, bk, last[1], last[2], vol)
    }
    trim(&buckets[sym], 500)
    pricesHist[sym] = append(pricesHist[sym], price)
    trim(&pricesHist[sym], 200)
    volHist[sym] = append(volHist[sym], vol)
    trim(&volHist[sym], 200)
    emaFast[sym] = ema(emaFast[sym], price, 9)
    emaSlow[sym] = ema(emaSlow[sym], price, 21)
    if emaFast[sym] != 0 && emaSlow[sym] != 0 {
        macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
        trim(&macdHist[sym], 200)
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

func handleBybit(t bybitTicker) {
    price, err := parseFloat(t.LastPrice)
    if err != nil {
        return
    }
    vol, _ := parseFloat(t.Turnover24h)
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
