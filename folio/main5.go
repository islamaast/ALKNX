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

func parseFloat(s string) (float64, error) {
    var f float64
    _, err := fmt.Sscan(s, &f)
    return f, err
}

func analyze() {
    mu.RLock()
    defer mu.RUnlock()
    type result struct {
        sym string
        score float64
    }
    var results []result
    for sym, b := range buckets {
        if !passesStorageFilter(sym, b) {
            continue
        }
        if len(macdHist[sym]) < 2 {
            continue
        }
        cur := macdHist[sym][len(macdHist[sym])-1]
        prev := macdHist[sym][len(macdHist[sym])-2]
        if cur > prev && cur > 0 {
            results = append(results, result{sym, cur})
        }
    }
    sort.Slice(results, func(i, j int) bool { return results[i].score > results[j].score })
    _ = results
}

func printSessionRanking() {
    mu.RLock()
    defer mu.RUnlock()
    now := time.Now().Unix()
    sn := sessionName(now)
    type row struct {
        sym string
        high float64
        vol float64
    }
    var rows []row
    for sym := range sessHigh {
        if h, ok := sessHigh[sym][sn]; ok {
            rows = append(rows, row{sym, h, sessVol[sym][sn]})
        }
    }
    sort.Slice(rows, func(i, j int) bool { return rows[i].high > rows[j].high })
    fmt.Print("=== ", sn, " session ranking ===\n")
    n := 10
    if len(rows) < n {
        n = len(rows)
    }
    for i := 0; i < n; i++ {
        fmt.Print(rows[i].sym, " high=", rows[i].high, " vol=", rows[i].vol, "\n")
    }
}

var binanceSymbols []string
var okxSymbols []string
var bybitSymbols []string
