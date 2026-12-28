package main

func loadBinanceSymbols() {
	resp, err := http.Get("https://api.binance.com/api/v3/exchangeInfo")
	if err != nil {
		fmt.Print("Failed to fetch Binance symbols: ", err, "\n")
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var info struct {
		Symbols []struct {
			Symbol               string `json:"symbol"`
            Status               string `json:"status"`
            QuoteAsset           string `json:"quoteAsset"`
            IsSpotTradingAllowed bool   `json:"isSpotTradingAllowed"`
        } `json:"symbols"`
    }
    json.NewDecoder(bytes.NewReader(b)).Decode(&info)
    symbols := []string{} 
    for _, s := range info.Symbols {
        if s.Status == "TRADING" && s.QuoteAsset == "USDT" && s.IsSpotTradingAllowed {
            symbols = append(symbols, s.Symbol)
        }
    }
    binanceSymbols = symbols
}

func loadHistory() {
	fmt.Print("Loading historical candles...\n")
	loadBinanceSymbols()
	fmt.Print("Symbol lists: Binance=", len(binanceSymbols), "\n")

	sem := make(chan struct{}, 25)
	var wg sync.WaitGroup
	var loaded int64
	total := len(binanceSymbols)

	for _, sym := range binanceSymbols {
		wg.Add(1)
		go func(sym string) {
            defer wg.Done()
            sem <- struct{}{} 
            defer func() { <-sem }()
            u := fmt.Sprint("https://api.binance.com/api/v3/klines?symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
            r, err := http.Get(u)
            if err != nil {
                return
            }
            if r.StatusCode == 429 {
                r.Body.Close()
                time.Sleep(time.Second)
                return
            }
            b, _ := io.ReadAll(r.Body)
            r.Body.Close()
            var klines [][]interface{} 
            if json.NewDecoder(bytes.NewReader(b)).Decode(&klines) != nil {
                return
            }
            mu.Lock()
            for _, k := range klines {
                ts := int64(k[0].(float64)) / 1000
                o, _ := parseFloat(fmt.Sprint(k[1]))
                h, _ := parseFloat(fmt.Sprint(k[2]))
                l, _ := parseFloat(fmt.Sprint(k[3]))
                c, _ := parseFloat(fmt.Sprint(k[4]))
                v, _ := parseFloat(fmt.Sprint(k[5]))
                bk := ts / bucketSec
                buckets[sym] = append(buckets[sym], [4]float64{float64(bk), l, h, v})
                pricesHist[sym] = append(pricesHist[sym], c)
                volHist[sym] = append(volHist[sym], v)
                emaFast[sym] = ema(emaFast[sym], c, 9)
                emaSlow[sym] = ema(emaSlow[sym], c, 21)
            }
            trim(&buckets[sym], 500)
            trim(&pricesHist[sym], 200)
            trim(&volHist[sym], 200)
            mu.Unlock()
            n := atomic.AddInt64(&loaded, 1)
            if n%50 == 0 {
                fmt.Print("Binance loaded ", n, "/", total, "\n")
            }
        }(sym)
    }

	wg.Wait()
	historyReady = true
	fmt.Print("Loaded history for ", loaded, "/", total, " symbols\n")
}
