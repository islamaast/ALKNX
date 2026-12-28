package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func toOKXInst(sym string) string {
	if strings.HasSuffix(sym, "USDT") && len(sym) > 4 {
		return sym[:len(sym)-4] + "-USDT"
	}
	return sym
}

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

// loadOKXSymbols and loadBybitSymbols kept for emergency fallback only
func loadOKXSymbols() {
	resp, err := http.Get("https://www.okx.com/api/v5/public/instruments?instType=SPOT")
	if err != nil {
		fmt.Print("Failed to fetch OKX symbols: ", err, "\n")
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var info struct {
		Data []struct {
			InstId string `json:"instId"`
			State  string `json:"state"`
		} `json:"data"`
	}
	json.NewDecoder(bytes.NewReader(b)).Decode(&info)
	symbols := []string{} 
	for _, s := range info.Data {
		if s.State == "live" && strings.HasSuffix(s.InstId, "-USDT") {
			symbols = append(symbols, s.InstId)
		}
	}
	okxSymbols = symbols
}

func loadBybitSymbols() {
	resp, err := http.Get("https://api.bybit.com/v5/market/instruments-info?category=spot")
	if err != nil {
		fmt.Print("Failed to fetch Bybit symbols: ", err, "\n")
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var info struct {
		Result struct {
			List []struct {
				Symbol string `json:"symbol"`
				Status string `json:"status"`
			} `json:"list"`
		} `json:"result"`
	}
	json.NewDecoder(bytes.NewReader(b)).Decode(&info)
	symbols := []string{} 
	for _, s := range info.Result.List {
		if s.Status == "Trading" && strings.HasSuffix(s.Symbol, "USDT") {
			symbols = append(symbols, s.Symbol)
		}
	}
	bybitSymbols = symbols
}

func fetchKlines(sym string) (bkts [][4]float64, prices []float64, vols []float64, ok bool) {
	u := fmt.Sprint("https://api.binance.com/api/v3/klines?symbol=", sym, "&interval=", cfg.Timeframe, "&limit=100")
	r, err := http.Get(u)
	if err != nil {
		return nil, nil, nil, false
	}
	if r.StatusCode == 429 {
		r.Body.Close()
		time.Sleep(time.Second)
		return nil, nil, nil, false
	}
	if r.StatusCode != 200 {
		r.Body.Close()
		return nil, nil, nil, false
	}
	b, _ := io.ReadAll(r.Body)
	r.Body.Close()
	var klines [][]interface{} 
	if json.NewDecoder(bytes.NewReader(b)).Decode(&klines) != nil {
		return nil, nil, nil, false
	}
	for _, k := range klines {
		ts := int64(k[0].(float64)) / 1000
		h, _ := parseFloat(fmt.Sprint(k[2]))
		l, _ := parseFloat(fmt.Sprint(k[3]))
		c, _ := parseFloat(fmt.Sprint(k[4]))
		v, _ := parseFloat(fmt.Sprint(k[5]))
		bk := ts / bucketSec
		bkts = append(bkts, [4]float64{float64(bk), l, h, v})
		prices = append(prices, c)
		vols = append(vols, v)
	}
	return bkts, prices, vols, true
}

func fetchOKXKlines(inst string) (bkts [][4]float64, prices []float64, vols []float64, ok bool) {
	u := fmt.Sprint("https://www.okx.com/api/v5/market/history-candles?instId=", inst, "&bar=", cfg.Timeframe, "&limit=100")
	r, err := http.Get(u)
	if err != nil {
		return nil, nil, nil, false
	}
	b, _ := io.ReadAll(r.Body)
	r.Body.Close()
	var resp struct {
		Data [][]string `json:"data"`
	}
	if json.NewDecoder(bytes.NewReader(b)).Decode(&resp) != nil {
		return nil, nil, nil, false
	}
	for _, k := range resp.Data {
		ts, _ := parseFloat(k[0])
		tsInt := int64(ts) / 1000
		h, _ := parseFloat(k[2])
		l, _ := parseFloat(k[3])
		c, _ := parseFloat(k[4])
		v, _ := parseFloat(k[5])
		bk := tsInt / bucketSec
		bkts = append(bkts, [4]float64{float64(bk), l, h, v})
		prices = append(prices, c)
		vols = append(vols, v)
	}
	return bkts, prices, vols, len(bkts) > 0
}

func fetchBybitKlines(sym string) (bkts [][4]float64, prices []float64, vols []float64, ok bool) {
	u := fmt.Sprint("https://api.bybit.com/v5/market/kline?category=spot&symbol=", sym, "&interval=", cfg.Timeframe, "&limit=100")
	r, err := http.Get(u)
	if err != nil {
		return nil, nil, nil, false
	}
	b, _ := io.ReadAll(r.Body)
	r.Body.Close()
	var resp struct {
		Result struct {
			List [][]string `json:"list"`
		} `json:"result"`
	}
	if json.NewDecoder(bytes.NewReader(b)).Decode(&resp) != nil {
		return nil, nil, nil, false
	}
	for _, k := range resp.Result.List {
		ts, _ := parseFloat(k[0])
		tsInt := int64(ts) / 1000
		h, _ := parseFloat(k[2])
		l, _ := parseFloat(k[3])
		c, _ := parseFloat(k[4])
		v, _ := parseFloat(k[5])
		bk := tsInt / bucketSec
		bkts = append(bkts, [4]float64{float64(bk), l, h, v})
		prices = append(prices, c)
		vols = append(vols, v)
	}
	return bkts, prices, vols, len(bkts) > 0
}

func storeHistory(sym string, bkts [][4]float64, prices []float64, vols []float64) {
	mu.Lock()
	defer mu.Unlock()
	buckets[sym] = append(buckets[sym], bkts...)
	pricesHist[sym] = append(pricesHist[sym], prices...)
	volHist[sym] = append(volHist[sym], vols...)
	for _, c := range prices {
		prevFast := emaFast[sym]
		prevSlow := emaSlow[sym]
		emaFast[sym] = ema(emaFast[sym], c, cfg.MACDFast)
		emaSlow[sym] = ema(emaSlow[sym], c, cfg.MACDSlow)
		if prevFast != 0 && prevSlow != 0 {
			macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
		}
	}
	bucketsTmp := buckets[sym]
	trim(&bucketsTmp, 500)
	buckets[sym] = bucketsTmp
	pricesHistTmp := pricesHist[sym]
	trim(&pricesHistTmp, 200)
	pricesHist[sym] = pricesHistTmp
	volHistTmp := volHist[sym]
	trim(&volHistTmp, 200)
	volHist[sym] = volHistTmp
	macdHistTmp := macdHist[sym]
	trim(&macdHistTmp, 200)
	macdHist[sym] = macdHistTmp
}

func loadHistory() {
	fmt.Print("Loading historical candles...\n")
	loadBinanceSymbols()
	fmt.Print("Binance symbols: ", len(binanceSymbols), "\n")

	sem := make(chan struct{}, 25)
	var wg sync.WaitGroup
	var loaded int64

	batchSize := 50
	for start := 0; start < len(binanceSymbols); start += batchSize {
		end := start + batchSize
		if end > len(binanceSymbols) {
			end = len(binanceSymbols)
		}
		batch := binanceSymbols[start:end]
		for _, sym := range batch {
			wg.Add(1)
			go func(sym string) {
				defer wg.Done()
				sem <- struct{}{} 
				defer func() { <-sem }()
				b, p, v, ok := fetchKlines(sym)
				if !ok {
					go fallbackSymbol(sym)
					return
				}
				storeHistory(sym, b, p, v)
				n := atomic.AddInt64(&loaded, 1)
				if n%50 == 0 {
					fmt.Print("Binance loaded ", n, "/", len(binanceSymbols), "\n")
					go analyze()
				}
			}(sym)
		}
		wg.Wait()
		fmt.Print("Binance loaded ", loaded, "/", len(binanceSymbols), "\n")
		go analyze()
	}
	fmt.Print("Binance history load complete\n")
}

func fallbackSymbol(sym string) {
	// Only used per-symbol when Binance REST fails for that symbol
	if len(okxSymbols) == 0 {
		loadOKXSymbols()
	}
	okxSet := map[string]string{} 
	for _, inst := range okxSymbols {
		okxSet[strings.ReplaceAll(inst, "-", "")] = inst
	}
	if inst, exists := okxSet[sym]; exists {
		b, p, v, ok := fetchOKXKlines(inst)
		if ok {
			storeHistory(sym, b, p, v)
			return
		}
	}
	if len(bybitSymbols) == 0 {
		loadBybitSymbols()
	}
	bybitSet := map[string]bool{} 
	for _, s := range bybitSymbols {
		bybitSet[s] = true
	}
	if bybitSet[sym] {
		b, p, v, ok := fetchBybitKlines(sym)
		if ok {
			storeHistory(sym, b, p, v)
		}
	}
}
