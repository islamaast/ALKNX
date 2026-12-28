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

func fetchKlines(sym string) (buckets [][4]float64, prices []float64, vols []float64, ok bool) {
	u := fmt.Sprint("https://api.binance.com/api/v3/klines?symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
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
		buckets = append(buckets, [4]float64{float64(bk), l, h, v})
		prices = append(prices, c)
		vols = append(vols, v)
	}
	return buckets, prices, vols, true
}

func fetchOKXKlines(inst string) (buckets [][4]float64, prices []float64, vols []float64, ok bool) {
	u := fmt.Sprint("https://www.okx.com/api/v5/market/history-candles?instId=", inst, "&bar=", cfg.Timeframe, "&limit=50")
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
		buckets = append(buckets, [4]float64{float64(bk), l, h, v})
		prices = append(prices, c)
		vols = append(vols, v)
	}
	return buckets, prices, vols, len(buckets) > 0
}

func fetchBybitKlines(sym string) (buckets [][4]float64, prices []float64, vols []float64, ok bool) {
	u := fmt.Sprint("https://api.bybit.com/v5/market/kline?category=spot&symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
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
		buckets = append(buckets, [4]float64{float64(bk), l, h, v})
		prices = append(prices, c)
		vols = append(vols, v)
	}
	return buckets, prices, vols, len(buckets) > 0
}

func storeHistory(sym string, buckets [][4]float64, prices []float64, vols []float64) {
	mu.Lock()
	defer mu.Unlock()
	for i, b := range buckets {
		buckets[sym] = append(buckets[sym], b)
		pricesHist[sym] = append(pricesHist[sym], prices[i])
		volHist[sym] = append(volHist[sym], vols[i])
		emaFast[sym] = ema(emaFast[sym], prices[i], 9)
		emaSlow[sym] = ema(emaSlow[sym], prices[i], 21)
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
}

func loadHistory() {
	fmt.Print("Loading historical candles...\n")
	loadBinanceSymbols()
	loadOKXSymbols()
	loadBybitSymbols()
	fmt.Print("Symbol lists: Binance=", len(binanceSymbols), " OKX=", len(okxSymbols), " Bybit=", len(bybitSymbols), "\n")

	sem := make(chan struct{}, 25)
	var wg sync.WaitGroup
	var loaded int64

	// Priority 1: Binance for all its symbols
	failedBinance := []string{} 
	for _, sym := range binanceSymbols {
		wg.Add(1)
		go func(sym string) {
			defer wg.Done()
			sem <- struct{}{} 
			defer func() { <-sem }()
			b, p, v, ok := fetchKlines(sym)
			if !ok {
				failedBinance = append(failedBinance, sym)
				return
			}
			storeHistory(sym, b, p, v)
			atomic.AddInt64(&loaded, 1)
		}(sym)
	}
	wg.Wait()

	// Priority 2: OKX for symbols Binance failed on
	failedOKX := []string{} 
	okxSet := map[string]string{} 
	for _, inst := range okxSymbols {
		okxSet[strings.ReplaceAll(inst, "-", "")] = inst
	}
	for _, sym := range failedBinance {
		wg.Add(1)
		go func(sym string) {
			defer wg.Done()
			sem <- struct{}{} 
			defer func() { <-sem }()
			inst, exists := okxSet[sym]
			if !exists {
				failedOKX = append(failedOKX, sym)
				return
			}
			b, p, v, ok := fetchOKXKlines(inst)
			if !ok {
				failedOKX = append(failedOKX, sym)
				return
			}
			storeHistory(sym, b, p, v)
			atomic.AddInt64(&loaded, 1)
		}(sym)
	}
	wg.Wait()

	// Priority 3: Bybit for symbols OKX also failed on
	bybitSet := map[string]bool{} 
	for _, s := range bybitSymbols {
		bybitSet[s] = true
	}
	for _, sym := range failedOKX {
		wg.Add(1)
		go func(sym string) {
			defer wg.Done()
			sem <- struct{}{} 
			defer func() { <-sem }()
			if !bybitSet[sym] {
				return
			}
			b, p, v, ok := fetchBybitKlines(sym)
			if !ok {
				return
			}
			storeHistory(sym, b, p, v)
			atomic.AddInt64(&loaded, 1)
		}(sym)
	}
	wg.Wait()

	total := len(binanceSymbols) + len(okxSymbols) + len(bybitSymbols)
	fmt.Print("Loaded history for ", loaded, "/", total, " symbols\n")
}
