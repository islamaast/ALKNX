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

func loadHistory() {
	fmt.Print("Loading historical candles...\n")
	loadBinanceSymbols()
	loadOKXSymbols()
	loadBybitSymbols()
	fmt.Print("Symbol lists: Binance=", len(binanceSymbols), " OKX=", len(okxSymbols), " Bybit=", len(bybitSymbols), "\n")

	sem := make(chan struct{}, 25)
	var wg sync.WaitGroup
	var loaded int64
	total := len(binanceSymbols) + len(okxSymbols) + len(bybitSymbols)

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
            bucketsTmp := buckets[sym]
            trim(&bucketsTmp, 500)
            buckets[sym] = bucketsTmp
            pricesHistTmp := pricesHist[sym]
            trim(&pricesHistTmp, 200)
            pricesHist[sym] = pricesHistTmp
            volHistTmp := volHist[sym]
            trim(&volHistTmp, 200)
            volHist[sym] = volHistTmp
            mu.Unlock()
            atomic.AddInt64(&loaded, 1)
        }(sym)
    }

	for _, inst := range okxSymbols {
		wg.Add(1)
		go func(inst string) {
            defer wg.Done()
            sem <- struct{}{} 
            defer func() { <-sem }()
            u := fmt.Sprint("https://www.okx.com/api/v5/market/history-candles?instId=", inst, "&bar=", cfg.Timeframe, "&limit=50")
            r, err := http.Get(u)
            if err != nil {
                return
            }
            b, _ := io.ReadAll(r.Body)
            r.Body.Close()
            var resp struct {
                Data [][]string `json:"data"`
            }
            if json.NewDecoder(bytes.NewReader(b)).Decode(&resp) != nil {
                return
            }
            sym := strings.ReplaceAll(inst, "-", "")
            mu.Lock()
            for _, k := range resp.Data {
                ts, _ := parseFloat(k[0])
                tsInt := int64(ts) / 1000
                o, _ := parseFloat(k[1])
                h, _ := parseFloat(k[2])
                l, _ := parseFloat(k[3])
                c, _ := parseFloat(k[4])
                v, _ := parseFloat(k[5])
                bk := tsInt / bucketSec
                buckets[sym] = append(buckets[sym], [4]float64{float64(bk), l, h, v})
                pricesHist[sym] = append(pricesHist[sym], c)
                volHist[sym] = append(volHist[sym], v)
                emaFast[sym] = ema(emaFast[sym], c, 9)
                emaSlow[sym] = ema(emaSlow[sym], c, 21)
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
            mu.Unlock()
            atomic.AddInt64(&loaded, 1)
        }(inst)
    }

	for _, sym := range bybitSymbols {
		wg.Add(1)
		go func(sym string) {
            defer wg.Done()
            sem <- struct{}{} 
            defer func() { <-sem }()
            u := fmt.Sprint("https://api.bybit.com/v5/market/kline?category=spot&symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
            r, err := http.Get(u)
            if err != nil {
                return
            }
            b, _ := io.ReadAll(r.Body)
            r.Body.Close()
            var resp struct {
                Result struct {
                    List [][]string `json:"list"`
                } `json:"result"`
            }
            if json.NewDecoder(bytes.NewReader(b)).Decode(&resp) != nil {
                return
            }
            mu.Lock()
            for _, k := range resp.Result.List {
                ts, _ := parseFloat(k[0])
                tsInt := int64(ts) / 1000
                o, _ := parseFloat(k[1])
                h, _ := parseFloat(k[2])
                l, _ := parseFloat(k[3])
                c, _ := parseFloat(fmt.Sprint(k[4]))
                v, _ := parseFloat(fmt.Sprint(k[5]))
                bk := tsInt / bucketSec
                buckets[sym] = append(buckets[sym], [4]float64{float64(bk), l, h, v})
                pricesHist[sym] = append(pricesHist[sym], c)
                volHist[sym] = append(volHist[sym], v)
                emaFast[sym] = ema(emaFast[sym], c, 9)
                emaSlow[sym] = ema(emaSlow[sym], c, 21)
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
            mu.Unlock()
            atomic.AddInt64(&loaded, 1)
        }(sym)
    }

	wg.Wait()
	fmt.Print("Loaded history for ", loaded, "/", total, " symbols\n")
}
