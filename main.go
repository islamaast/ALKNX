package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type Settings struct {
	VolumeFilterEnabled bool               `json:"volume_filter_enabled"`
	VolumeMin          float64            `json:"volume_min"`
	RSIFilterEnabled   bool               `json:"rsi_filter_enabled"`
	RVOLFilterEnabled  bool               `json:"rvol_filter_enabled"`
	RVOLMultiplier     float64            `json:"rvol_multiplier"`
	RVOLByTimeframe    map[string]float64 `json:"rvol_by_timeframe"`
	Timeframe          string             `json:"timeframe"`
	MinUpBuckets       int                `json:"min_up_buckets"`
	RSIMin             float64            `json:"rsi_min"`
	RSIMax             float64            `json:"rsi_max"`
	SoundAlert         bool               `json:"sound_alert"`
	MoneyInThreshold   float64            `json:"money_in_threshold"`
	MinFreeDiskPercent float64            `json:"min_free_disk_percent"`
}

var defaults = Settings{
	VolumeFilterEnabled: false,
	VolumeMin:           10000,
	RSIFilterEnabled:    false,
	RVOLFilterEnabled:   false,
	RVOLMultiplier:      3.0,
	RVOLByTimeframe: map[string]float64{
		"1m": 3.0, "3m": 3.0, "5m": 2.5, "15m": 1.5,
		"30m": 1.0, "1h": 1.0, "2h": 1.0, "4h": 1.0,
	},
	Timeframe:          "3m",
	MinUpBuckets:       3,
	RSIMin:             30,
	RSIMax:             75,
	SoundAlert:         true,
	MoneyInThreshold:   50000,
	MinFreeDiskPercent: 20,
}

type exchange struct {
	name string
	url  string
	kind string
}

var (
	cfg      Settings
	tfMap    = map[string]int64{"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400}
	windowSec int64
	bucketSec = int64(15)

	exchanges = []exchange{
		{"Binance", "wss://stream.binance.com:9443/ws/%21miniTicker@arr", "binance"},
		{"Binance-Vision", "wss://data-stream.binance.vision/ws/%21miniTicker@arr", "binance"},
	{"OKX", "wss://ws.okx.com/ws/v5/public", "okx"},
	{"Bybit", "wss://stream.bybit.com/v5/public/spot", "bybit"},
}
maxConnLifetime = 23 * time.Hour

tickers     = map[string]float64{}
volumes     = map[string]float64{}
prevVolumes = map[string]float64{}
buckets     = map[string][][4]float64{}
pricesHist  = map[string][]float64{}
emaFast     = map[string]float64{}
emaSlow     = map[string]float64{}
macdHist    = map[string][]float64{}
volHist     = map[string][]float64{}
sessionVol  = map[string]map[string]float64{}
sliceBuckets = map[string]map[int]int{}
sliceOpen    = map[string]map[int]float64{}
sliceLow     = map[string]map[int]float64{}
sliceHigh    = map[string]map[int]float64{}
sliceVol     = map[string]map[int]float64{}
sessOpen       = map[string]map[string]float64{}
sessHigh       = map[string]map[string]float64{}
sessHighTime   = map[string]map[string]int64{}
sessLow        = map[string]map[string]float64{}
sessLowTime    = map[string]map[string]int64{}
sessClose      = map[string]map[string]float64{}
sessVol        = map[string]map[string]float64{}
sessPeakBucket = map[string]map[string]int64{}
sessPeakVol    = map[string]map[string]float64{}
	mu sync.RWMutex
)

type miniTicker struct {
	Symbol      string `json:"s"`
	Close       string `json:"c"`
	QuoteVolume string `json:"q"`
	High        string `json:"h"`
	Low         string `json:"l"`
	Open        string `json:"o"`
	BaseVolume  string `json:"v"`
}

type okxTicker struct {
	InstId string `json:"instId"`
	Last   string `json:"last"`
	Vol24h string `json:"vol24h"`
}

type bybitTicker struct {
	Symbol      string `json:"symbol"`
	LastPrice   string `json:"lastPrice"`
	Turnover24h string `json:"turnover24h"`
}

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

func passesStorageFilter(sym string, b [][4]float64) bool {
    if cfg.VolumeFilterEnabled {
        if len(b) < 2 {
            return false
        }
        if b[len(b)-1][3]-b[len(b)-2][3] < cfg.VolumeMin {
            return false
        }
    }
    if cfg.RVOLFilterEnabled {
        rv := rvol(sym)
        if rv < 0 || rv < activeRVOL() {
            return false
        }
    }
    return true
}

func sliceIndex(ts int64) int 
    return int((ts % 86400) / 1800)
func sliceIndex(ts int64) int
return int((ts % 86400) / 1800)
}

func ensureSliceMaps(sym string) {
    if sliceBuckets[sym] == nil {
        sliceBuckets[sym] = map[int]int{})
        sliceOpen[sym] = map[int]float64{})
        sliceLow[sym] = map[int]float64{})
        sliceHigh[sym] = map[int]float64{})
        sliceVol[sym] = map[int]float64{})
    }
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
        sessOpen[sym] = map[string]float64{})
        sessHigh[sym] = map[string]float64{})
        sessHighTime[sym] = map[string]int64{}
        sessLow[sym] = map[string]float64{})
        sessLowTime[sym] = map[string]int64{})
if sessOpen[sym] == nil {
sessOpen[sym] = map[string]float64{}
sessHigh[sym] = map[string]float64{}
sessHighTime[sym] = map[string]int64{}
sessLow[sym] = map[string]float64{}
sessLowTime[sym] = map[string]int64{}
        sessClose[sym] = map[string]float64{})
        sessVol[sym] = map[string]float64{})
        sessPeakBucket[sym] = map[string]int64{})
        sessPeakVol[sym] = map[string]float64{})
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

func handleOKX(t okxTicker) {
    price, err := parseFloat(t.Last)
    if err != nil {
        return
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
	symbols := []string{})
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
	symbols := []string{})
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
	symbols := []string{})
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
	total := len(binanceSymbols)

	for _, sym := range binanceSymbols {
		wg.Add(1)
		go func(sym string) {
            defer wg.Done()
            sem <- struct{}{})
            defer func() { <-sem }()

            u := fmt.Sprint("https://api.binance.com/api/v3/klines?symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
            r, err := http.Get(u)
            if err != nil {
                return
            }
            if r.StatusCode == 429 {
                r.Body.Close()
                time.Sleep(2 * time.Second)
                r, err = http.Get(u)
                if err != nil {
                    return
                }
            }
            b, _ := io.ReadAll(r.Body)
            r.Body.Close()
            var klines [][]interface{}]
            json.NewDecoder(bytes.NewReader(b)).Decode(&klines)
            mu.Lock()
            for _, c := range klines {
                closePrice, _ := parseFloat(fmt.Sprint(c[4]))
                vol, _ := parseFloat(fmt.Sprint(c[5]))
                pricesHist[sym] = append(pricesHist[sym], closePrice)
                volHist[sym] = append(volHist[sym], vol)
                emaFast[sym] = ema(emaFast[sym], closePrice, 9)
                emaSlow[sym] = ema(emaSlow[sym], closePrice, 21)
                if emaFast[sym] != 0 && emaSlow[sym] != 0 {
                    macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
                }
            }
            mu.Unlock()
            n := atomic.AddInt64(&loaded, 1)
            if n%50 == 0 {
                fmt.Print("  loaded ", n, "/", total, "\n")
            }
        }(sym)
    }
    wg.Wait()
    fmt.Print("History loaded for ", atomic.LoadInt64(&loaded), " symbols\n")
}

func subscribe(conn *websocket.Conn, ex exchange) {
	if ex.kind == "okx" {
		args := make([]map[string]string, 0, len(okxSymbols))
		for _, s := range okxSymbols {
            args = append(args, map[string]string{"channel": "tickers", "instId": s})
        }
        sub := map[string]interface{}{"op": "subscribe", "args": args}
        b, _ := json.Marshal(sub)
        conn.WriteMessage(websocket.TextMessage, b)
    } else if ex.kind == "bybit" {
        args := make([]string, 0, len(bybitSymbols))
        for _, s := range bybitSymbols {
            args = append(args, "tickers."+s)
        }
        sub := map[string]interface{}{"op": "subscribe", "args": args}
        b, _ := json.Marshal(sub)
        conn.WriteMessage(websocket.TextMessage, b)
    }
}

func startPinger(conn *websocket.Conn, ex exchange, stop <-chan struct{}) {
	go func() {
        ticker := time.NewTicker(20 * time.Second)
        defer ticker.Stop()
        for {
            select {
            case <-ticker.C:
                if ex.kind == "okx" {
                    conn.WriteMessage(websocket.TextMessage, []byte("ping"))
                } else if ex.kind == "bybit" {
                    conn.WriteMessage(websocket.TextMessage, []byte(`{"op":"ping"}`))
                } else {
                    conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
                }
            case <-stop:
                return
            }
        }
    }()
}

func runConn(ex exchange, stop <-chan struct{}) error {
    u, _ := url.Parse(ex.url)
    conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
    if err != nil {
        return err
    }
    defer conn.Close()
    fmt.Print("WebSocket connected via ", ex.name, ", waiting for data...\n")

    subscribe(conn, ex)
    startPinger(conn, ex, stop)

    go func() {
        <-stop
        conn.Close()
    }()

    conn.SetReadDeadline(time.Now().Add(65 * time.Second))
    start := time.Now()
    for {
        if time.Since(start) > maxConnLifetime {
            fmt.Print("Approaching 24h limit on ", ex.name, ", forcing reconnect...\n")
            return nil
        }
        _, msg, err := conn.ReadMessage()
        if err != nil {
            return err
        }
        conn.SetReadDeadline(time.Now().Add(65 * time.Second))
        if string(msg) == "pong" {
            continue
        }
        var data interface{}]
        if json.NewDecoder(bytes.NewReader(msg)).Decode(&data) != nil {
            continue
        }
        switch v := data.(type) {
        case map[string]interface{}:
            if ex.kind == "okx" {
                if d, ok := v["data"].([]interface{}]); ok {
                    for _, item := range d {
                        b, _ := json.Marshal(item)
                        var t okxTicker
                        if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.InstId != "" {
                            handleOKX(t)
                        }
                    }
                }
            } else if ex.kind == "bybit" {
                if d, ok := v["data"].(map[string]interface{}]); ok {
                    b, _ := json.Marshal(d)
                    var t bybitTicker
                    if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.Symbol != "" {
                        handleBybit(t)
                    }
                }
            } else {
                b, _ := json.Marshal(v)
                var t miniTicker
                if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.Symbol != "" {
                    handle(t)
                }
            }
        case []interface{}]:
            for _, item := range v {
                b, _ := json.Marshal(item)
                var t miniTicker
                if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.Symbol != "" {
                    handle(t)
                }
            }
        }
        analyze()
        printSessionRanking()
        time.Sleep(5 * time.Second)
    }
    return nil
}

func testBinance() bool {
    u, _ := url.Parse(exchanges[0].url)
    c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
    if err != nil {
        return false
    }
    c.Close()
    return true
}

func main() {
    loadSettings()
    go loadHistory()
    go cleanupLoop(nil)

    idx := 0
    for {
        if idx >= len(exchanges) {
            idx = 0
        }
        ex := exchanges[idx]
        stop := make(chan struct{})

        if ex.kind != "binance" {
            go func() {
                ticker := time.NewTicker(60 * time.Second)
                defer ticker.Stop()
                for {
                    select {
                    case <-ticker.C:
                        if testBinance() {
                            fmt.Print("Binance is back online, switching back...\n")
                            close(stop)
                            return
                        }
                    case <-stop:
                        return
                    }
                }
            }()
        }

        err := runConn(ex, stop)
        if err != nil {
            fmt.Print("Connection error on ", ex.name, ": ", err, "\n")
        }
        idx++
    }
}
