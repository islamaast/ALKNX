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

	// FIX 1: '!' must be URL-encoded as %21
	// FIX 2: !ticker@arr DISCONTINUED Nov 18 2025 -> !miniTicker@arr
	// FIX 3: ping every 20s, pong within 1 min
	// FIX 4: connection dies after 24h - force reconnect before
	// FIX 5: failover Binance -> OKX -> Bybit, Binance always preferred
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
	// slice tracking for layer 2: per symbol, per 30-min slice index -> bucket count / open / low / high / volume
	sliceBuckets = map[string]map[int]int{} 
	sliceOpen    = map[string]map[int]float64{} 
	sliceLow     = map[string]map[int]float64{} 
	sliceHigh    = map[string]map[int]float64{} 
	sliceVol     = map[string]map[int]float64{} 
	// session tracking for layer 3 headlines: per symbol, per session -> open/high/low/close/volume/peak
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

// passesStorageFilter: only symbols passing volume + RVOL filters get persisted (Notion spec).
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

// sliceIndex returns the 30-minute slice index (0-47) for a unix timestamp.
func sliceIndex(ts int64) int {
	return int((ts % 86400) / 1800)
}

// ensureSliceMaps initializes per-symbol slice maps if missing.
func ensureSliceMaps(sym string) {
	if sliceBuckets[sym] == nil {
		sliceBuckets[sym] = map[int]int{} 
		sliceOpen[sym] = map[int]float64{} 
		sliceLow[sym] = map[int]float64{} 
		sliceHigh[sym] = map[int]float64{} 
		sliceVol[sym] = map[int]float64{} 
	}
}

// ensureSessionMaps initializes per-symbol session maps if missing.
func ensureSessionMaps(sym string) {
	if sessOpen[sym] == nil {
		sessOpen[sym] = map[string]float64{} 
		sessHigh[sym] = map[string]float64{} 
		sessHighTime[sym] = map[string]int64{} 
		sessLow[sym] = map[string]float64{} 
		sessLowTime[sym] = map[string]int64{} 
		sessClose[sym] = map[string]float64{} 
		sessVol[sym] = map[string]float64{} 
		sessPeakBucket[sym] = map[string]int64{} 
		sessPeakVol[sym] = map[string]float64{} 
	}
}

// closeSliceIfNeeded flushes a completed 30-min slice to layer 2 storage.
func closeSliceIfNeeded(sym string, prevSlice int) {
	if sliceBuckets[sym] == nil {
		return
	}
	count := sliceBuckets[sym][prevSlice]
	if count == 0 {
		return
	}
	now := time.Now()
	date := now.Format("2006-01-02")
	sess := sessionOf(now)
	openP := sliceOpen[sym][prevSlice]
	lowP := sliceLow[sym][prevSlice]
	highP := sliceHigh[sym][prevSlice]
	volP := sliceVol[sym][prevSlice]
	// close price = last close of the last bucket in this slice (approximated by current ticker)
	closeP := tickers[sym]
	if closeP == 0 {
		closeP = highP
	}
	go saveSessionAgg(sym, date, sess, prevSlice, lowP, highP, volP, openP, closeP, count)
	delete(sliceBuckets[sym], prevSlice)
	delete(sliceOpen[sym], prevSlice)
	delete(sliceLow[sym], prevSlice)
	delete(sliceHigh[sym], prevSlice)
	delete(sliceVol[sym], prevSlice)
}

// closeSessionIfNeeded flushes the completed session headline to layer 3 storage.
func closeSessionIfNeeded(sym, prevSess string) {
	if sessOpen[sym] == nil || sessOpen[sym][prevSess] == 0 {
		return
	}
	now := time.Now()
	h := HeadlineRow{
		Symbol:     sym,
		Date:       now.Format("2006-01-02"),
		Session:    prevSess,
		Open:       sessOpen[sym][prevSess],
		High:       sessHigh[sym][prevSess],
		HighTime:   sessHighTime[sym][prevSess],
		Low:        sessLow[sym][prevSess],
		LowTime:    sessLowTime[sym][prevSess],
		Close:      sessClose[sym][prevSess],
		Volume:     sessVol[sym][prevSess],
		PeakBucket: sessPeakBucket[sym][prevSess],
	}
	go saveHeadline(h)
	delete(sessOpen[sym], prevSess)
	delete(sessHigh[sym], prevSess)
	delete(sessHighTime[sym], prevSess)
	delete(sessLow[sym], prevSess)
	delete(sessLowTime[sym], prevSess)
	delete(sessClose[sym], prevSess)
	delete(sessVol[sym], prevSess)
	delete(sessPeakBucket[sym], prevSess)
	delete(sessPeakVol[sym], prevSess)
}

func handle(d miniTicker) {
	price, _ := parseFloat(d.Close)
	qv, _ := parseFloat(d.QuoteVolume)
	sym := d.Symbol
	mu.Lock()
	defer mu.Unlock()
	tickers[sym] = price
	prevVolumes[sym] = volumes[sym]
	volumes[sym] = qv
	trackSessionVol(sym, qv)
	now := time.Now().Unix()
	bk := now / bucketSec
	b := buckets[sym]
	if len(b) == 0 || b[len(b)-1][0] != float64(bk) {
		b = append(b, [4]float64{float64(bk), price, price, qv})
	} else {
		if price < b[len(b)-1][1] {
			b[len(b)-1][1] = price
		}
		if price > b[len(b)-1][2] {
			b[len(b)-1][2] = price
		}
		b[len(b)-1][3] = qv
	}
	trim(&b, int(windowSec/bucketSec))
	buckets[sym] = b
	ph := pricesHist[sym]
	ph = append(ph, price)
	trim(&ph, 200)
	pricesHist[sym] = ph
	emaFast[sym] = ema(emaFast[sym], price, 9)
	emaSlow[sym] = ema(emaSlow[sym], price, 21)
	if emaFast[sym] != 0 && emaSlow[sym] != 0 {
		mh := macdHist[sym]
		mh = append(mh, emaFast[sym]-emaSlow[sym])
		trim(&mh, 9)
		macdHist[sym] = mh
	}
	prevVol := 0.0
	if len(b) >= 2 && b[len(b)-2][0] != float64(bk) {
		if len(b) > 2 {
			prevVol = b[len(b)-3][3]
		}
		vh := volHist[sym]
		vh = append(vh, max(b[len(b)-2][3]-prevVol, 0))
		trim(&vh, 48)
		volHist[sym] = vh
		// Layer 2: track closed bucket into its 30-min slice.
		closed := b[len(b)-2]
		closedBk := int64(closed[0])
		sl := sliceIndex(closedBk * bucketSec)
		ensureSliceMaps(sym)
		if sliceBuckets[sym][sl] == 0 {
			sliceOpen[sym][sl] = closed[1]
			sliceLow[sym][sl] = closed[1]
			sliceHigh[sym][sl] = closed[2]
		} else {
			if closed[1] < sliceLow[sym][sl] {
				sliceLow[sym][sl] = closed[1]
			}
			if closed[2] > sliceHigh[sym][sl] {
				sliceHigh[sym][sl] = closed[2]
			}
		}
		sliceBuckets[sym][sl]++
		sliceVol[sym][sl] += max(closed[3]-prevVol, 0)
		// flush previous slice if we crossed a boundary
		prevSl := sliceIndex((closedBk - 1) * bucketSec)
		if prevSl != sl {
			closeSliceIfNeeded(sym, prevSl)
		}
	}
	// Layer 3: track session-level OHLC/volume/peak for headlines.
	sess := sessionOf(time.Now())
	ensureSessionMaps(sym)
	prevSess := sessionOf(time.Now().Add(-time.Duration(bucketSec) * time.Second))
	if prevSess != sess && prevSess != "Quiet" {
		closeSessionIfNeeded(sym, prevSess)
	}
	if sessOpen[sym][sess] == 0 {
		sessOpen[sym][sess] = price
		sessHigh[sym][sess] = price
		sessHighTime[sym][sess] = now
		sessLow[sym][sess] = price
		sessLowTime[sym][sess] = now
	} else {
		if price > sessHigh[sym][sess] {
			sessHigh[sym][sess] = price
			sessHighTime[sym][sess] = now
		}
		if price < sessLow[sym][sess] {
			sessLow[sym][sess] = price
			sessLowTime[sym][sess] = now
		}
	}
	sessClose[sym][sess] = price
	sessVol[sym][sess] += max(qv-prevVolumes[sym], 0)
	bucketVol := max(qv-prevVolumes[sym], 0)
	if bucketVol > sessPeakVol[sym][sess] {
		sessPeakVol[sym][sess] = bucketVol
		sessPeakBucket[sym][sess] = bk
	}
	// Layer 1: persist closed bucket only if it passes storage filters.
	if len(b) >= 2 && passesStorageFilter(sym, b) {
		prev := b[len(b)-2]
		go saveBucket(sym, int64(prev[0]), prev[1], prev[2], max(prev[3]-prevVol, 0))
	}
}

func handleOKX(t okxTicker) {
	mt := miniTicker{
		Symbol:      strings.ReplaceAll(t.InstId, "-", ""),
		Close:       t.Last,
		QuoteVolume: t.Vol24h,
	}
	handle(mt)
}

func handleBybit(t bybitTicker) {
	mt := miniTicker{
		Symbol:      t.Symbol,
		Close:       t.LastPrice,
		QuoteVolume: t.Turnover24h,
	}
	handle(mt)
}

func parseFloat(s string) (float64, error) {
	var f float64
	_, err := fmt.Sscan(s, &f)
	return f, err
}

func max(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func rsi(sym string) float64 {
	ph := pricesHist[sym]
	if len(ph) < 15 {
		return -1
	}
	recent := ph[len(ph)-15:]
	var g, l float64
	for i := 1; i < len(recent); i++ {
		diff := recent[i] - recent[i-1]
		if diff > 0 {
			g += diff
		} else {
			l -= diff
		}
	}
	ag := g / 14
	al := l / 14
	if al == 0 {
		return 100
	}
	return 100 - 100/(1+ag/al)
}

func rvol(sym string) float64 {
	vh := volHist[sym]
	if len(vh) < 10 {
		return -1
	}
	sorted := append([]float64{}, vh...)
	sort.Float64s(sorted)
	med := sorted[len(sorted)/2]
	if med <= 0 {
		return -1
	}
	return vh[len(vh)-1] / med
}

func macdSignal(sym string) (float64, float64) {
	h := macdHist[sym]
	if len(h) < 9 {
		return 0, 0
	}
	var sum float64
	for i := len(h) - 9; i < len(h); i++ {
		sum += h[i]
	}
	return h[len(h)-1], sum / 9
}

type result struct {
	sym, moneyIn string
	ups          int
	r, rv, ef, es, vol, p float64
}

func analyze() {
	mu.RLock()
	defer mu.RUnlock()
	var res []result
	tracked := 0
	filled := 0
	for sym, vol := range volumes {
		tracked++
		b := buckets[sym]
		if len(b) >= 2 {
			filled++
		}
		if cfg.VolumeFilterEnabled {
			if len(b) < 2 {
				continue
			}
			if b[len(b)-1][3]-b[len(b)-2][3] < cfg.VolumeMin {
				continue
			}
		}
		if len(b) < 2 {
			continue
		}
		ups := 0
		for i := 1; i < len(b); i++ {
			if b[i][2] > b[i-1][2] {
				ups++
			}
		}
		if ups < cfg.MinUpBuckets {
			continue
		}
		r := rsi(sym)
		if cfg.RSIFilterEnabled {
			if r < 0 || r < cfg.RSIMin || r > cfg.RSIMax {
				continue
			}
		} else if r < 0 {
			continue
		}
		rv := rvol(sym)
		if cfg.RVOLFilterEnabled {
			if rv < 0 || rv < activeRVOL() {
				continue
			}
		} else if rv < 0 {
			rv = 0
		}
		ml, ms := macdSignal(sym)
		if ml == 0 || ms == 0 || ml <= ms {
			continue
		}
		ef, es := emaFast[sym], emaSlow[sym]
		if ef == 0 || es == 0 {
			continue
		}
		jump := volumes[sym] - prevVolumes[sym]
		var moneyIn string
		if jump >= cfg.MoneyInThreshold {
			if jump < 1_000_000 {
				moneyIn = fmt.Sprint("Money In: ", jump/1e3, "K")
			} else {
				moneyIn = fmt.Sprint("Money In: ", jump/1e6, "M")
			}
		} else if jump > 0 {
			moneyIn = fmt.Sprint("Money In: ", jump/1e3, "K")
		} else {
			moneyIn = "Quiet"
		}
		res = append(res, result{sym, moneyIn, ups, r, rv, ef, es, vol, tickers[sym]})
	}
	sort.Slice(res, func(i, j int) bool { return res[i].ups > res[j].ups })
	fmt.Print("[DATA] tracking ", tracked, " symbols | buckets filled: ", filled, "\n")
	if len(res) > 0 {
		fmt.Print("\n=== Opportunities ===\n")
		for i, r := range res {
			if i >= 12 {
				break
			}
			tag := "Watch"
			if r.ef > r.es {
				tag = "Bullish"
			}
			fmt.Print(r.sym, " | ", r.p, " | Ups ", r.ups, "/", len(buckets[r.sym]),
				" | RSI ", r.r, " | RVOL ", r.rv, "x | MACD ", tag,
				" | Vol ", r.vol/1e6, "M | ", r.moneyIn, "\n")
		}
		if cfg.SoundAlert {
			fmt.Print("\a")
		}
	}
}

func activeRVOL() float64 {
	if v, ok := cfg.RVOLByTimeframe[cfg.Timeframe]; ok {
		return v
	}
	return cfg.RVOLMultiplier
}

func sessionOf(t time.Time) string {
	h := t.UTC().Hour()
	switch {
	case h >= 0 && h < 8:
		return "Asia"
	case h >= 8 && h < 13:
		return "London"
	case h >= 13 && h < 21:
		return "NewYork"
	default:
		return "Quiet"
	}
}

func trackSessionVol(sym string, qv float64) {
	sess := sessionOf(time.Now())
	if sessionVol[sym] == nil {
		sessionVol[sym] = map[string]float64{} 
	}
	sessionVol[sym][sess] += qv
}

func printSessionRanking() {
	mu.RLock()
	defer mu.RUnlock()
	totals := map[string]float64{} 
	for _, sv := range sessionVol {
		for sess, v := range sv {
			totals[sess] += v
		}
	}
	if len(totals) == 0 {
		return
	}
	type sv struct {
		name string
		vol  float64
	}
	var list []sv
	for k, v := range totals {
		list = append(list, sv{k, v})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].vol > list[j].vol })
	fmt.Print("\n=== Session Ranking ===\n")
	for i, s := range list {
		fmt.Print(i+1, ". ", s.name, " | Vol ", s.vol/1e6, "M\n")
	}
}

func loadHistory() {
	fmt.Print("Loading historical candles...\n")
	resp, err := http.Get("https://api.binance.com/api/v3/exchangeInfo")
	if err != nil {
		fmt.Print("Failed to fetch symbols: ", err, "\n")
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

	// Parallel loading: 25 concurrent workers. Each symbol appears in analysis
	// as soon as its candles finish loading - no waiting for the full batch.
	sem := make(chan struct{}, 25)
	var wg sync.WaitGroup
	var loaded int64
	total := len(symbols)

	for _, sym := range symbols {
		wg.Add(1)
		go func(sym string) {
			defer wg.Done()
			sem <- struct{}{}        // acquire worker slot
			defer func() { <-sem }() // release worker slot

			u := fmt.Sprint("https://api.binance.com/api/v3/klines?symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
			r, err := http.Get(u)
			if err != nil {
				return
			}
			// Retry once on rate limit (HTTP 429)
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
			var klines [][]interface{} 
			json.NewDecoder(bytes.NewReader(b)).Decode(&klines)
			mu.Lock()
			for _, c := range klines {
				closePrice, _ := parseFloat(fmt.Sprint(c[4]))
				vol, _ := parseFloat(fmt.Sprint(c[5]))
				pricesHist[sym] = append(pricesHist[sym], closePrice)
				volHist[sym] = append(volHist[sym], vol)
				emaFast[sym] = ema(emaFast[sym], closePrice, 9)
				emaSlow[sym] = ema(temaSlow[sym], closePrice, 21)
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
		sub := map[string]interface{}{
			"op":   "subscribe",
			"args": []map[string]string{{"channel": "tickers", "instType": "SPOT"}},
		}
		b, _ := json.Marshal(sub)
		conn.WriteMessage(websocket.TextMessage, b)
	} else if ex.kind == "bybit" {
		symbols := []string{"BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT", "SOLUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "DOTUSDT", "LINKUSDT", "MATICUSDT", "LTCUSDT", "ATOMUSDT", "NEARUSDT", "APTUSDT", "ARBUSDT", "OPUSDT", "SUIUSDT", "INJUSDT", "TIAUSDT"}
		args := make([]string, len(symbols))
		for i, s := range symbols {
			args[i] = "tickers." + s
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

	// If stop is signaled, close conn so ReadMessage returns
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
		var data interface{} 
		if json.NewDecoder(bytes.NewReader(msg)).Decode(&data) != nil {
			continue
		}
		switch v := data.(type) {
		case map[string]interface{}:
			if ex.kind == "okx" {
				if d, ok := v["data"].([]interface {}); ok {
					for _, item := range d {
						b, _ := json.Marshal(item)
						var t okxTicker
						if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.InstId != "" {
							handleOKX(t)
						}
					}
				}
			} else if ex.kind == "bybit" {
				if d, ok := v["data"].(map[string]interface {}); ok {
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
		case []interface{}:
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

	idx := 0
	for {
		if idx >= len(exchanges) {
			idx = 0
		}
		ex := exchanges[idx]
		stop := make(chan struct{})

		// When on a non-Binance exchange, test Binance every 60s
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
