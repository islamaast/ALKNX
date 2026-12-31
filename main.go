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
	"time"

	"github.com/gorilla/websocket"

	"github.com/islamaast/ALKNX/storage"
)

type Settings struct {
	VolumeFilterEnabled bool               `json:"volume_filter_enabled"`
	VolumeMin          float64            `json:"volume_min"`
	Min24hVolume       float64            `json:"min_24h_volume"`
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
	MACDFast           int                `json:"macd_fast"`
	MACDSlow           int                `json:"macd_slow"`
}

var defaults = Settings{
	VolumeFilterEnabled: false,
	VolumeMin:           10000,
	Min24hVolume:        1_000_000,
	RSIFilterEnabled:    false,
	RVOLFilterEnabled:   false,
	RVOLMultiplier:      3.0,
	RVOLByTimeframe: map[string]float64{
		"1m": 3.0, "3m": 3.0, "5m": 2.5, "15m": 1.5,
		"30m": 1.0, "1h": 1.0, "2h": 1.0, "4h": 1.0,
	},
	Timeframe:        "3m",
	MinUpBuckets:     3,
	RSIMin:           30,
	RSIMax:           75,
	SoundAlert:       true,
	MoneyInThreshold: 50000,
	MACDFast:         5,
	MACDSlow:         13,
}

type exchange struct {
	name string
	url  string
	kind string
}

var (
	exchanges = []exchange{
		{"Binance", "wss://stream.binance.com:9443/ws/%21miniTicker@arr", "binance"},
		{"Binance-Vision", "wss://data-stream.binance.vision/ws/%21miniTicker@arr", "binance"},
		{"OKX", "wss://ws.okx.com/ws/v5/public", "okx"},
		{"Bybit", "wss://stream.bybit.com/v5/public/spot", "bybit"},
	}
	maxConnLifetime = 23 * time.Hour
	tfMap           = map[string]int64{"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400}
	windowSec       int64
	bucketSec       = int64(15)
)

var (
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
	mu          sync.RWMutex 

	store *storage.Store
	cfg   Settings

	watchMu sync.RWMutex
	watches = map[string]float64{} // symbol -> target price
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
		if cfg.Min24hVolume == 0 {
			cfg.Min24hVolume = 1_000_000
		}
		if cfg.MACDFast == 0 {
			cfg.MACDFast = defaults.MACDFast
		}
		if cfg.MACDSlow == 0 {
			cfg.MACDSlow = defaults.MACDSlow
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

func saveSettings() {
	f, err := os.Create("settings.json")
	if err != nil {
		return
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	enc.Encode(cfg)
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

func handle(d miniTicker) {
	price, _ := parseFloat(d.Close)
	qv, _ := parseFloat(d.QuoteVolume)
	sym := d.Symbol
	if !strings.HasSuffix(sym, "USDT") {
		return
	}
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
	emaFast[sym] = ema(emaFast[sym], price, cfg.MACDFast)
	emaSlow[sym] = ema(emaSlow[sym], price, cfg.MACDSlow)
	if emaFast[sym] != 0 && emaSlow[sym] != 0 {
		mh := macdHist[sym]
		mh = append(mh, emaFast[sym]-emaSlow[sym])
		trim(&mh, cfg.MACDSlow+5)
		macdHist[sym] = mh
	}
	if len(b) >= 2 && b[len(b)-2][0] != float64(bk) {
		prevVol := 0.0
		if len(b) > 2 {
			prevVol = b[len(b)-3][3]
		}
		vh := volHist[sym]
		vh = append(vh, max(b[len(b)-2][3]-prevVol, 0))
		trim(&vh, 48)
		volHist[sym] = vh
	}
	if store != nil {
		store.Window.Add(sym, price, qv, time.Now())
		if len(b) >= 2 {
			if cfg.VolumeFilterEnabled {
				if b[len(b)-1][3]-b[len(b)-2][3] >= cfg.VolumeMin {
					store.Buckets.Add(sym, price, qv, time.Now())
				}
			} else {
				store.Buckets.Add(sym, price, qv, time.Now())
			}
		}
	}
	watchMu.RLock()
	target, watching := watches[sym]
	watchMu.RUnlock()
	if watching && price >= target {
		fmt.Print("WATCH HIT: ", sym, " price ", price, " >= ", target, "\n")
		watchMu.Lock()
		delete(watches, sym)
		watchMu.Unlock()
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
	if len(h) < cfg.MACDSlow {
		return 0, 0
	}
	last := h[len(h)-1]
	var sum float64
	start := len(h) - cfg.MACDSlow
	if start < 0 {
		start = 0
	}
	for i := start; i < len(h); i++ {
		sum += h[i]
	}
	return last, sum / float64(len(h)-start)
}

type result struct {
	sym, moneyIn string
	ups          int
	r, rv, ef, es, vol, p float64
}

func analyze() {
	mu.RLock()
	var res []result
	tracked := 0
	filled := 0
	for sym, vol := range volumes {
		tracked++
		if cfg.Min24hVolume > 0 && vol < cfg.Min24hVolume {
			continue
		}
		b := buckets[sym]
		if len(b) >= 2 {
			filled++
		}
		if len(b) < 2 {
			continue
		}
		if cfg.VolumeFilterEnabled && b[len(b)-1][3]-b[len(b)-2][3] < cfg.VolumeMin {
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
			if jump < 1000000 {
				moneyIn = fmt.Sprint("Money In: ", fmt.Sprint(round4(jump/1e3)), "K")
			} else {
				moneyIn = fmt.Sprint("Money In: ", fmt.Sprint(round4(jump/1e6)), "M")
			}
		} else if jump > 0 {
			moneyIn = fmt.Sprint("Money In: ", fmt.Sprint(round4(jump/1e3)), "K")
		} else {
			moneyIn = "Quiet"
		}
		res = append(res, result{sym, moneyIn, ups, r, rv, ef, es, vol, tickers[sym]})
	}
	sort.Slice(res, func(i, j int) bool { return res[i].ups > res[j].ups })

	fmt.Print("[DATA] tracking ", tracked, " symbols | buckets filled: ", filled, "\n")

	if len(res) == 0 {
		mu.RUnlock()
		return
	}

	type snap struct {
		sym, moneyIn string
		ups          int
		r, rv, ef, es, vol, p float64
		nbuckets     int
	}
	n := 10
	if len(res) < n {
		n = len(res)
	}
	batch := make([]snap, 0, n)
	for i := 0; i < n; i++ {
		rr := res[i]
		batch = append(batch, snap{rr.sym, rr.moneyIn, rr.ups, rr.r, rr.rv, rr.ef, rr.es, rr.vol, rr.p, len(buckets[rr.sym])})
	}
	tf := cfg.Timeframe
	mu.RUnlock()

	go func(b []snap, timeframe string) {
		aiBatch := make([]result, len(b))
		for i, s := range b {
			aiBatch[i] = result{s.sym, s.moneyIn, s.ups, s.r, s.rv, s.ef, s.es, s.vol, s.p}
		}
		geminiOut, tsOut := runAILayers(aiBatch, timeframe)
		fmt.Print("\n=== Opportunities ===\n")
		for _, s := range b {
			tag := "Watch"
			if s.ef > s.es {
				tag = "Bullish"
			}
			g := geminiOut[s.sym]
			gStr := "unavailable"
			if g.Confidence >= 0 {
				gStr = fmt.Sprint(round1(g.Confidence))
				if g.Unreliable {
					gStr += " (unreliable)"
				}
			}
			t := tsOut[s.sym]
			tStr := "unavailable"
			if t.Confidence >= 0 {
				tStr = fmt.Sprint(round1(t.Confidence))
			}
			fmt.Print(s.sym, " | ", s.p, " | Ups ", s.ups, "/", s.nbuckets,
				" | RSI ", round1(s.r), " | RVOL ", round1(s.rv), "x | MACD ", tag,
				" | Vol ", fmt.Sprint(round4(s.vol/1e6)), "M | ", s.moneyIn,
				" | Gemini ", gStr, " | TS ", tStr, "\n")
		}
		if cfg.SoundAlert {
			fmt.Print("\a")
		}
	}(batch, tf)
}

func round1(v float64) float64 {
	return float64(int(v*10+0.5)) / 10
}

func round4(v float64) float64 {
	return float64(int(v*10000+0.5)) / 10000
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
		fmt.Print(i+1, ". ", s.name, " | Vol ", round4(s.vol/1e6), "M\n")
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
	loaded := 0
	for _, sym := range symbols {
		u := fmt.Sprint("https://api.binance.com/api/v3/klines?symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
		r, err := http.Get(u)
		if err != nil {
			continue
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
			emaFast[sym] = ema(emaFast[sym], closePrice, cfg.MACDFast)
			emaSlow[sym] = ema(emaSlow[sym], closePrice, cfg.MACDSlow)
			if emaFast[sym] != 0 && emaSlow[sym] != 0 {
				macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
			}
		}
		mu.Unlock()
		loaded++
		if loaded%50 == 0 {
			fmt.Print("  loaded ", loaded, "/", len(symbols), "\n")
		}
	}
	fmt.Print("History loaded for ", loaded, " symbols\n")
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

func handleSettings(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodGet:
		mu.RLock()
		defer mu.RUnlock()
		json.NewEncoder(w).Encode(cfg)
	case http.MethodPost:
		var s Settings
		if err := json.NewDecoder(r.Body).Decode(&s); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		mu.Lock()
		if s.VolumeMin > 0 {
			cfg.VolumeMin = s.VolumeMin
		}
		cfg.VolumeFilterEnabled = s.VolumeFilterEnabled
		if s.Min24hVolume > 0 {
			cfg.Min24hVolume = s.Min24hVolume
		}
		cfg.RSIFilterEnabled = s.RSIFilterEnabled
		if s.RSIMin > 0 {
			cfg.RSIMin = s.RSIMin
		}
		if s.RSIMax > 0 {
			cfg.RSIMax = s.RSIMax
		}
		cfg.RVOLFilterEnabled = s.RVOLFilterEnabled
		if s.RVOLMultiplier > 0 {
			cfg.RVOLMultiplier = s.RVOLMultiplier
		}
		if s.RVOLByTimeframe != nil {
			for k, v := range s.RVOLByTimeframe {
				cfg.RVOLByTimeframe[k] = v
			}
		}
		if s.Timeframe != "" {
			cfg.Timeframe = s.Timeframe
		}
		if s.MinUpBuckets > 0 {
			cfg.MinUpBuckets = s.MinUpBuckets
		}
		cfg.SoundAlert = s.SoundAlert
		if s.MoneyInThreshold > 0 {
			cfg.MoneyInThreshold = s.MoneyInThreshold
		}
		if s.MACDFast > 0 {
			cfg.MACDFast = s.MACDFast
		}
		if s.MACDSlow > 0 {
			cfg.MACDSlow = s.MACDSlow
		}
		saveSettings()
		mu.Unlock()
		json.NewEncoder(w).Encode(cfg)
	default:
		http.Error(w, "method not allowed", 405)
	}
}

func handleWatch(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req struct {
		Symbol string  `json:"symbol"`
		Price  float64 `json:"price"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if req.Symbol == "" || req.Price <= 0 {
		http.Error(w, "symbol and price required", 400)
		return
	}
	watchMu.Lock()
	watches[strings.ToUpper(req.Symbol)] = req.Price
	watchMu.Unlock()
	json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "symbol": req.Symbol, "price": req.Price})
}

func handleReport(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", 405)
		return
	}

	period := r.URL.Query().Get("period")
	if period == "" {
		period = "day"
	}
	symbol := strings.ToUpper(r.URL.Query().Get("symbol"))

	mu.RLock()
	syms := make([]string, 0, len(volumes))
	for s := range volumes {
		syms = append(syms, s)
	}
	mu.RUnlock()

	type scored struct {
		Symbol   string
		Score    float64
		Day      map[string]interface{} `json:"day,omitzero"`
		Tomorrow map[string]interface{} `json:"tomorrow,omitzero"`
		Week     map[string]interface{} `json:"week,omitzero"`
	}
	var results []scored

	for _, s := range syms {
		b := buckets[s]
		res := forecastTSFull(s, b)
		if res.Score < 0 {
			continue
		}
		sc := scored{Symbol: s}
		switch period {
		case "day":
			sc.Score = res.Score
			sc.Day = map[string]interface{}{"score": res.Score, "direction": res.Direction}
		case "tomorrow":
			sc.Score = res.Score
			sc.Tomorrow = map[string]interface{}{"score": res.Score, "direction": res.Direction}
		case "week":
			sc.Score = res.Score
			sc.Week = map[string]interface{}{"score": res.Score, "direction": res.Direction}
		}
		results = append(results, sc)
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Score > results[j].Score
	})

	if symbol != "" {
		for _, r := range results {
			if r.Symbol == symbol {
				json.NewEncoder(w).Encode(r)
				return
			}
		}
		http.Error(w, "symbol not found", 404)
		return
	}

	limit := 10
	if len(results) < limit {
		limit = len(results)
	}
	json.NewEncoder(w).Encode(results[:limit])
}

func startHTTP() {
	http.HandleFunc("/settings", handleSettings)
	http.HandleFunc("/watch", handleWatch)
	http.HandleFunc("/report", handleReport)
	go func() {
		fmt.Print("HTTP API listening on :8080\n")
		if err := http.ListenAndServe(":8080", nil); err != nil {
			fmt.Print("HTTP server error: ", err, "\n")
		}
	}()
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

	go func() {
		<-stop
		conn.Close()
	}()

	conn.SetReadDeadline(time.Now().Add(65 * time.Second))
	start := time.Now()
	go func() {
		ticker := time.NewTicker(2 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				printSessionRanking()
			case <-stop:
				return
			}
		}
	}()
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
		var data interface{} 
		if json.NewDecoder(bytes.NewReader(msg)).Decode(&data) != nil {
			continue
		}
		switch v := data.(type) {
		case map[string]interface{}:
			if ex.kind == "okx" {
				d, ok := v["data"].([]interface{})
				if ok {
					for _, item := range d {
						b, _ := json.Marshal(item)
						var t okxTicker
						if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.InstId != "" {
							handleOKX(t)
						}
					}
				}
			} else if ex.kind == "bybit" {
				m, ok := v["data"].(map[string]interface{})
				if ok {
					b, _ := json.Marshal(m)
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
		time.Sleep(5 * time.Second)
	}
	return nil
}

func main() {
	loadSettings()
	startHTTP()

	var err error
	store, err = storage.New("/data")
	if err != nil {
		fmt.Print("Storage init failed: ", err, "\n")
	} else {
		store.Cleanup.Start()
		fmt.Print("Storage started: RAM window 3h + disk layers (buckets 90d, slices 90d, headlines forever, min 20% free disk)\n")
	}

	go loadHistory()

	initReports("ts_output")
	go runReportsLoop()
	go runTSBackground()

	for {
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
								fmt.Print("Binance is back, switching...\n")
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
			fmt.Print(ex.name, " disconnected: ", err, "\n")
			idx++
			time.Sleep(3 * time.Second)
		}
	}
}
