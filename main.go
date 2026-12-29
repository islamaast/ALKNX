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
	VolumeMin           float64            `json:"volume_min"`
	Min24hVolume        float64            `json:"min_24h_volume"`
	RSIFilterEnabled    bool               `json:"rsi_filter_enabled"`
	RVOLFilterEnabled   bool               `json:"rvol_filter_enabled"`
	RVOLMultiplier      float64            `json:"rvol_multiplier"`
	RVOLByTimeframe     map[string]float64 `json:"rvol_by_timeframe"`
	Timeframe           string             `json:"timeframe"`
	MinUpBuckets        int                `json:"min_up_buckets"`
	RSIMin              float64            `json:"rsi_min"`
	RSIMax              float64            `json:"rsi_max"`
	SoundAlert          bool               `json:"sound_alert"`
	MoneyInThreshold    float64            `json:"money_in_threshold"`
	MACDFastPeriod      int                `json:"macd_fast_period"`
	MACDSlowPeriod      int                `json:"macd_slow_period"`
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
	MACDFastPeriod:   9,
	MACDSlowPeriod:   21,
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
	settingsPath = "settings.json"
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
	if f, err := os.Open(settingsPath); err == nil {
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
		if cfg.MACDFastPeriod == 0 {
			cfg.MACDFastPeriod = 9
		}
		if cfg.MACDSlowPeriod == 0 {
			cfg.MACDSlowPeriod = 21
		}
	} else {
		saveSettings()
	}
	windowSec = tfMap[cfg.Timeframe]
	if windowSec == 0 {
		windowSec = 180
	}
}

func saveSettings() {
	f, err := os.Create(settingsPath)
	if err != nil {
		fmt.Print("Failed to save settings: ", err, "\n")
		return
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	enc.Encode(cfg)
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
	mu.RUnlock()
	ef := ema(emaFast[sym], price, cfg.MACDFastPeriod)
	es := ema(emaSlow[sym], price, cfg.MACDSlowPeriod)
	mu.Lock()
	emaFast[sym] = ef
	emaSlow[sym] = es
	if ef != 0 && es != 0 {
		mh := macdHist[sym]
		mh = append(mh, ef-es)
		trim(&mh, 9)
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
        // cheap filters before any indicator math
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

    if len(res) == 0 {
        mu.RUnlock()
        return
    }

    // snapshot bucket counts so the goroutine never touches locked maps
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

    // AI layers + printing off the hot path, never holding the lock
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
                gStr = fmt.Sprint(g.Confidence)
                if g.Unreliable {
                    gStr += " (unreliable)"
                }
            }
            t := tsOut[s.sym]
            tStr := "unavailable"
            if t.Confidence >= 0 {
                tStr = fmt.Sprint(t.Confidence)
            }
            fmt.Print(s.sym, " | ", s.p, " | Ups ", s.ups, "/", s.nbuckets,
                " | RSI ", s.r, " | RVOL ", s.rv, "x | MACD ", tag,
                " | Vol ", s.vol/1e6, "M | ", s.moneyIn,
                " | Gemini ", gStr, " | TS ", tStr, "\n")
        }
        if cfg.SoundAlert {
            fmt.Print("\a")
        }
    }(batch, tf)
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
	loaded := 0
	mu.RLock()
	fastP, slowP := cfg.MACDFastPeriod, cfg.MACDSlowPeriod
	mu.RUnlock()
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
			emaFast[sym] = ema(emaFast[sym], closePrice, fastP)
			emaSlow[sym] = ema(emaSlow[sym], closePrice, slowP)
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
				if d, ok := v["data"].([]interface{}); ok {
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

// ---------- HTTP API ----------

func handleSettings(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "GET":
		mu.RLock()
		defer mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(cfg)
	case "POST":
		var incoming Settings
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
            http.Error(w, "bad json", 400)
            return
        }
        mu.Lock()
        if incoming.VolumeFilterEnabled != cfg.VolumeFilterEnabled || incoming.VolumeMin != 0 {
            cfg.VolumeFilterEnabled = incoming.VolumeFilterEnabled
        }
        if incoming.VolumeMin > 0 {
            cfg.VolumeMin = incoming.VolumeMin
        }
        if incoming.Min24hVolume > 0 {
            cfg.Min24hVolume = incoming.Min24hVolume
        }
        cfg.RSIFilterEnabled = incoming.RSIFilterEnabled
        if incoming.RSIMin > 0 {
            cfg.RSIMin = incoming.RSIMin
        }
        if incoming.RSIMax > 0 {
            cfg.RSIMax = incoming.RSIMax
        }
        cfg.RVOLFilterEnabled = incoming.RVOLFilterEnabled
        if incoming.RVOLMultiplier > 0 {
            cfg.RVOLMultiplier = incoming.RVOLMultiplier
        }
        if incoming.RVOLByTimeframe != nil {
            for k, v := range incoming.RVOLByTimeframe {
                cfg.RVOLByTimeframe[k] = v
            }
        }
        if incoming.Timeframe != "" {
            if _, ok := tfMap[incoming.Timeframe]; ok {
                cfg.Timeframe = incoming.Timeframe
                windowSec = tfMap[incoming.Timeframe]
            }
        }
        if incoming.MinUpBuckets > 0 {
            cfg.MinUpBuckets = incoming.MinUpBuckets
        }
        if incoming.SoundAlert != cfg.SoundAlert {
            cfg.SoundAlert = incoming.SoundAlert
        }
        if incoming.MoneyInThreshold > 0 {
            cfg.MoneyInThreshold = incoming.MoneyInThreshold
        }
        if incoming.MACDFastPeriod > 0 {
            cfg.MACDFastPeriod = incoming.MACDFastPeriod
        }
        if incoming.MACDSlowPeriod > 0 {
            cfg.MACDSlowPeriod = incoming.MACDSlowPeriod
        }
        saveSettings()
        mu.Unlock()
        w.Header().Set("Content-Type", "application/json")
        mu.RLock()
        json.NewEncoder(w).Encode(cfg)
        mu.RUnlock()
    default:
        http.Error(w, "method not allowed", 405)
    }
}

func handleWatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "method not allowed", 405)
		return
	}
	sym := strings.ToUpper(r.URL.Query().Get("symbol"))
	if sym == "" || !strings.HasSuffix(sym, "USDT") {
        http.Error(w, "symbol required, e.g. ?symbol=BTCUSDT", 400)
        return
    }
    mu.RLock()
    p, ok := tickers[sym]
    mu.RUnlock()
    if !ok {
        http.Error(w, "symbol not tracked", 404)
        return
    }
    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(map[string]interface{}{"symbol": sym, "price": p})
}

func startHTTPServer() {
	mux := http.NewServeMux()
	mux.HandleFunc("/settings", handleSettings)
	mux.HandleFunc("/watch", handleWatch)
	go func() {
        fmt.Print("HTTP API listening on :8080 (/settings, /watch)\n")
        if err := http.ListenAndServe(":8080", mux); err != nil {
            fmt.Print("HTTP server failed: ", err, "\n")
        }
    }()
}

func main() {
	loadSettings()
	startHTTPServer()

	var err error
	store, err = storage.New("/data")
	if err != nil {
		fmt.Print("Storage init failed: ", err, "\n")
	} else {
		store.Cleanup.Start()
		fmt.Print("Storage started: RAM window 3h + disk layers (buckets 90d, slices 90d, headlines forever, min 20% free disk)\n")
	}

	go loadHistory()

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
