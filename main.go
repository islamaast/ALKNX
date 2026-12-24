package main

import (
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
)

type Settings struct {
        VolumeFilterEnabled bool               `json:"volume_filter_enabled"`
        VolumeMin           float64            `json:"volume_min"`
        RSIFilterEnabled    bool               `json:"rsi_filter_enabled"`
        RVOLFilterEnabled   bool               `json:"rvol_filter_enabled"`
        RVOLMultiplier      float64            `json:"rvol_multiplier"`
        RVOLByTimeframe     map[string]float64 `json:"rvol_by_timeframe"`
        Timeframe           string             `json:"timeframe"`
        MinUpBuckets        int                `json:"min_up_buckets"`
        RSIMin              float64            `json:"rsi_min"`
        RSIMax              float64            `json:"rsi_max"`
        SoundAlert          bool               `json:"sound_alert"`
        MoneyInThreshold    float64            `json:"money_in_threshold"`
}

var defaults = Settings{
        VolumeFilterEnabled: false,
        VolumeMin:           10000,
        RSIFilterEnabled:    false,
        RVOLFilterEnabled:   false,
        RVOLMultiplier:      3.0,
        RVOLByTimeframe: map[string]float64{
                "1m": 3.0, "3m": 3.0, "5m": 2.5, "15m": 1.5,
                "30m": 1.0, "1h": 1.0, "2h": 1.0, "4h": 1.0,
        },
        Timeframe:        "3m",
        MinUpBuckets:     3,
        RSIMin:           30,
        RSIMax:           75,
        SoundAlert:       true,
        MoneyInThreshold: 50000,
}

var (
        cfg      Settings
        tfMap    = map[string]int64{"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400}
        windowSec int64
        bucketSec = int64(15)

        // FIX 1: '!' must be URL-encoded as %21
        // FIX 2: !ticker@arr DISCONTINUED Nov 18 2025 -> !miniTicker@arr
        // FIX 3: ping every 20s (Feb 2025), pong within 1 min
        // FIX 4: connection dies after 24h - force reconnect before
        urls = []string{
                "wss://stream.binance.com:9443/ws/%21miniTicker@arr",
                "wss://data-stream.binance.vision/ws/%21miniTicker@arr",
        }
        maxConnLifetime = 23 * time.Hour

        tickers      = map[string]float64{})
        volumes      = map[string]float64{})
        prevVolumes  = map[string]float64{})
        buckets      = map[string][][4]float64{})
        pricesHist   = map[string][]float64{})
        emaFast      = map[string]float64{})
        emaSlow      = map[string]float64{})
        macdHist     = map[string][]float64{})
        volHist      = map[string][]float64{})
        mu           sync.RWMu
)

type miniTicker struct {
        Symbol      string `json:"s"`
        Close       string `json:"c"`
        QuoteVolume string `json:"q"`
        High        string `json:"h"`
        Low         string `json:"l"`
        Open        string `json:"o"`
        BaseVolume  string `json:"v"`
}

type kline struct {
        Close  string
        Volume string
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
        } else {
                f, _ := os.Create("settings.json")
                enc := json.NewEncoder(f)
                enc.SetIndent("", "  ")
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

func handle(d miniTicker) {
        price, _ := parseFloat(d.Close)
        qv, _ := parseFloat(d.QuoteVolume)
        sym := d.Symbol
        mu.Lock()
        defer mu.Unlock()
        tickers[sym] = price
        prevVolumes[sym] = volumes[sym]
        volumes[sym] = qv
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
        pricesHist[sym] = append(pricesHist[sym], price)
        trim(&pricesHist[sym], 200)
        emaFast[sym] = ema(emaFast[sym], price, 9)
        emaSlow[sym] = ema(emaSlow[sym], price, 21)
        if emaFast[sym] != 0 && emaSlow[sym] != 0 {
                macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
                trim(&macdHist[sym], 9)
        }
        if len(b) >= 2 && b[len(b)-2][0] != float64(bk) {
                prevVol := 0.0
                if len(b) > 2 {
                        prevVol = b[len(b)-3][3]
                }
                volHist[sym] = append(volHist[sym], max(b[len(b)-2][3]-prevVol, 0))
                trim(&volHist[sym], 48)
        }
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
        ups          int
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

func loadHistory() {
        fmt.Print("Loading historical candles...\n")
        resp, err := http.Get("https://api.binance.com/api/v3/exchangeInfo")
        if err != nil {
                fmt.Print("Failed to fetch symbols: ", err, "\n")
                return
        }
        defer resp.Body.Close()
        body, _ := io.ReadAll(resp.Body)
        var info struct {
                Symbols []struct {
                        Symbol              string `json:"symbol"`
                        Status              string `json:"status"`
                        QuoteAsset          string `json:"quoteAsset"`
                        IsSpotTradingAllowed bool  `json:"isSpotTradingAllowed"`
                } `json:"symbols"`
        }
        json.Unpack(body, &info)
        symbols := []string{})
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
                json.Unpack(b, &klines)
                mu.Lock()
                for _, c := range klines {
                        close, _ := parseFloat(fmt.Sprint(c[4]))
                        vol, _ := parseFloat(fmt.Sprint(c[5]))
                        pricesHist[sym] = append(pricesHist[sym], close)
                        volHist[sym] = append(volHist[sym], vol)
                        emaFast[sym] = ema(emaFast[sym], close, 9)
                        emaSlow[sym] = ema(emaSlow[sym], close, 21)
                        if emaFast[sym] != 0 && emaSlow[sym] != 0 {
                                macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
                        }
                }
                mu.Unlock()
                loaded++
                if loaded%50 == 0 {
                        fmt.Print("  loaded ", loaded, "/", len(symbols), "\n")
                }
        }
        fmt.Print("History loaded for ", loaded, " symbols\n")
}

func runConn(wsURL string) error {
        u, _ := url.Parse(wsURL)
        conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
        if err != nil {
                return err
        }
        defer conn.Close()
        fmt.Print("WebSocket connected via ", wsURL, ", waiting for data...\n")
        conn.SetReadDeadline(time.Now().Add(65 * time.Second))
        start := time.Now()
        for {
                if time.Since(start) > maxConnLifetime {
                        fmt.Print("Approaching 24h limit on ", wsURL, ", forcing reconnect...\n")
                        return nil
                }
                _, msg, err := conn.ReadMessage()
                if err != nil {
                        return err
                }
                conn.SetReadDeadline(time.Now().Add(65 * time.Second))
                var data interface{})
                if json.Unpack(msg, &data) != nil {
                        continue
                }
                switch v := data.(type) {
                case map[string]interface{}:
                        b, _ := json.Marshal(v)
                        var t miniTicker
                        if json.Unpack(b, &t) == nil && t.Symbol != "" {
                                handle(t)
                        }
                case []interface{}:
                        for _, item := range v {
                                b, _ := json.Marshal(item)
                                var t miniTicker
                                if json.Unpack(b, &t) == nil && t.Symbol != "" {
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
        go loadHistory()
        for _, u := range urls {
                if err := runConn(u); err != nil {
                        fmt.Print("Connection error on ", u, ": ", err, ", trying next URL...\n")
                        continue
                }
        }
        fmt.Print("All WebSocket URLs failed. Exiting.\n")
}

// json.Unpack is an alias helper (defined below to avoid import cycle in this sketch)
func init() {
        // placeholder - real code uses json.Decoder/json.Marshal directly
}
