package main

import (
	"bufio"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// ---------- Config ----------
type Config struct {
	VolumeFilterEnabled bool               `json:"volume_filter_enabled"`
	VolumeMin           float64            `json:"volume_min"`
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
}

var defaults = Config{
	VolumeFilterEnabled: false,
	VolumeMin:           10000,
	RSIFilterEnabled:    false,
	RVOLFilterEnabled:   false,
	RVOLMultiplier:      3.0,
	RVOLByTimeframe:     map[string]float64{"1m": 3.0, "3m": 3.0, "5m": 2.5, "15m": 1.5, "30m": 1.0, "1h": 1.0, "2h": 1.0, "4h": 1.0},
	Timeframe:           "3m",
	MinUpBuckets:        3,
	RSIMin:              30,
	RSIMax:              75,
	SoundAlert:          true,
	MoneyInThreshold:    50000,
}

// ---------- Exchange ----------
type Exchange struct {
	Name string
	Rest string
	WS   []string
}

var exchanges = []Exchange{
	{Name: "Binance", Rest: "https://api.binance.com", WS: []string{
"wss://data-stream.binance.vision:443/ws/!ticker@arr",
		"wss://stream.binance.com:9443/ws/!ticker@arr",
	}},
	{Name: "Bybit", Rest: "https://api.bybit.com", WS: []string{
		"wss://stream.bybit.com/v5/public/spot",
	}},
	{Name: "OKX", Rest: "https://www.okx.com", WS: []string{
		"wss://ws.okx.com/ws/v5/public",
	}},
}

// ---------- State ----------
type Bucket struct {
	TS   int64
	Low  float64
	High float64
	Vol  float64
}

type State struct {
	mu             sync.RWMutex
	tickers        map[string]float64
	volumes        map[string]float64
	prevVolumes    map[string]float64
	buckets        map[string][]Bucket
	pricesHist     map[string][]float64
	emaFast        map[string]float64
	emaSlow        map[string]float64
	macdHist       map[string][]float64
	volHist        map[string][]float64
	hasFast        map[string]bool
	hasSlow        map[string]bool
	HistoryLoaded  bool
	SourceName     string
	ActiveExchange Exchange
	lastAnalyze    time.Time
	wsConns        []net.Conn
}

func newState() *State {
	return &State{
		tickers: make(map[string]float64), volumes: make(map[string]float64),
		prevVolumes: make(map[string]float64), buckets: make(map[string][]Bucket),
	    pricesHist: make(map[string][]float64), emaFast: make(map[string]float64),
	    emaSlow: make(map[string]float64), macdHist: make(map[string][]float64),
		volHist: make(map[string][]float64), hasFast: make(map[string]bool),
		hasSlow: make(map[string]bool), SourceName: "Binance",
	}
}

func (s *State) trim(slice *[]float64, n int) {
	if len(*slice) > n {
		*slice = (*slice)[len(*slice)-n:]
	}
}

func (s *State) trimBuckets(sym string, n int) {
	b := s.buckets[sym]
	if len(b) > n {
		s.buckets[sym] = b[len(b)-n:]
	}
}

func ema(prev, price float64, period int, has bool) float64 {
	if !has {
		return price
	}
	k := 2.0 / float64(period+1)
	return price*k + prev*(1-k)
}

// ---------- Tick handling ----------
func (s *State) apply(sym string, price, vol float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prevVolumes[sym] = s.volumes[sym]
	s.volumes[sym] = vol
	s.tickers[sym] = price
	now := time.Now().Unix()
	bk := now / 15
	b := s.buckets[sym]
	if len(b) == 0 || b[len(b)-1].TS != bk {
		s.buckets[sym] = append(b, Bucket{TS: bk, Low: price, High: price, Vol: vol})
	} else {
		last := &s.buckets[sym][len(s.buckets[sym])-1]
		if price < last.Low {
			last.Low = price
		}
		if price > last.High {
			last.High = price
		}
		last.Vol = vol
	}
	s.trimBuckets(sym, 12)
	s.pricesHist[sym] = append(s.pricesHist[sym], price)
	ph := s.pricesHist[sym]
	s.trim(&ph, 200)
	s.pricesHist[sym] = ph
	s.emaFast[sym] = ema(s.emaFast[sym], price, 9, s.hasFast[sym])
	s.hasFast[sym] = true
	s.emaSlow[sym] = ema(s.emaSlow[sym], price, 21, s.hasSlow[sym])
	s.hasSlow[sym] = true
	if s.hasFast[sym] && s.hasSlow[sym] {
		s.macdHist[sym] = append(s.macdHist[sym], s.emaFast[sym]-s.emaSlow[sym])
mh := s.macdHist[sym]
s.trim(&mh, 9)
s.macdHist[sym] = mh
	}
	if len(s.buckets[sym]) >= 2 {
		prev := s.buckets[sym][len(s.buckets[sym])-2]
		var prevBucketVol float64
		if len(s.buckets[sym]) > 2 {
			prevBucketVol = s.buckets[sym][len(s.buckets[sym])-3].Vol
		}
		s.volHist[sym] = append(s.volHist[sym], math.Max(prev.Vol-prevBucketVol, 0))
vh := s.volHist[sym]
s.trim(&vh, 48)
s.volHist[sym] = vh
	}
}

func handleBinance(s *State, d map[string]interface{}) {
	sym, _ := d["s"].(string)
	price := toFloat(d["c"])
	vol := toFloat(d["q"])
	if sym != "" {
		s.apply(sym, price, vol)
	}
}

func handleBybit(s *State, d map[string]interface{}) {
	sym, _ := d["symbol"].(string)
	price := toFloat(d["lastPrice"])
	vol := toFloat(d["turnover24h"])
	if sym != "" {
		s.apply(sym, price, vol)
	}
}

func handleOKX(s *State, d map[string]interface{}) {
	instId, _ := d["instId"].(string)
	sym := strings.ReplaceAll(instId, "-", "")
	price := toFloat(d["last"])
	vol := toFloat(d["vol24h"])
	if sym != "" {
		s.apply(sym, price, vol)
	}
}

func toFloat(v interface{}) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case string:
		var f float64
		fmt.Sscan(n, &f)
		return f
	}
	return 0
}

// ---------- Indicators (caller must hold at least RLock) ----------
func (s *State) rsiLocked(sym string) float64 {
	ph := s.pricesHist[sym]
	if len(ph) < 15 {
		return -1
	}
	recent := ph[len(ph)-15:]
	var g, l float64
	for i := 1; i < len(recent); i++ {
		d := recent[i] - recent[i-1]
		if d > 0 {
			g += d
		} else {
			l -= d
		}
	}
	ag := g / 14
	al := l / 14
	if al == 0 {
		return 100
	}
	return 100 - 100/(1+ag/al)
}

func (s *State) rvolLocked(sym string) float64 {
	vh := s.volHist[sym]
	if len(vh) < 10 {
		return -1
	}
	cp := append([]float64{}, vh...)
	sort.Float64s(cp)
	med := cp[len(cp)/2]
	if med <= 0 {
		return -1
	}
	return vh[len(vh)-1] / med
}

func (s *State) macdSignalLocked(sym string) (float64, float64) {
	h := s.macdHist[sym]
	if len(h) < 9 {
		return -1, -1
	}
	var sum float64
	for i := len(h) - 9; i < len(h); i++ {
		sum += h[i]
	}
	signal := sum / 9
	return h[len(h)-1], signal
}

// ---------- Analysis ----------
type Result struct {
	Sym string
	Ups, Buckets int
	RSI, RVOL, EF, ES, Vol, Price float64
	MoneyIn string
}

func (s *State) analyze(cfg Config, activeRVOL float64) {
	if time.Since(s.lastAnalyze) < 5*time.Second {
		return
	}
	s.lastAnalyze = time.Now()

	s.mu.RLock()
	defer s.mu.RUnlock()

	var res []Result
	tracked := len(s.volumes)
	filled := 0
	for sym, vol := range s.volumes {
		b := s.buckets[sym]
		if len(b) >= 2 {
			filled++
		}
		if len(b) < 2 {
			continue
		}
		if cfg.VolumeFilterEnabled {
			recentVol := b[len(b)-1].Vol - b[len(b)-2].Vol
			if recentVol < cfg.VolumeMin {
				continue
			}
		}
		ups := 0
		for i := 1; i < len(b); i++ {
			if b[i].High > b[i-1].High {
				ups++
			}
		}
		if ups < cfg.MinUpBuckets {
			continue
		}
		r := s.rsiLocked(sym)
		if cfg.RSIFilterEnabled {
			if r < 0 || r < cfg.RSIMin || r > cfg.RSIMax {
				continue
			}
		} else if r < 0 {
			continue
		}
		rv := s.rvolLocked(sym)
		if cfg.RVOLFilterEnabled {
			if rv < 0 || rv < activeRVOL {
				continue
			}
		} else if rv < 0 {
			rv = 0
		}
		ml, ms := s.macdSignalLocked(sym)
		if ml < 0 || ms < 0 || ml <= ms {
			continue
		}
		ef, es := s.emaFast[sym], s.emaSlow[sym]
		if !s.hasFast[sym] || !s.hasSlow[sym] {
			continue
		}
		jump := vol - s.prevVolumes[sym]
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
		res = append(res, Result{sym, ups, len(b), r, rv, ef, es, vol, s.tickers[sym], moneyIn})
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Ups > res[j].Ups })

	hist := "loading"
	if s.HistoryLoaded {
		hist = "YES"
	}
	fmt.Print(fmt.Sprint("[DATA] tracking ", tracked, " symbols | buckets filled: ", filled, " | Source: ", s.SourceName, " | History: ", hist, "\n"))
	if len(res) > 0 {
		fmt.Print("\n=== Opportunities ===\n")
		n := 12
		if len(res) < n {
			n = len(res)
		}
		for i := 0; i < n; i++ {
			x := res[i]
			tag := "Watch"
			if x.EF > x.ES {
				tag = "Bullish"
			}
			fmt.Print(fmt.Sprint(x.Sym, " | ", x.Price, " | Ups ", x.Ups, "/", x.Buckets, " | RSI ", int(x.RSI), " | RVOL ", x.RVOL, "x | MACD ", tag, " | Vol ", x.Vol/1e6, "M | ", x.MoneyIn, "\n"))
		}
		if cfg.SoundAlert {
			fmt.Print("\a")
		}
	}
}

// ---------- REST helpers ----------
var httpClient = &http.Client{Timeout: 15 * time.Second}

func getJSON(urlStr string, headers map[string]string) (interface{}, error) {
	req, err := http.NewRequest("GET", urlStr, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var v interface{}
	err = json.NewDecoder(resp.Body).Decode(&v)
	return v, err
}


func fetchKlinesBinance(s *State, sym, timeframe string) []interface{} {
	urlStr := fmt.Sprint(s.ActiveExchange.Rest, "/api/v3/klines?symbol=", sym, "&interval=", timeframe, "&limit=50")
	headers := map[string]string{"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0"}
	v, err := getJSON(urlStr, headers)
	if err != nil {
		fmt.Print(fmt.Sprint("  ERR ", sym, ": ", err, "\n"))
		return nil
	}
	arr, ok := v.([]interface{})
	if !ok || len(arr) == 0 {
		fmt.Print(fmt.Sprint("  RETRY ", sym, ": got ", fmt.Sprint("%T", v), "\n"))
		return nil
	}
	return arr
}

func loadHistoryOnce(s *State, symbols []string, cfg Config) {
	if s.HistoryLoaded {
		return
	}
	fmt.Print(fmt.Sprint("One-time history load from ", s.SourceName, " for ", len(symbols), " symbols...\n"))
	loaded := 0
	if s.SourceName == "Binance" {
		for i := 0; i < len(symbols); i += 5 {
			end := i + 5
			if end > len(symbols) {
				end = len(symbols)
			}
			for _, sym := range symbols[i:end] {
				k := fetchKlinesBinance(s, sym, cfg.Timeframe)
				if k == nil {
					continue
				}
				for _, c := range k {
					row := c.([]interface{})
					closeP := toFloat(row[4])
					vol := toFloat(row[5])
					s.mu.Lock()
					s.pricesHist[sym] = append(s.pricesHist[sym], closeP)
					s.volHist[sym] = append(s.volHist[sym], vol)
					s.emaFast[sym] = ema(s.emaFast[sym], closeP, 9, s.hasFast[sym])
					s.hasFast[sym] = true
					s.emaSlow[sym] = ema(s.emaSlow[sym], closeP, 21, s.hasSlow[sym])
					s.hasSlow[sym] = true
					if s.hasFast[sym] && s.hasSlow[sym] {
						s.macdHist[sym] = append(s.macdHist[sym], s.emaFast[sym]-s.emaSlow[sym])
mh := s.macdHist[sym]
s.trim(&mh, 9)
s.macdHist[sym] = mh
					}
					s.mu.Unlock()
				}
				loaded++
			}
			if i+5 < len(symbols) {
				time.Sleep(8 * time.Second)
			}
			if (i/5)%10 == 0 {
				fmt.Print(fmt.Sprint("  loaded ", loaded, "/", len(symbols), "\n"))
			}
		}
	} else if s.SourceName == "Bybit" {
		ivMap := map[string]string{"1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30", "1h": "60", "2h": "120", "4h": "240"}
		for i := 0; i < len(symbols); i += 10 {
			end := i + 10
			if end > len(symbols) {
				end = len(symbols)
			}
			for _, sym := range symbols[i:end] {
				urlStr := fmt.Sprint(s.ActiveExchange.Rest, "/v5/market/kline?category=spot&symbol=", sym, "&interval=", ivMap[cfg.Timeframe], "&limit=50")
				v, err := getJSON(urlStr, nil)
				if err != nil {
					fmt.Print(fmt.Sprint("  ERR ", sym, ": ", err, "\n"))
					continue
				}
				m, ok := v.(map[string]interface{})
				if !ok {
					continue
				}
				rc, _ := m["retCode"].(float64)
				if rc != 0 {
					fmt.Print(fmt.Sprint("  WARN ", sym, ": ", fmt.Sprint("%v", v)[:120], "\n"))
					continue
				}
				result, ok := m["result"].(map[string]interface{})
				if !ok {
					continue
				}
				list, ok := result["list"].([]interface{})
				if !ok {
					continue
				}
				for j := len(list) - 1; j >= 0; j-- {
					row := list[j].([]interface{})
					closeP := toFloat(row[4])
					vol := toFloat(row[5])
					s.mu.Lock()
					s.pricesHist[sym] = append(s.pricesHist[sym], closeP)
					s.volHist[sym] = append(s.volHist[sym], vol)
					s.emaFast[sym] = ema(s.emaFast[sym], closeP, 9, s.hasFast[sym])
					s.hasFast[sym] = true
					s.emaSlow[sym] = ema(s.emaSlow[sym], closeP, 21, s.hasSlow[sym])
					s.hasSlow[sym] = true
					if s.hasFast[sym] && s.hasSlow[sym] {
						s.macdHist[sym] = append(s.macdHist[sym], s.emaFast[sym]-s.emaSlow[sym])
mh := s.macdHist[sym]
s.trim(&mh, 9)
s.macdHist[sym] = mh
					}
					s.mu.Unlock()
				}
				loaded++
			}
			if i+10 < len(symbols) {
				time.Sleep(4 * time.Second)
			}
			if (i/10)%10 == 0 {
				fmt.Print(fmt.Sprint("  loaded ", loaded, "/", len(symbols), "\n"))
			}
		}
	} else if s.SourceName == "OKX" {
		barMap := map[string]string{"1m": "1m", "3m": "3m", "5m": "5m", "15m": "15m", "30m": "30m", "1h": "1H", "2h": "2H", "4h": "4H"}
		for i := 0; i < len(symbols); i += 10 {
			end := i + 10
			if end > len(symbols) {
				end = len(symbols)
			}
			for _, sym := range symbols[i:end] {
				osym := sym
				if strings.HasSuffix(sym, "USDT") {
					osym = strings.Replace(sym, "USDT", "-USDT", 1)
				}
				urlStr := fmt.Sprint(s.ActiveExchange.Rest, "/api/v5/market/candles?instId=", osym, "&bar=", barMap[cfg.Timeframe], "&limit=50")
				v, err := getJSON(urlStr, nil)
				if err != nil {
					fmt.Print(fmt.Sprint("  ERR ", sym, ": ", err, "\n"))
					continue
				}
				m, ok := v.(map[string]interface{})
				if !ok {
					continue
				}
				code, _ := m["code"].(string)
				if code != "0" {
					fmt.Print(fmt.Sprint("  WARN ", sym, ": ", fmt.Sprint("%v", v)[:120], "\n"))
					continue
				}
				data, ok := m["data"].([]interface{})
				if !ok {
					continue
				}
				for _, c := range data {
					row := c.([]interface{})
					closeP := toFloat(row[4])
					vol := toFloat(row[5])
					s.mu.Lock()
					s.pricesHist[sym] = append(s.pricesHist[sym], closeP)
					s.volHist[sym] = append(s.volHist[sym], vol)
					s.emaFast[sym] = ema(s.emaFast[sym], closeP, 9, s.hasFast[sym])
					s.hasFast[sym] = true
					s.emaSlow[sym] = ema(s.emaSlow[sym], closeP, 21, s.hasSlow[sym])
					s.hasSlow[sym] = true
					if s.hasFast[sym] && s.hasSlow[sym] {
						s.macdHist[sym] = append(s.macdHist[sym], s.emaFast[sym]-s.emaSlow[sym])
mh := s.macdHist[sym]
s.trim(&mh, 9)
s.macdHist[sym] = mh
					}
					s.mu.Unlock()
				}
				loaded++
			}
			if i+10 < len(symbols) {
				time.Sleep(4 * time.Second)
			}
			if (i/10)%10 == 0 {
				fmt.Print(fmt.Sprint("  loaded ", loaded, "/", len(symbols), "\n"))
			}
		}
	}
	s.HistoryLoaded = true
	fmt.Print(fmt.Sprint("History loaded once for ", loaded, " symbols from ", s.SourceName, ". Switching to pure WebSocket mode.\n"))
}

func tryBinance() bool {
resp, err := httpClient.Get("https://api.binance.com/api/v3/ping")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == 200
}

func tryBybit() bool {
	resp, err := httpClient.Get("https://api.bybit.com/v5/market/time")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == 200
}

func (s *State) switchExchange(name string) bool {
	for _, ex := range exchanges {
		if ex.Name == name {
			s.mu.Lock()
			s.ActiveExchange = ex
			s.SourceName = ex.Name
			s.HistoryLoaded = false
			s.mu.Unlock()
			fmt.Print(fmt.Sprint("Switched source to: ", s.SourceName, "\n"))
			return true
		}
	}
	return false
}

func fetchSymbols(s *State) []string {
	for {
		var symbols []string
		s.mu.RLock()
		src := s.SourceName
		rest := s.ActiveExchange.Rest
		s.mu.RUnlock()
		switch src {
		case "Bybit":
			v, err := getJSON(rest+"/v5/market/instruments-info?category=spot", nil)
			if err == nil {
				tmpM, ok := v.(map[string]interface{})
				if ok {
					result, ok := tmpM["result"].(map[string]interface{})
					if ok {
						list, ok := result["list"].([]interface{})
						if ok {
							for _, item := range list {
								m, ok := item.(map[string]interface{})
								if ok && m["status"] == "Trading" && m["quoteCoin"] == "USDT" {
									symbols = append(symbols, m["symbol"].(string))
								}
							}
						}
					}
				}
			}
		case "OKX":
			v, err := getJSON(rest+"/api/v5/public/instruments?instType=SPOT", nil)
			if err == nil {
				tmpD, ok := v.(map[string]interface{})
				if ok {
					arr, ok := tmpD["data"].([]interface{})
					if ok {
						for _, item := range arr {
							m, ok := item.(map[string]interface{})
							if ok && m["state"] == "live" && m["quoteCcy"] == "USDT" {
								symbols = append(symbols, m["symbol"].(string))
							}
						}
					}
				}
			}
		default:
			v, err := getJSON(rest+"/api/v3/exchangeInfo", map[string]string{"User-Agent": "Mozilla/5.0"})
			if err == nil {
				m, ok := v.(map[string]interface{})
				if ok {
					arr, ok := m["symbols"].([]interface{})
					if ok {
						for _, item := range arr {
							sym, ok := item.(map[string]interface{})
							if ok && sym["status"] == "TRADING" && sym["quoteAsset"] == "USDT" {
								symbols = append(symbols, sym["symbol"].(string))
							}
						}
					}
				}
			}
		}
		if len(symbols) > 0 {
			return symbols
		}
		fmt.Print("fetchSymbols failed, retrying in 10s...\n")
		time.Sleep(10 * time.Second)
	}
}

// ---------- Stdlib WebSocket ----------
func wsConnect(urlStr string, onConnect func(net.Conn), onMessage func(string), onClose func()) error {
	u, err := url.Parse(urlStr)
	if err != nil {
		return err
	}
	var conn net.Conn
	if u.Scheme == "wss" {
		conn, err = tls.Dial("tcp", u.Host, &tls.Config{})
	} else {
		conn, err = net.Dial("tcp", u.Host)
	}
	if err != nil {
		return err
	}
	key := make([]byte, 16)
	rand.Read(key)
	secKey := base64.StdEncoding.EncodeToString(key)
	req := fmt.Sprint("GET ", u.RequestURI(), " HTTP/1.1\r\nHost: ", u.Host, "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ", secKey, "\r\nSec-WebSocket-Version: 13\r\n\r\n")
	if _, err := conn.Write([]byte(req)); err != nil {
		conn.Close()
		return err
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		conn.Close()
		return err
	}
	if resp.StatusCode != 101 {
		conn.Close()
	return fmt.Errorf("bad status: %s", resp.Status)
	}
	if onConnect != nil {
		onConnect(conn)
	}
	go func() {
		defer conn.Close()
		defer onClose()
		for {
			conn.SetReadDeadline(time.Now().Add(60 * time.Second))
			var hdr [2]byte
			if _, err := io.ReadFull(reader, hdr[:]); err != nil {
				return
			}
			opcode := hdr[0] & 0x0f
			payloadLen := int(hdr[1] & 0x7f)
			if payloadLen == 126 {
				var ext [2]byte
				if _, err := io.ReadFull(reader, ext[:]); err != nil {
					return
				}
payloadLen = int(binary.BigEndian.Uint16(ext[:]))
			} else if payloadLen == 127 {
				var ext [8]byte
				if _, err := io.ReadFull(reader, ext[:]); err != nil {
					return
				}
	payloadLen = int(binary.BigEndian.Uint64(ext[:]))
			}
			payload := make([]byte, payloadLen)
			if payloadLen > 0 {
				if _, err := io.ReadFull(reader, payload); err != nil {
					return
				}
			}
			switch opcode {
			case 1, 2:
				onMessage(string(payload))
			case 9:
				frame := make([]byte, 2+len(payload))
				frame[0] = 0x8a
				frame[1] = byte(len(payload))
				copy(frame[2:], payload)
				conn.Write(frame)
			case 8:
				return
			}
		}
	}()
	return nil
}

delay := time.Second
for {
delay := time.Second
for {
	s.runWS()
	time.Sleep(delay)
	delay *= 2
	if delay > 30*time.Second {
		delay = 30 * time.Second
	}
}
time.Sleep(delay)
delay *= 2
if delay > 30*time.Second {
delay = 30 * time.Second
}
}

func (s *State) runWS(cfg Config, syms []string) {

func (s *State) runWS(cfg Config, syms []string) {
	for _, wsURL := range s.ActiveExchange.WS {
		fmt.Print(fmt.Sprint("Connecting WS: ", wsURL, "\n"))
		err := wsConnect(wsURL, func(conn net.Conn) {
			s.mu.Lock()
			s.wsConns = append(s.wsConns, conn)
			s.mu.Unlock()
			if s.SourceName == "Bybit" {
				args := make([]string, 0, len(syms))
				for _, sym := range syms {
					args = append(args, "tickers."+sym)
				}
				for i := 0; i < len(args); i += 100 {
					end := i + 100
					if end > len(args) {
						end = len(args)
					}
					payload, _ := json.Marshal(map[string]interface{}{"op": "subscribe", "args": args[i:end]})
					conn.Write(payload)
				}
			} else if s.SourceName == "OKX" {
				args := make([]map[string]string, 0, len(syms))
				for _, sym := range syms {
					osym := sym
					if strings.HasSuffix(sym, "USDT") {
						osym = strings.Replace(sym, "USDT", "-USDT", 1)
					}
					args = append(args, map[string]string{"channel": "tickers", "instId": osym})
				}
				for i := 0; i < len(args); i += 100 {
					end := i + 100
					if end > len(args) {
						end = len(args)
					}
					payload, _ := json.Marshal(map[string]interface{}{"op": "subscribe", "args": args[i:end]})
					conn.Write(payload)
				}
			}
		}, func(msg string) {
			var data interface{}
			if err := json.NewDecoder(strings.NewReader(msg)).Decode(&data); err != nil {
				return
			}
			src := s.SourceName
			if src == "Binance" {
				arr, ok := data.([]interface{})
				if ok {
					for _, item := range arr {
						d, ok := item.(map[string]interface{})
						if ok {
							handleBinance(s, d)
						}
					}
				} else {
					d, ok := data.(map[string]interface{})
					if ok {
						if d["e"] == "24hrTicker" {
							handleBinance(s, d)
						}
					}
				}
			} else if src == "Bybit" {
				m, ok := data.(map[string]interface{})
				if ok {
					d, ok := m["data"].(map[string]interface{})
					if ok {
						handleBybit(s, d)
					} else {
						arr, ok := m["data"].([]interface{})
						if ok {
							for _, item := range arr {
								d, ok := item.(map[string]interface{})
								if ok {
									handleBybit(s, d)
								}
							}
						}
					}
				}
			} else if src == "OKX" {
				m, ok := data.(map[string]interface{})
				if ok {
					d, ok := m["data"].(map[string]interface{})
					if ok {
						handleOKX(s, d)
					} else {
						arr, ok := m["data"].([]interface{})
						if ok {
							for _, item := range arr {
								d, ok := item.(map[string]interface{})
								if ok {
									handleOKX(s, d)
								}
							}
						}
					}
				}
			}
			go s.analyze(cfg, cfg.RVOLMultiplier)
		}, func() {
			fmt.Print("WS closed, reconnecting...\n")
		})
		if err != nil {
			fmt.Print(fmt.Sprint("WS connect error: ", err, "\n"))
			time.Sleep(5 * time.Second)
			continue
		}
		for s.HistoryLoaded {
			time.Sleep(30 * time.Second)
		}
	}
}

// ---------- Main ----------
func main() {
	cfg := defaults
	if data, err := os.ReadFile("settings.json"); err == nil {
		json.NewDecoder(strings.NewReader(string(data))).Decode(&cfg)
	}
	s := newState()
	if tryBinance() {
		s.switchExchange("Binance")
	} else if tryBybit() {
		fmt.Print("Binance unreachable, trying Bybit...\n")
		s.switchExchange("Bybit")
	} else {
		fmt.Print("Binance and Bybit unreachable, trying OKX...\n")
		s.switchExchange("OKX")
	}
	syms := fetchSymbols(s)
	fmt.Print(fmt.Sprint("Loaded ", len(syms), " symbols from ", s.SourceName, "\n"))
	go loadHistoryOnce(s, syms, cfg)
	delay := time.Second
for {
	s.runWS(cfg, syms)
	time.Sleep(delay)
	delay *= 2
	if delay > 30*time.Second {
		delay = 30 * time.Second
	}
}
}
