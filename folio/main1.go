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
	// Auth: first login requires username+password; after that device cache allows default entry
	AuthUsername string `json:"auth_username"`
	AuthPassword string `json:"auth_password"`
	AuthEnabled  bool   `json:"auth_enabled"`
	// Layer retention: layer1 (buckets) 3 months, layer2 (slices) 3 months, layer3 (sessions) never
	Layer1RetentionDays int `json:"layer1_retention_days"`
	Layer2RetentionDays int `json:"layer2_retention_days"`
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
	Timeframe:           "3m",
	MinUpBuckets:        3,
	RSIMin:              30,
	RSIMax:              75,
	SoundAlert:          true,
	MoneyInThreshold:    50000,
	MinFreeDiskPercent:  20,
	AuthUsername:        "admin",
	AuthPassword:        "admin",
	AuthEnabled:         true,
	Layer1RetentionDays: 90,
	Layer2RetentionDays: 90,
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

	// FIX 5: failover Binance -> OKX -> Bybit, Binance always preferred.
	// Binance has its own entry; OKX and Bybit each have separate entries with their own criteria.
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
	// Layer 2: per symbol, per 30-min slice index
	sliceBuckets = map[string]map[int]int{} 
	sliceOpen    = map[string]map[int]float64{} 
	sliceLow     = map[string]map[int]float64{} 
	sliceHigh    = map[string]map[int]float64{} 
	sliceVol     = map[string]map[int]float64{} 
	// Layer 3: per symbol, per session (never deleted)
	sessOpen       = map[string]map[string]float64{} 
	sessHigh       = map[string]map[string]float64{} 
	sessHighTime   = map[string]map[string]int64{} 
	sessLow        = map[string]map[string]float64{} 
	sessLowTime    = map[string]map[string]int64{} 
	sessClose      = map[string]map[string]float64{} 
	sessVol        = map[string]map[string]float64{} 
	sessPeakBucket = map[string]map[string]int64{} 
	sessPeakVol    = map[string]map[string]float64{} 
	mu             sync.RW Mutex 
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
