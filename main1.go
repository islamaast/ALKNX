package main

import (
	"sync"
	"time"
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
	MinChangePercent   float64            `json:"min_change_percent"`
	SoundAlert         bool               `json:"sound_alert"`
	MoneyInThreshold   float64            `json:"money_in_threshold"`
	MinFreeDiskPercent float64            `json:"min_free_disk_percent"`
	AuthUsername       string             `json:"auth_username"`
	AuthPassword       string             `json:"auth_password"`
	AuthEnabled        bool               `json:"auth_enabled"`
	Layer1RetentionDays int              `json:"layer1_retention_days"`
	Layer2RetentionDays int              `json:"layer2_retention_days"`
	MACDFast           int                `json:"macd_fast"`
	MACDSlow           int                `json:"macd_slow"`
	MACDSignal         int                `json:"macd_signal"`
}

var defaults = Settings{
	VolumeFilterEnabled: true,
	VolumeMin:           1000000,
	RSIFilterEnabled:    true,
	RVOLFilterEnabled:   true,
	RVOLMultiplier:      20.0,
	RVOLByTimeframe: map[string]float64{
		"1m": 20.0, "3m": 20.0, "5m": 2.5, "15m": 1.5,
		"30m": 1.0, "1h": 1.0, "2h": 1.0, "4h": 1.0,
		"okx": 2.5, "bybit": 2.5,
	},
	Timeframe:           "3m",
	MinUpBuckets:        3,
	RSIMin:              30,
	RSIMax:              75,
	MinChangePercent:    2.0,
	SoundAlert:          true,
	MoneyInThreshold:    50000,
	MinFreeDiskPercent:  20,
	AuthUsername:        "admin",
	AuthPassword:        "admin",
	AuthEnabled:         true,
	Layer1RetentionDays: 90,
	Layer2RetentionDays: 90,
	MACDFast:            12,
	MACDSlow:            26,
	MACDSignal:          9,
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
	mu             sync.RWMutex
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
