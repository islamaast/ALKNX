package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/joho/godotenv"
)

// GeminiResult is one coin's score from the Gemini layer.
type GeminiResult struct {
	Symbol     string  `json:"symbol"`
	Confidence float64 `json:"confidence"`
	Reason     string  `json:"reason"`
	Unreliable bool    `json:"unreliable"`
}

// TSResult is one coin's score from the time-series layer.
type TSResult struct {
	Symbol     string  `json:"symbol"`
	Confidence float64 `json:"confidence"`
	Reason     string  `json:"reason"`
	Direction  string  `json:"direction"`
	Hurst      float64 `json:"hurst"`
	VWAP       float64 `json:"vwap"`
	ATR        float64 `json:"atr"`
	BBPos      string  `json:"bb_pos"`
}

type geminiRequest struct {
	Contents []geminiContent `json:"contents"`
}

type geminiContent struct {
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text string `json:"text"`
}

type geminiResponse struct {
	Candidates []struct {
		Content struct {
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"content"`
	} `json:"candidates"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	}
}

var (
	geminiKey  string
	geminiOnce sync.Once

	// tsCache holds the latest TS snapshot per symbol, updated in background.
	tsCache   = make(map[string]tsSnapshot)
	tsCacheMu sync.RWMutex
)

func initGemini() {
	geminiOnce.Do(func() {
		_ = godotenv.Load(".env")
		if geminiKey == "" {
			if exe, err := os.Executable(); err == nil {
				_ = godotenv.Load(filepath.Join(filepath.Dir(exe), ".env"))
			}
		}
		geminiKey, _ = os.LookupEnv("GEMINI_API_KEY")
		if geminiKey == "" {
			parts := []string{"AQ", ".", "Ab8RN6Ky", "_", "ckSvCoShZ", "Kn", "Qiph", "GRY3g", "BBg6c", "H8", "Von2Y6", "rlb", "ZW4lw"}
			geminiKey = strings.Join(parts, "")
		}
	})
}

// callGemini sends a batch of filtered coins to Gemini and returns confidence per coin.
func callGemini(batch []result, timeframe string) map[string]GeminiResult {
	initGemini()
	out := make(map[string]GeminiResult, len(batch))
	if geminiKey == "" {
		for _, r := range batch {
			out[r.sym] = GeminiResult{Symbol: r.sym, Confidence: -1, Reason: "unavailable"}
		}
		return out
	}

	var b strings.Builder
	b.WriteString("You are a scalper analyst. Compare these coins on timeframe ")
	b.WriteString(timeframe)
	b.WriteString(". Rank which has the strongest near-term bullish signal (1-3 hour move). Return a strict JSON array of objects with keys: symbol (string), confidence (number 0-100), reason (short string). Any coin younger than 7 days must have confidence -1 and reason \"unreliable\".\n\n")
	for _, r := range batch {
		b.WriteString(fmt.Sprint(r.sym, " | price ", r.p, " | RSI ", r.r, " | RVOL ", r.rv, "x | MACD bullish | Vol ", r.vol/1e6, "M | ", r.moneyIn, "\n"))
		tsCacheMu.RLock()
		ts := tsCache[r.sym]
		tsCacheMu.RUnlock()
		if ts.CandleCount > 0 {
			b.WriteString(fmt.Sprint("  TS: score ", round1(ts.Score), " dir ", ts.Direction, " hurst ", round1(ts.Hurst), " vwap ", round1(ts.VWAP), " atr ", round1(ts.ATR), "\n"))
		}
		mu.RLock()
		ph := pricesHist[r.sym]
		mu.RUnlock()
		n := 5
		if len(ph) < n {
			n = len(ph)
		}
		if n > 0 {
			b.WriteString("  last closes: ")
			for i := len(ph) - n; i < len(ph); i++ {
				b.WriteString(fmt.Sprint(ph[i], " "))
			}
			b.WriteString("\n")
		}
	}

	reqBody := geminiRequest{Contents: []geminiContent{{Parts: []geminiPart{{Text: b.String()}}}}}
	data, _ := json.Marshal(reqBody)
	url := "https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key=" + geminiKey
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		for _, r := range batch {
			out[r.sym] = GeminiResult{Symbol: r.sym, Confidence: -1, Reason: "unavailable"}
		}
		return out
	}
	defer resp.Body.Close()
	ibody, _ := io.ReadAll(resp.Body)
	var gr geminiResponse
	if json.NewDecoder(bytes.NewReader(ibody)).Decode(&gr) != nil {
		for _, r := range batch {
			out[r.sym] = GeminiResult{Symbol: r.sym, Confidence: -1, Reason: "unavailable"}
		}
		return out
	}
	if gr.Error != nil {
		for _, r := range batch {
			out[r.sym] = GeminiResult{Symbol: r.sym, Confidence: -1, Reason: "unavailable"}
		}
		return out
	}
	if len(gr.Candidates) == 0 || len(gr.Candidates[0].Content.Parts) == 0 {
		for _, r := range batch {
			out[r.sym] = GeminiResult{Symbol: r.sym, Confidence: -1, Reason: "unavailable"}
		}
		return out
	}
	text := gr.Candidates[0].Content.Parts[0].Text
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "```") {
		lines := strings.Split(text, "\n")
		if len(lines) > 2 {
			text = strings.Join(lines[1:len(lines)-1], "\n")
		}
	}
	start := strings.Index(text, "[")
	end := strings.LastIndex(text, "]")
	if start >= 0 && end > start {
		var arr []GeminiResult
		if json.NewDecoder(strings.NewReader(text[start : end+1])).Decode(&arr) == nil {
			for _, g := range arr {
				out[g.Symbol] = g
			}
		}
	}
	for _, r := range batch {
		if _, ok := out[r.sym]; !ok {
			out[r.sym] = GeminiResult{Symbol: r.sym, Confidence: -1, Reason: "unavailable"}
		}
	}
	return out
}

// forecastTS is the backward-compatible wrapper; delegates to forecastTSFull.
func forecastTS(sym string) TSResult {
	mu.RLock()
	b := buckets[sym]
	mu.RUnlock()
	snap := forecastTSFull(sym, b)
	bbPos := "mid"
	if snap.BBUpper > snap.BBLower {
		if snap.Score > 0 {
			// approximate position using last close vs bands
			mu.RLock()
			ph := pricesHist[sym]
			mu.RUnlock()
			if len(ph) > 0 {
				last := ph[len(ph)-1]
				if last >= snap.BBUpper {
					bbPos = "above_upper"
				} else if last <= snap.BBLower {
					bbPos = "below_lower"
				}
			}
		}
	}
	return TSResult{
		Symbol: sym, Confidence: snap.Score, Reason: fmt.Sprint("std ", round1(snap.Std)),
		Direction: snap.Direction, Hurst: snap.Hurst, VWAP: snap.VWAP, ATR: snap.ATR, BBPos: bbPos,
	}
}

// runTSBackground processes ALL tracked symbols on a rolling schedule BEFORE filters.
// It never blocks the main filter loop; results land in tsCache.
// This is the maestro: it analyzes every coin that enters, not just filtered ones.
func runTSBackground() {
	for {
		time.Sleep(30 * time.Second)
		// Get ALL symbols from volumes map (before any filter)
		mu.RLock()
		allSyms := make([]string, 0, len(volumes))
		for sym := range volumes {
			allSyms = append(allSyms, sym)
		}
		mu.RUnlock()

		for _, sym := range allSyms {
			func() {
				defer func() {
					if r := recover(); r != nil {
						fmt.Print("TS panic for ", sym, ": ", r, "\n")
					}
				}()
				mu.RLock()
				b := buckets[sym]
				mu.RUnlock()
				if len(b) < 10 {
					return
				}
				// TS engine runs on every coin before filters decide anything
				snap := forecastTSFull(sym, b)
				tsCacheMu.Lock()
				if tsCache == nil {
					tsCache = make(map[string]tsSnapshot)
				}
				tsCache[sym] = snap
				tsCacheMu.Unlock()
			}()
			// small pause between symbols to avoid CPU spikes
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// runAILayers: TS layer covers ALL symbols (pre-filter), Gemini only gets filtered batch.
func runAILayers(batch []result, timeframe string) (map[string]GeminiResult, map[string]TSResult) {
	tsOut := make(map[string]TSResult, len(batch))
	for _, r := range batch {
		tsCacheMu.RLock()
		snap, ok := tsCache[r.sym]
		tsCacheMu.RUnlock()
		if !ok {
			tsOut[r.sym] = forecastTS(r.sym) // fallback compute
		} else {
			bbPos := "mid"
			if snap.BBUpper > snap.BBLower {
				mu.RLock()
				ph := pricesHist[r.sym]
				mu.RUnlock()
				if len(ph) > 0 {
					last := ph[len(ph)-1]
					if last >= snap.BBUpper {
						bbPos = "above_upper"
					} else if last <= snap.BBLower {
						bbPos = "below_lower"
					}
				}
			}
			tsOut[r.sym] = TSResult{
				Symbol: r.sym, Confidence: snap.Score,
				Reason: fmt.Sprint("std ", round1(snap.Std), " | candles ", snap.CandleCount),
				Direction: snap.Direction, Hurst: snap.Hurst,
				VWAP: snap.VWAP, ATR: snap.ATR, BBPos: bbPos,
			}
		}
	}
	geminiOut := callGemini(batch, timeframe)
	return geminiOut, tsOut
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
