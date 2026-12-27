# Execution Prompt — Gemini + LSTM/Prophet Integration (Parallel)

Paste this prompt into your coding session on this repo:

---

## Context
A Binance scalper scanner written in Go (main.go). The server receives ticks from Binance and OKX, computes indicators (RSI, RVOL, Volume, MACD, Price Change) on chosen timeframes, and pushes results via WebSocket to the mobile app. Filters determine which coins appear in the table.

## Task — Two Layers in Parallel from the Server

### 1) Gemini Layer (Gemini API)
- API key from environment variable GEMINI_API_KEY (from a .env file) — never hardcode it.
- Use model gemini-2.5-flash via Google AI Studio API.
- When up to 10 coins pass the filters, send Gemini: symbol, last 4-5 candles on the filter timeframe (open, close, high, low, volume), computed indicators, and the timeframe used.
- Prompt asks: compare the coins and return which has the strongest near-term bullish signal, with a confidence score 0-100 per coin.
- Output as strict JSON (schema): coin name + confidence score + short reason.
- Ignore Gemini's recommendation for any coin younger than one week (memecoin) — mark it "unreliable".

### 2) LSTM / Prophet Layer (Time Series)
- A time-series forecasting model trained on price, volume, and indicator history from the database.
- Forecasts on the same filter timeframe — last 4-5 candles.
- Returns a confidence score 0-100 per coin computed from actual data.

### 3) UI Integration
- The server calls both layers in parallel (goroutines) and merges results.
- Add two columns to the opportunities table after the money-in column: "Gemini Recommendation" (confidence) and "LSTM/Prophet Recommendation" (confidence).
- Live updates through the same filters WebSocket.
- If the Gemini call fails or times out, show "unavailable" in that column without stopping the rest of the system.

## Notes
You are a scalper — the target is a short-term move within one to three hours, not a weeks-long trend. Do not send larger timeframes as the base; the small timeframe is the base, with an optional larger timeframe added only as extra context.

## Gemini API Key
- Direct URL: https://aistudio.google.com/apikey
- Sign in with Google account
- Click Create API Key, name it, choose project
- Copy the key and save it in a .env file — this is what gets wired into server settings