Build two parallel AI recommendation layers into this Go scalper scanner (main.go) and add them as columns in the opportunities table.

CONTEXT
- Server receives ticks from Binance and OKX, computes indicators (RSI, RVOL, Volume, MACD, Price Change) on a chosen timeframe, pushes results via WebSocket to the mobile app.
- Filters decide which coins appear in the table. Max 10 coins pass.
- I am a scalper: target is a 1-3 hour move, not a weeks-long trend. Small timeframe is the base signal.

LAYER 1 — GEMINI
- Read API key from environment variable GEMINI_API_KEY loaded from a .env file. Never hardcode.
- Model: gemini-3.5-flash-lite via Google AI Studio API.
- When coins pass filters, send Gemini per batch: symbol, last 4-5 candles on the filter timeframe (open, high, low, close, volume), computed indicators, timeframe name.
- Ask Gemini to compare the batch and rank which coin has the strongest near-term bullish signal, returning a confidence score 0-100 per coin.
- Require strict JSON output: symbol, confidence (number), reason (short string).
- For any coin younger than 7 days (memecoin), mark its Gemini result as "unreliable" and do not surface it as a recommendation.

LAYER 2 — TIME SERIES (LSTM or Prophet)
- Train on historical price, volume, and indicator data stored in the database.
- Forecast on the same filter timeframe using the last 4-5 candles.
- Return a confidence score 0-100 per coin computed from actual data, not language.

INTEGRATION
- Call both layers concurrently using goroutines on every filter pass.
- Merge results and add two columns to the opportunities table after the existing money-in column: "Gemini" (confidence) and "LSTM/Prophet" (confidence).
- Push updates through the existing filters WebSocket in real time.
- If the Gemini call fails or exceeds timeout, show "unavailable" in its column and keep the rest of the system running.
- Both columns must display even when one layer has no data yet.
