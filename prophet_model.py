#!/usr/bin/env python3
"""Prophet-based forecasting model for ALKNX.
Called from Go via subprocess. Reads JSON from stdin, writes JSON to stdout.

Input JSON:
  {
    "symbol": "BTCUSDT",
    "timestamps": [1700000000, ...],   # unix seconds
    "closes":    [42000.0, ...],
    "horizon_bars": 12                 # candles ahead to forecast
  }

Output JSON:
  {
    "symbol": "BTCUSDT",
    "direction": "up" | "down" | "flat",
    "predicted_close": 42150.0,
    "expected_rise_pct": 0.36,
    "confidence": 72.5,
    "lower": 41800.0,
    "upper": 42500.0,
    "model": "prophet"
  }
"""

import sys
import json


def main():
    try:
        raw = sys.stdin.read()
        data = json.loads(raw)
    except Exception as e:
        print(json.dumps({"error": f"bad input: {e}", "model": "prophet"}))
        return

    symbol = data.get("symbol", "?")
    ts = data.get("timestamps", [])
    closes = data.get("closes", [])
    horizon = int(data.get("horizon_bars", 12))

    if len(closes) < 30 or len(ts) != len(closes):
        print(json.dumps({"symbol": symbol, "direction": "no data", "model": "prophet", "confidence": 0}))
        return

    try:
        from prophet import Prophet
        import pandas as pd
    except ImportError:
        print(json.dumps({"symbol": symbol, "direction": "no data", "model": "prophet", "confidence": 0, "error": "prophet not installed"}))
        return

    df = pd.DataFrame({"ds": pd.to_datetime(ts, unit="s"), "y": closes})

    model = Prophet(
        daily_seasonality=True,
        weekly_seasonality=True,
        yearly_seasonality=False,
        changepoint_prior_scale=0.05,
        interval_width=0.8,
    )
    model.fit(df)

    future = model.make_future_dataframe(periods=horizon, freq="30min", include_history=False)
    forecast = model.predict(future)

    row = forecast.iloc[-1]
    pred = float(row["yhat"])
    lower = float(row["yhat_lower"])
    upper = float(row["yhat_upper"])
    last = float(closes[-1])

    rise_pct = (pred - last) / last * 100 if last > 0 else 0.0
    if rise_pct > 0.05:
        direction = "up"
    elif rise_pct < -0.05:
        direction = "down"
    else:
        direction = "flat"

    # confidence: how far pred is from last relative to the band width
    band = max(upper - lower, 1e-9)
    conf = min(abs(pred - last) / band * 100, 100.0)

    print(json.dumps({
        "symbol": symbol,
        "direction": direction,
        "predicted_close": round(pred, 6),
        "expected_rise_pct": round(rise_pct, 4),
        "confidence": round(conf, 2),
        "lower": round(lower, 6),
        "upper": round(upper, 6),
        "model": "prophet",
    }))


if __name__ == "__main__":
    main()
