#!/usr/bin/env python3
"""Prophet forecasting for ALKNX 30-minute candles.
Called from Go with JSON on stdin, returns JSON forecast on stdout.

Input JSON:
  {
    "symbol": "BTCUSDT",
    "candles": [          # oldest first
      {"ts": "2026-12-29T10:00:00Z", "open": 1.0, "high": 1.1, "low": 0.9, "close": 1.05, "volume": 1000.0},
      ...
    ],
    "horizons_hours": [6, 24, 168, 720, 2160]   # 6h, 1d, 1w, 1m, 3m
  }

Output JSON:
  {
    "symbol": "BTCUSDT",
    "forecasts": [
      {"horizon_hours": 6, "predicted": 1.12, "lower": 1.05, "upper": 1.19, "direction": "up"},
      ...
    ],
    "model_info": {"n_candles": 200, "trained": true}
  }
"""

import json
import sys
import math

try:
    from prophet import Prophet
    import pandas as pd
except ImportError:
    print(json.dumps({"error": "prophet or pandas not installed. Run: pip install prophet pandas"}))
    sys.exit(1)


def main():
    raw = sys.stdin.read()
    if not raw.strip():
        print(json.dumps({"error": "no input on stdin"}))
        sys.exit(1)

    data = json.loads(raw)
    symbol = data.get("symbol", "UNKNOWN")
    candles = data.get("candles", [])
    horizons = data.get("horizons_hours", [6, 24, 168, 720, 2160])

    if len(candles) < 30:
        print(json.dumps({"symbol": symbol, "error": "need at least 30 candles", "n_candles": len(candles)}))
        sys.exit(0)

    # Build dataframe: ds = timestamp, y = close price
    rows = []
    for c in candles:
        rows.append({"ds": c["ts"], "y": float(c["close"])})
    df = pd.DataFrame(rows)
    df["ds"] = pd.to_datetime(df["ds"], utc=True)
    df = df.drop_duplicates(subset="ds").sort_values("ds").reset_index(drop=True)

    # Prophet with daily seasonality (30-min data has intraday patterns)
    model = Prophet(
        daily_seasonality=True,
        weekly_seasonality=True,
        yearly_seasonality=False,
        changepoint_prior_scale=0.05,
        interval_width=0.8,
    )
    model.fit(df)

    last_ts = df["ds"].iloc[-1]
    forecasts = []
    for h in horizons:
        future_ts = last_ts + pd.Timedelta(hours=h)
        fut = pd.DataFrame({"ds": [future_ts]})
        pred = model.predict(fut)
        yhat = float(pred["yhat"].iloc[0])
        lo = float(pred["yhat_lower"].iloc[0])
        hi = float(pred["yhat_upper"].iloc[0])
        last_close = float(df["y"].iloc[-1])
        direction = "up" if yhat > last_close else ("down" if yhat < last_close else "flat")
        # confidence: how far the prediction is from last close relative to the band width
        band_width = hi - lo
        if band_width > 0:
            conf = min(100.0, abs(yhat - last_close) / band_width * 50.0)
        else:
            conf = 0.0
        forecasts.append({
            "horizon_hours": h,
            "predicted": round(yhat, 8),
            "lower": round(lo, 8),
            "upper": round(hi, 8),
            "direction": direction,
            "confidence": round(conf, 2),
        })

    out = {
        "symbol": symbol,
        "forecasts": forecasts,
        "model_info": {"n_candles": len(df), "trained": True},
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
