      time.Sleep(2 * time.Second)
                r, err = http.Get(u)
                if err != nil {
                    return
                }
            }
            b, _ := io.ReadAll(r.Body)
            r.Body.Close()
            var klines [][]interface{}]
            json.NewDecoder(bytes.NewReader(b)).Decode(&klines)
            mu.Lock()
            for _, c := range klines {
                closePrice, _ := parseFloat(fmt.Sprint(c[4]))
                vol, _ := parseFloat(fmt.Sprint(c[5]))
                pricesHist[sym] = append(pricesHist[sym], closePrice)
                volHist[sym] = append(volHist[sym], vol)
                emaFast[sym] = ema(emaFast[sym], closePrice, 9)
                emaSlow[sym] = ema(emaSlow[sym], closePrice, 21)
                if emaFast[sym] != 0 && emaSlow[sym] != 0 {
                    macdHist[sym] = append(macdHist[sym], emaFast[sym]-emaSlow[sym])
                }
            }
            mu.Unlock()
            n := atomic.AddInt64(&loaded, 1)
            if n%50 == 0 {
                fmt.Print("  loaded ", n, "/", total, "\n")
            }
        }(sym)
    }
    wg.Wait()
    fmt.Print("History loaded for ", atomic.LoadInt64(&loaded), " symbols\n")
}

func subscribe(conn *websocket.Conn, ex exchange) {
	if ex.kind == "okx" {
		args := make([]map[string]string, 0, len(okxSymbols))
		for _, s := range okxSymbols {
            args = append(args, map[string]string{"channel": "tickers", "instId": s})
        }
        sub := map[string]interface{}{"op": "subscribe", "args": args}
        b, _ := json.Marshal(sub)
        conn.WriteMessage(websocket.TextMessage, b)
    } else if ex.kind == "bybit" {
        args := make([]string, 0, len(bybitSymbols))
        for _, s := range bybitSymbols {
            args = append(args, "tickers."+s)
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
        var data interface{}]
        if json.NewDecoder(bytes.NewReader(msg)).Decode(&data) != nil {
            continue
        }
