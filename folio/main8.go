      switch v := data.(type) {
        case map[string]interface{}:
            if ex.kind == "okx" {
                if d, ok := v["data"].([]interface{}]); ok {
                    for _, item := range d {
                        b, _ := json.Marshal(item)
                        var t okxTicker
                        if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.InstId != "" {
                            handleOKX(t)
                        }
                    }
                }
            } else if ex.kind == "bybit" {
                if d, ok := v["data"].(map[string]interface{}]); ok {
                    b, _ := json.Marshal(d)
                    var t bybitTicker
                    if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.Symbol != "" {
                        handleBybit(t)
                    }
                }
            } else {
                b, _ := json.Marshal(v)
                var t miniTicker
                if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.Symbol != "" {
                    handle(t)
                }
            }
        case []interface{}]:
            for _, item := range v {
                b, _ := json.Marshal(item)
                var t miniTicker
                if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.Symbol != "" {
                    handle(t)
                }
            }
        }
        analyze()
        printSessionRanking()
        time.Sleep(5 * time.Second)
    }
    return nil
}

func testBinance() bool {
    u, _ := url.Parse(exchanges[0].url)
    c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
    if err != nil {
        return false
    }
    c.Close()
    return true
}

func main() {
    loadSettings()
    go loadHistory()
    go cleanupLoop(nil)

    idx := 0
    for {
        if idx >= len(exchanges) {
            idx = 0
        }
        ex := exchanges[idx]
        stop := make(chan struct{})

        if ex.kind != "binance" {
            go func() {
                ticker := time.NewTicker(60 * time.Second)
                defer ticker.Stop()
                for {
                    select {
                    case <-ticker.C:
                        if testBinance() {
                            fmt.Print("Binance is back online, switching back...\n")
                            close(stop)
                            return
                        }
                    case <-stop:
                        return
                    }
                }
            }()
        }

        err := runConn(ex, stop)
        if err != nil {
            fmt.Print("Connection error on ", ex.name, ": ", err, "\n")
        }
        idx++
    }
}

