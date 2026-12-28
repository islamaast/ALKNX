package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"github.com/gorilla/websocket"
)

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
		var data interface{} 
		if json.NewDecoder(bytes.NewReader(msg)).Decode(&data) != nil {
			continue
		}
		switch v := data.(type) {
		case map[string]interface{}:
			if ex.kind == "okx" {
				if d, ok := v["data"].([]interface{}) {
					for _, item := range d {
						b, _ := json.Marshal(item)
						var t okxTicker
						if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.InstId != "" {
							handleOKX(t)
						}
					}
				}
			} else if ex.kind == "bybit" {
				if d, ok := v["data"].(map[string]interface{}) {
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
		case []interface{}:
			for _, item := range v {
				b, _ := json.Marshal(item)
				var t miniTicker
				if json.NewDecoder(bytes.NewReader(b)).Decode(&t) == nil && t.Symbol != "" {
					handle(t)
				}
			}
		}
		// analyze() removed: it now runs on its own 30s timer in main5.go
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
