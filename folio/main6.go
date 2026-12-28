package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

func runConn(ex exchange, stop chan struct{}) error {
	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	conn, _, err := dialer.Dial(ex.url, nil)
	if err != nil {
		return err
	}
	defer conn.Close()

	fmt.Print("Connected to ", ex.name, "\n")

	go func() {
		ticker := time.NewTicker(maxConnLifetime)
		defer ticker.Stop()
		select {
		case <-ticker.C:
			fmt.Print(ex.name, " max lifetime reached, reconnecting...\n")
			close(stop)
		case <-stop:
			return
		}
	}()

	conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	go func() {
		ping := time.NewTicker(20 * time.Second)
		defer ping.Stop()
		for {
			select {
			case <-ping.C:
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					close(stop)
					return
				}
			case <-stop:
				return
			}
		}
	}()

	for {
		select {
		case <-stop:
			return nil
		default:
		}
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var tickers []miniTicker
		if err := json.NewDecoder(strings.NewReader(string(msg))).Decode(&tickers); err != nil {
			continue
		}
		for _, t := range tickers {
			if strings.HasSuffix(t.Symbol, "USDT") {
				handle(t)
			}
		}
		if historyReady {
			analyze()
		}
	}
}
