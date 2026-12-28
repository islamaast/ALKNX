package main

import (
	"net/url"

	"github.com/gorilla/websocket"
)

func testBinance() bool {
	u, _ := url.Parse(exchanges[0].url)
	c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		return false
	}
	c.Close()
	return true
}
