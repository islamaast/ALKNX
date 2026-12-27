
func toOKXInst(sym string) string {
	if strings.HasSuffix(sym, "USDT") && len(sym) > 4 {
		return sym[:len(sym)-4] + "-USDT"
	}
	return sym
}

func loadBinanceSymbols() {
	resp, err := http.Get("https://api.binance.com/api/v3/exchangeInfo")
	if err != nil {
		fmt.Print("Failed to fetch Binance symbols: ", err, "\n")
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var info struct {
		Symbols []struct {
			Symbol               string `json:"symbol"`
			Status               string `json:"status"`
			QuoteAsset           string `json:"quoteAsset"`
			IsSpotTradingAllowed bool   `json:"isSpotTradingAllowed"`
		} `json:"symbols"`
	}
	json.NewDecoder(bytes.NewReader(b)).Decode(&info)
	symbols := []string{})
	for _, s := range info.Symbols {
		if s.Status == "TRADING" && s.QuoteAsset == "USDT" && s.IsSpotTradingAllowed {
			symbols = append(symbols, s.Symbol)
		}
	}
	binanceSymbols = symbols
}

func loadOKXSymbols() {
	resp, err := http.Get("https://www.okx.com/api/v5/public/instruments?instType=SPOT")
	if err != nil {
		fmt.Print("Failed to fetch OKX symbols: ", err, "\n")
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var info struct {
		Data []struct {
			InstId string `json:"instId"`
			State  string `json:"state"`
		} `json:"data"`
	}
	json.NewDecoder(bytes.NewReader(b)).Decode(&info)
	symbols := []string{})
	for _, s := range info.Data {
		if s.State == "live" && strings.HasSuffix(s.InstId, "-USDT") {
			symbols = append(symbols, s.InstId)
		}
	}
	okxSymbols = symbols
}

func loadBybitSymbols() {
	resp, err := http.Get("https://api.bybit.com/v5/market/instruments-info?category=spot")
	if err != nil {
		fmt.Print("Failed to fetch Bybit symbols: ", err, "\n")
		return
	
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var info struct {
		Result struct {
			List []struct {
				Symbol string `json:"symbol"`
				Status string `json:"status"`
			} `json:"list"`
		} `json:"result"`
	}
	json.NewDecoder(bytes.NewReader(b)).Decode(&info)
	symbols := []string{})
	for _, s := range info.Result.List {
		if s.Status == "Trading" && strings.HasSuffix(s.Symbol, "USDT") {
			symbols = append(symbols, s.Symbol)
		}
	}
	bybitSymbols = symbols
}

func loadHistory() {
	fmt.Print("Loading historical candles...\n")
	loadBinanceSymbols()
	loadOKXSymbols()
	loadBybitSymbols()
	fmt.Print("Symbol lists: Binance=", len(binanceSymbols), " OKX=", len(okxSymbols), " Bybit=", len(bybitSymbols), "\n")

	sem := make(chan struct{}, 25)
	var wg sync.WaitGroup
	var loaded int64
	total := len(binanceSymbols)

	for _, sym := range binanceSymbols {
		wg.Add(1)
		go func(sym string) {
            defer wg.Done()
            sem <- struct{}{})
            defer func() { <-sem }()

            u := fmt.Sprint("https://api.binance.com/api/v3/klines?symbol=", sym, "&interval=", cfg.Timeframe, "&limit=50")
            r, err := http.Get(u)
            if err != nil {
                return
            }
            if r.StatusCode == 429 {
                r.Body.Close()
