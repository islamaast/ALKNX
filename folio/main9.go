func saveBucket(sym string, bk int64, price, high, vol float64) {
	mu.Lock()
	defer mu.Unlock()

	buckets[sym] = append(buckets[sym], [4]float64{float64(bk), price, high, vol})
	trim(&buckets[sym], 500)

	pricesHist[sym] = append(pricesHist[sym], price)
	trim(&pricesHist[sym], 200)

	volHist[sym] = append(volHist[sym], vol)
	trim(&volHist[sym], 200)

	emaFast[sym] = ema(emaFast[sym], price, 9)
	emaSlow[sym] = ema(emaSlow[sym], price, 21)

	// Layer 2: 30-min slice
	si := sliceIndex(bk * bucketSec)
	ensureSliceMaps(sym)
	if _, ok := sliceOpen[sym][si]; !ok {
		sliceOpen[sym][si] = price
		sliceLow[sym][si] = price
		sliceHigh[sym][si] = high
		sliceVol[sym][si] = 0
		sliceBuckets[sym][si] = 0
	}
	if price < sliceLow[sym][si] {
		sliceLow[sym][si] = price
	}
	if high > sliceHigh[sym][si] {
		sliceHigh[sym][si] = high
	}
	sliceVol[sym][si] += vol
	sliceBuckets[sym][si]++

	// Layer 3: session (never deleted)
	ts := bk * bucketSec
	sn := sessionName(ts)
	ensureSessionMaps(sym)
	if _, ok := sessOpen[sym][sn]; !ok {
		sessOpen[sym][sn] = price
		sessLow[sym][sn] = price
		sessLowTime[sym][sn] = ts
		sessHigh[sym][sn] = high
		sessHighTime[sym][sn] = ts
		sessClose[sym][sn] = price
		sessVol[sym][sn] = 0
		sessPeakBucket[sym][sn] = bk
		sessPeakVol[sym][sn] = 0
	}
	if price < sessLow[sym][sn] {
		sessLow[sym][sn] = price
		sessLowTime[sym][sn] = ts
	}
	if high > sessHigh[sym][sn] {
		sessHigh[sym][sn] = high
		sessHighTime[sym][sn] = ts
	}
	sessClose[sym][sn] = price
	sessVol[sym][sn] += vol
	if vol > sessPeakVol[sym][sn] {
		sessPeakVol[sym][sn] = vol
		sessPeakBucket[sym][sn] = bk
	}
}

func cleanupLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			mu.Lock()
			now := time.Now().Unix()
			cutoff1 := now - int64(cfg.Layer1RetentionDays)*86400
			cutoff2 := now - int64(cfg.Layer2RetentionDays)*86400

			// Layer 1: trim old buckets (3 months)
			for sym, b := range buckets {
				var kept [][4]float64
				for _, row := range b {
					if int64(row[0])*bucketSec >= cutoff1 {
						kept = append(kept, row)
					}
				}
				buckets[sym] = kept
			}

			// Layer 2: remove old slices (3 months)
			for sym := range sliceOpen {
				for si := range sliceOpen[sym] {
					if len(buckets[sym]) == 0 {
						delete(sliceOpen[sym], si)
						delete(sliceLow[sym], si)
						delete(sliceHigh[sym], si)
						delete(sliceVol[sym], si)
						delete(sliceBuckets[sym], si)
					}
				}
			}

			// Layer 3: sessions are never deleted
			_ = cutoff2
			mu.Unlock()
		case <-stop:
			return
		}
	}
}
