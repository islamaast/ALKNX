// cairoTZ is Egypt local time (UTC+2, no DST since 2016).
var cairoTZ = time.FixedZone("Cairo", 2*60*60)

// isReportTime returns true at Cairo local times 4:40, 8:30, 12:30, 16:30, 20:30, 00:30.
func isReportTime(t time.Time) bool {
	h, m := t.Hour(), t.Minute()
	switch h {
	case 4:
		return m >= 40 && m < 41
	case 0, 8, 12, 16, 20:
		return m >= 30 && m < 31
	}
	return false
}
