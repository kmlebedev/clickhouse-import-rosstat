package bonds

import (
	"math"
	"time"
)

// Премия за срок КБД (пункт ofz-market/1.16): доходность КБД минус ожидаемая эффективная доходность
// по траектории ключевой ставки той же модели, что купоны флоатеров (buildIndexPath, пункт 1.15),
// построенной только на данных, доступных на дату снимка.

var (
	termPremiumTenors = []int{1, 2, 5, 7, 10}
	// termPremiumStart — месяц первого выпуска прогноза ЦБ (v_cbr_mt_forecast, 2024-02-16): раньше
	// траекторию построить не из чего.
	termPremiumStart = time.Date(2024, time.February, 1, 0, 0, 0, 0, time.UTC)
)

// termPremiumMaxZcycAgeDays — КБД старше этого числа дней до даты снимка не используется.
const termPremiumMaxZcycAgeDays = 10

type zcycPoint struct {
	Tenor int
	Date  time.Time
	Yield float64
}

type termPremiumRow struct {
	Month, Date         time.Time
	Tenor               uint8
	ZcycYield           *float64
	ZcycDate            *time.Time
	ExpectedYield       float64
	ExpectedYieldCBR    float64
	TermPremium         *float64
	HeldShare           float64
	CurrentKeyRate      float64
	ForecastRelease     time.Time
	ForecastHorizonYear uint16
	FuturesUsed         uint16
	PathConflict        bool
}

// lastWeekdayOnOrBefore — d, если будний, иначе предыдущая пятница.
func lastWeekdayOnOrBefore(d time.Time) time.Time {
	d = dateOnly(d)
	for !isWeekday(d) {
		d = d.AddDate(0, 0, -1)
	}
	return d
}

// termPremiumSnapshotDates — последний будний день каждого месяца с from до месяца today
// (не позже today) и today (будний или предыдущий будний).
func termPremiumSnapshotDates(from, today time.Time) []time.Time {
	today = lastWeekdayOnOrBefore(today)
	var out []time.Time
	for m := time.Date(from.Year(), from.Month(), 1, 0, 0, 0, 0, time.UTC); !m.After(today); m = m.AddDate(0, 1, 0) {
		d := m.AddDate(0, 1, -1)
		if d.After(today) {
			d = today
		}
		d = lastWeekdayOnOrBefore(d)
		if d.Before(m) || (len(out) > 0 && !d.After(out[len(out)-1])) {
			continue
		}
		out = append(out, d)
	}
	return out
}

// expectedEffectiveYield — эффективная годовая доходность ключевой ставки за окно [start, end)
// (конвенция КБД ЦБ): (exp(Δcum_log · 365 / D) − 1) · 100.
func (p *indexPath) expectedEffectiveYield(start, end time.Time) (float64, bool) {
	s, ok1 := p.day(start)
	e, ok2 := p.day(end)
	days := daysBetween(dateOnly(start), dateOnly(end))
	if !ok1 || !ok2 || days <= 0 {
		return 0, false
	}
	return math.Expm1((e.CumLogKey-s.CumLogKey)*projectionDaysInYear/float64(days)) * 100, true
}

// termPremiumWindow — окно тенора: [calc + 1 день, calc + 1 день + years лет).
func termPremiumWindow(calc time.Time, years int) (time.Time, time.Time) {
	s := dateOnly(calc).AddDate(0, 0, 1)
	return s, s.AddDate(years, 0, 0)
}

// termPremiumHeldShare — доля дней окна тенора за горизонтом прогноза ЦБ (год > horizonYear).
func termPremiumHeldShare(calc time.Time, years, horizonYear int) float64 {
	s, e := termPremiumWindow(calc, years)
	total := daysBetween(s, e)
	cut := time.Date(horizonYear+1, time.January, 1, 0, 0, 0, 0, time.UTC)
	if total <= 0 || !cut.Before(e) {
		return 0
	}
	if cut.Before(s) {
		cut = s
	}
	return float64(daysBetween(cut, e)) / float64(total)
}

// termPremiumRows — строки снимка по тенорам; пусто без прогноза ЦБ (траектория была бы удержанием).
func termPremiumRows(calc time.Time, withFutures, cbrOnly *indexPath, forecast *keyRateForecast,
	zcyc map[int]zcycPoint) []termPremiumRow {
	horizon, _, ok := forecastHorizon(forecast)
	if !ok || withFutures == nil || cbrOnly == nil {
		return nil
	}
	calc = dateOnly(calc)
	futuresUsed, _ := indexPathSummary(withFutures)
	current := 0.0
	if withFutures.CurrentKeyRate != nil {
		current = *withFutures.CurrentKeyRate
	}
	rows := make([]termPremiumRow, 0, len(termPremiumTenors))
	for _, tenor := range termPremiumTenors {
		s, e := termPremiumWindow(calc, tenor)
		expected, ok1 := withFutures.expectedEffectiveYield(s, e)
		expectedCBR, ok2 := cbrOnly.expectedEffectiveYield(s, e)
		if !ok1 || !ok2 {
			continue
		}
		row := termPremiumRow{
			Month: time.Date(calc.Year(), calc.Month(), 1, 0, 0, 0, 0, time.UTC), Date: calc,
			Tenor: uint8(tenor), ExpectedYield: expected, ExpectedYieldCBR: expectedCBR,
			HeldShare: termPremiumHeldShare(calc, tenor, horizon), CurrentKeyRate: current,
			ForecastRelease: dateOnly(forecast.ReleaseDate), ForecastHorizonYear: uint16(horizon),
			FuturesUsed: uint16(futuresUsed), PathConflict: withFutures.windowConflict(s, e),
		}
		if z, found := zcyc[tenor]; found {
			zd := dateOnly(z.Date)
			row.ZcycDate = &zd
			if daysBetween(zd, calc) <= termPremiumMaxZcycAgeDays {
				y := z.Yield
				premium := y - expected
				row.ZcycYield, row.TermPremium = &y, &premium
			}
		}
		rows = append(rows, row)
	}
	return rows
}
