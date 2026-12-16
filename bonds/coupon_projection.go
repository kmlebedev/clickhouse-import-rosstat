package bonds

import (
	"math"
	"sort"
	"strings"
	"time"
)

const (
	projectionStatusOK                  = "ok"
	projectionStatusUnsupportedBase     = "unsupported_base"
	projectionStatusInsufficientHistory = "insufficient_history"
	projectionStatusHighError           = "high_error"
	projectionStatusNoForecast          = "no_forecast"

	projectionBaseKeyRate = "key_rate"
	projectionBaseRuonia  = "ruonia"

	projectionLagSame     = "same"
	projectionLagPrevious = "previous"

	projectionMethodHistory       = "history"
	projectionMethodCouponPercent = "coupon_percent"

	projectionMaxHistory          = 8
	projectionMaxFitErrorPP       = 0.75
	projectionRuoniaSpreadWindow  = 60
	projectionDaysInYear          = 365.0
	projectionPercentMultiplier   = 100.0
	projectionCouponDetailsRuonia = "ruonia"
)

type projectionPoint struct {
	Date  time.Time
	Value float64
}

type keyRateForecastRow struct {
	ReleaseDate time.Time
	MeetingDate time.Time
	Year        int
	Lo          float64
	Hi          float64
}

type keyRateForecast struct {
	ReleaseDate time.Time
	MeetingDate time.Time
	Years       map[int]float64
}

type projectionAnchor struct {
	Date  time.Time
	Value float64
}

type keyRatePath struct {
	calcDate   time.Time
	actual     []projectionPoint
	current    float64
	startDate  time.Time
	startValue float64
	anchors    []projectionAnchor
}

type couponProjectionInput struct {
	CalcDate    time.Time
	Bonds       []projectionBond
	KeyRate     []projectionPoint
	Ruonia      []projectionPoint
	Forecast    *keyRateForecast
	NextMeeting time.Time
}

type projectionBond struct {
	SecID         string
	FaceValue     float64
	CouponDetails string
	CouponPercent *float64
	Rows          []cashflowRow
}

type bondCouponProjectionRow struct {
	Date                time.Time
	SecID               string
	CashflowDate        time.Time
	PeriodStart         time.Time
	PeriodEnd           time.Time
	FaceValue           float64
	BaseIndex           string
	LagMode             string
	SpreadPP            *float64
	IndexAvgPct         *float64
	ProjectedRatePct    *float64
	ProjectedAmount     *float64
	HistoryPeriods      uint8
	FitErrorPP          *float64
	Status              string
	Method              string
	ForecastReleaseDate time.Time
	CurrentKeyRate      *float64
	NextMeetingDate     time.Time
	UpdatedAt           time.Time
}

type projectionIndex struct {
	calcDate     time.Time
	keyRate      []projectionPoint
	ruonia       []projectionPoint
	keyPath      *keyRatePath
	ruoniaSpread float64
}

type projectionModel struct {
	base     string
	lag      string
	spread   float64
	history  int
	fitError *float64
	method   string
}

func normalizeProjectionPoints(points []projectionPoint, upTo time.Time) []projectionPoint {
	out := make([]projectionPoint, 0, len(points))
	for _, p := range points {
		if p.Date.IsZero() {
			continue
		}
		d := dateOnly(p.Date)
		if !upTo.IsZero() && d.After(dateOnly(upTo)) {
			continue
		}
		out = append(out, projectionPoint{Date: d, Value: p.Value})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Date.Before(out[j].Date) })
	return out
}

func selectLatestKeyRateForecast(rows []keyRateForecastRow, calcDate time.Time) *keyRateForecast {
	calcDate = dateOnly(calcDate)
	var latestRelease, latestMeeting time.Time
	for _, row := range rows {
		release := dateOnly(row.ReleaseDate)
		if release.IsZero() || release.After(calcDate) || row.Year <= 0 || row.Hi < row.Lo {
			continue
		}
		meeting := dateOnly(row.MeetingDate)
		if release.After(latestRelease) || (release.Equal(latestRelease) && meeting.After(latestMeeting)) {
			latestRelease = release
			latestMeeting = meeting
		}
	}
	if latestRelease.IsZero() {
		return nil
	}
	years := make(map[int]float64)
	for _, row := range rows {
		release := dateOnly(row.ReleaseDate)
		meeting := dateOnly(row.MeetingDate)
		if !release.Equal(latestRelease) || !meeting.Equal(latestMeeting) ||
			row.Year <= 0 || row.Hi < row.Lo {
			continue
		}
		years[row.Year] = (row.Lo + row.Hi) / 2
	}
	if len(years) == 0 {
		return nil
	}
	return &keyRateForecast{ReleaseDate: latestRelease, MeetingDate: latestMeeting, Years: years}
}

func computeKeyRatePath(calcDate time.Time, actual []projectionPoint, current float64, nextMeeting time.Time, forecast *keyRateForecast) *keyRatePath {
	calcDate = dateOnly(calcDate)
	path := &keyRatePath{
		calcDate:   calcDate,
		actual:     normalizeProjectionPoints(actual, calcDate),
		current:    current,
		startDate:  calcDate,
		startValue: current,
	}
	if !nextMeeting.IsZero() {
		nextMeeting = dateOnly(nextMeeting)
		if nextMeeting.After(calcDate) {
			path.startDate = nextMeeting
		}
	}
	if forecast == nil {
		return path
	}
	years := make([]int, 0, len(forecast.Years))
	for year := range forecast.Years {
		if year > calcDate.Year() {
			years = append(years, year)
		}
	}
	sort.Ints(years)
	for _, year := range years {
		anchor := projectionAnchor{Date: time.Date(year, time.July, 1, 0, 0, 0, 0, time.UTC), Value: forecast.Years[year]}
		if !anchor.Date.After(path.startDate) {
			path.startValue = anchor.Value
			continue
		}
		path.anchors = append(path.anchors, anchor)
	}
	return path
}

func (p *keyRatePath) actualValueOn(day time.Time) (float64, bool) {
	day = dateOnly(day)
	idx := sort.Search(len(p.actual), func(i int) bool { return p.actual[i].Date.After(day) }) - 1
	if idx < 0 {
		return 0, false
	}
	return p.actual[idx].Value, true
}

func (p *keyRatePath) valueOn(day time.Time) float64 {
	day = dateOnly(day)
	if !day.After(p.calcDate) {
		if value, ok := p.actualValueOn(day); ok {
			return value
		}
		return p.current
	}
	if !day.After(p.startDate) {
		return p.startValue
	}
	if len(p.anchors) == 0 {
		return p.startValue
	}
	prevDate := p.startDate
	prevValue := p.startValue
	for _, anchor := range p.anchors {
		if !day.After(anchor.Date) {
			span := daysBetween(prevDate, anchor.Date)
			if span <= 0 {
				return anchor.Value
			}
			frac := float64(daysBetween(prevDate, day)) / float64(span)
			return prevValue + (anchor.Value-prevValue)*frac
		}
		prevDate = anchor.Date
		prevValue = anchor.Value
	}
	return prevValue
}

func trailingRuoniaSpread(keyRate, ruonia []projectionPoint, calcDate time.Time, window int) float64 {
	calcDate = dateOnly(calcDate)
	key := normalizeProjectionPoints(keyRate, calcDate)
	ruo := normalizeProjectionPoints(ruonia, calcDate)
	if len(key) == 0 || len(ruo) == 0 || window <= 0 {
		return 0
	}
	diffs := make([]float64, 0, window)
	for _, point := range ruo {
		idx := sort.Search(len(key), func(i int) bool { return key[i].Date.After(point.Date) }) - 1
		if idx < 0 {
			continue
		}
		diffs = append(diffs, point.Value-key[idx].Value)
		if len(diffs) > window {
			diffs = diffs[len(diffs)-window:]
		}
	}
	if len(diffs) == 0 {
		return 0
	}
	return medianFloat(diffs)
}

func newProjectionIndex(input couponProjectionInput, currentKeyRate float64) *projectionIndex {
	calcDate := dateOnly(input.CalcDate)
	keyActual := normalizeProjectionPoints(input.KeyRate, calcDate)
	ruoniaActual := normalizeProjectionPoints(input.Ruonia, calcDate)
	path := computeKeyRatePath(calcDate, keyActual, currentKeyRate, input.NextMeeting, input.Forecast)
	return &projectionIndex{
		calcDate:     calcDate,
		keyRate:      keyActual,
		ruonia:       ruoniaActual,
		keyPath:      path,
		ruoniaSpread: trailingRuoniaSpread(keyActual, ruoniaActual, calcDate, projectionRuoniaSpreadWindow),
	}
}

func projectionActualAt(points []projectionPoint, day time.Time) (float64, bool) {
	day = dateOnly(day)
	idx := sort.Search(len(points), func(i int) bool { return points[i].Date.After(day) }) - 1
	if idx < 0 {
		return 0, false
	}
	return points[idx].Value, true
}

func (idx *projectionIndex) valueOn(base string, day time.Time) (float64, bool) {
	day = dateOnly(day)
	if !day.After(idx.calcDate) {
		if base == projectionBaseRuonia {
			return projectionActualAt(idx.ruonia, day)
		}
		return projectionActualAt(idx.keyRate, day)
	}
	value := idx.keyPath.valueOn(day)
	if base == projectionBaseRuonia {
		value += idx.ruoniaSpread
	}
	return value, true
}

func (idx *projectionIndex) average(base string, start, end time.Time) (float64, bool) {
	start = dateOnly(start)
	end = dateOnly(end)
	if !start.Before(end) {
		return 0, false
	}
	var sum float64
	var days int
	for day := start; day.Before(end); day = day.AddDate(0, 0, 1) {
		value, ok := idx.valueOn(base, day)
		if !ok {
			return 0, false
		}
		sum += value
		days++
	}
	if days == 0 {
		return 0, false
	}
	return sum / float64(days), true
}

// medianFloat возвращает медиану; пустой срез — 0 (вызывающий код проверяет len заранее).
func medianFloat(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

func projectionFaceAtStart(asof, start time.Time, currentFace float64, rows []cashflowRow) float64 {
	asof = dateOnly(asof)
	start = dateOnly(start)
	face := currentFace
	for _, row := range rows {
		if row.Kind != "amortization" || row.Amount == nil || *row.Amount <= 0 {
			continue
		}
		day := dateOnly(row.CashflowDate)
		if start.Before(asof) {
			if day.After(start) && !day.After(asof) {
				face += *row.Amount
			}
		} else if day.After(asof) && !day.After(start) {
			face -= *row.Amount
		}
	}
	if face < 0 {
		return 0
	}
	return face
}

type projectionPeriod struct {
	start  time.Time
	end    time.Time
	amount float64
	face   float64
	prev   *projectionPeriodDates
}

type projectionPeriodDates struct {
	start time.Time
	end   time.Time
}

func projectionCouponRows(rows []cashflowRow) []cashflowRow {
	coupons := make([]cashflowRow, 0, len(rows))
	for _, row := range rows {
		if row.Kind == "coupon" && !row.PeriodStart.IsZero() && dateOnly(row.CashflowDate).After(dateOnly(row.PeriodStart)) {
			coupons = append(coupons, row)
		}
	}
	sort.SliceStable(coupons, func(i, j int) bool {
		return dateOnly(coupons[i].CashflowDate).Before(dateOnly(coupons[j].CashflowDate))
	})
	return coupons
}

func projectionBases(details string) ([]string, bool) {
	lower := strings.ToLower(strings.TrimSpace(details))
	switch {
	case strings.Contains(lower, "ипц") || strings.Contains(lower, "индекс потребительских"):
		return nil, false
	case strings.Contains(lower, "ключев"):
		return []string{projectionBaseKeyRate}, true
	case strings.Contains(lower, projectionCouponDetailsRuonia):
		return []string{projectionBaseRuonia}, true
	case lower == "":
		return []string{projectionBaseKeyRate, projectionBaseRuonia}, true
	default:
		return []string{projectionBaseKeyRate, projectionBaseRuonia}, true
	}
}

func buildProjectionModel(bond projectionBond, idx *projectionIndex, calcDate time.Time) (projectionModel, string, bool) {
	bases, supported := projectionBases(bond.CouponDetails)
	if !supported || len(bases) == 0 {
		return projectionModel{}, projectionStatusUnsupportedBase, false
	}
	coupons := projectionCouponRows(bond.Rows)
	known := make([]projectionPeriod, 0, len(coupons))
	for i, coupon := range coupons {
		if coupon.Amount == nil || *coupon.Amount <= 0 {
			continue
		}
		start := dateOnly(coupon.PeriodStart)
		end := dateOnly(coupon.CashflowDate)
		if !start.Before(end) || end.After(idx.calcDate) {
			continue
		}
		face := projectionFaceAtStart(calcDate, start, bond.FaceValue, bond.Rows)
		days := daysBetween(start, end)
		if face <= 0 || days <= 0 {
			continue
		}
		var prev *projectionPeriodDates
		if i > 0 {
			pStart := dateOnly(coupons[i-1].PeriodStart)
			pEnd := dateOnly(coupons[i-1].CashflowDate)
			if pStart.Before(pEnd) {
				prev = &projectionPeriodDates{start: pStart, end: pEnd}
			}
		}
		known = append(known, projectionPeriod{
			start: start, end: end, amount: *coupon.Amount, face: face, prev: prev,
		})
	}
	if len(known) > projectionMaxHistory {
		known = known[len(known)-projectionMaxHistory:]
	}

	if len(known) == 0 {
		if bond.CouponPercent == nil || *bond.CouponPercent <= 0 {
			return projectionModel{}, projectionStatusInsufficientHistory, false
		}
		base := bases[0]
		var ref *projectionPeriodDates
		for _, coupon := range coupons {
			start := dateOnly(coupon.PeriodStart)
			end := dateOnly(coupon.CashflowDate)
			if !start.Before(end) {
				continue
			}
			if !start.After(idx.calcDate) {
				ref = &projectionPeriodDates{start: start, end: end}
				if !end.Before(idx.calcDate) {
					break
				}
			}
		}
		if ref == nil {
			for _, coupon := range coupons {
				start := dateOnly(coupon.PeriodStart)
				end := dateOnly(coupon.CashflowDate)
				if !start.Before(end) || start.Before(idx.calcDate) {
					continue
				}
				ref = &projectionPeriodDates{start: start, end: end}
				break
			}
		}
		if ref == nil {
			return projectionModel{}, projectionStatusInsufficientHistory, false
		}
		avg, ok := idx.average(base, ref.start, ref.end)
		if !ok {
			return projectionModel{}, projectionStatusInsufficientHistory, false
		}
		return projectionModel{
			base: base, lag: projectionLagSame,
			spread: *bond.CouponPercent - avg, history: 0,
			method: projectionMethodCouponPercent,
		}, "", true
	}

	if len(known) == 1 {
		period := known[0]
		for _, base := range bases {
			avg, ok := idx.average(base, period.start, period.end)
			if !ok {
				continue
			}
			rate := period.amount / period.face * projectionDaysInYear / float64(daysBetween(period.start, period.end)) * projectionPercentMultiplier
			return projectionModel{
				base: base, lag: projectionLagSame,
				spread: rate - avg, history: 1,
				fitError: projectionFloatPtr(0),
				method:   projectionMethodHistory,
			}, "", true
		}
		return projectionModel{}, projectionStatusInsufficientHistory, false
	}

	best := projectionModel{}
	bestScore := projectionMaxFitErrorPP + 1
	found := false
	for _, base := range bases {
		for _, lag := range []string{projectionLagSame, projectionLagPrevious} {
			spreads := make([]float64, 0, len(known))
			for _, period := range known {
				windowStart, windowEnd := period.start, period.end
				if lag == projectionLagPrevious {
					if period.prev == nil {
						continue
					}
					windowStart, windowEnd = period.prev.start, period.prev.end
				}
				avg, ok := idx.average(base, windowStart, windowEnd)
				if !ok {
					continue
				}
				rate := period.amount / period.face * projectionDaysInYear / float64(daysBetween(period.start, period.end)) * projectionPercentMultiplier
				spreads = append(spreads, rate-avg)
			}
			if len(spreads) == 0 {
				continue
			}
			median := medianFloat(spreads)
			absDev := make([]float64, len(spreads))
			for i, spread := range spreads {
				diff := spread - median
				if diff < 0 {
					diff = -diff
				}
				absDev[i] = diff
			}
			fitError := medianFloat(absDev)
			if !found || fitError < bestScore-1e-9 ||
				(math.Abs(fitError-bestScore) <= 1e-9 && len(spreads) > best.history) {
				best = projectionModel{
					base: base, lag: lag, spread: median, history: len(spreads),
					fitError: projectionFloatPtr(fitError), method: projectionMethodHistory,
				}
				bestScore = fitError
				found = true
			}
		}
	}
	if !found {
		return projectionModel{}, projectionStatusInsufficientHistory, false
	}
	if best.fitError != nil && *best.fitError > projectionMaxFitErrorPP {
		return best, projectionStatusHighError, false
	}
	return best, "", true
}

func projectionPreviousWindow(coupons []cashflowRow, periodStart, periodEnd time.Time) (time.Time, time.Time, bool) {
	periodStart = dateOnly(periodStart)
	var bestStart, bestEnd time.Time
	for _, coupon := range coupons {
		end := dateOnly(coupon.CashflowDate)
		start := dateOnly(coupon.PeriodStart)
		if !start.Before(end) || end.After(periodStart) {
			continue
		}
		if end.After(bestEnd) {
			bestStart, bestEnd = start, end
		}
	}
	if bestStart.IsZero() || bestEnd.IsZero() || !bestStart.Before(bestEnd) {
		return time.Time{}, time.Time{}, false
	}
	return bestStart, bestEnd, true
}

func projectFloatingCoupons(input couponProjectionInput, updatedAt time.Time) []bondCouponProjectionRow {
	calcDate := dateOnly(input.CalcDate)
	if calcDate.IsZero() {
		return nil
	}
	result := make([]bondCouponProjectionRow, 0)
	keyPoints := normalizeProjectionPoints(input.KeyRate, calcDate)
	currentKeyRate := 0.0
	keyKnown := false
	if len(keyPoints) > 0 {
		currentKeyRate = keyPoints[len(keyPoints)-1].Value
		keyKnown = true
	}
	nextMeeting := input.NextMeeting
	if !nextMeeting.IsZero() {
		nextMeeting = dateOnly(nextMeeting)
		if !nextMeeting.After(calcDate) {
			nextMeeting = time.Time{}
		}
	}
	var currentKeyPtr *float64
	if keyKnown {
		currentKeyPtr = projectionFloatPtr(currentKeyRate)
	}
	if input.Forecast == nil {
		for _, bond := range input.Bonds {
			result = append(result, projectionFailureRows(calcDate, updatedAt, bond, projectionStatusNoForecast, nil,
				currentKeyPtr, time.Time{}, nextMeeting)...)
		}
		return result
	}
	idx := newProjectionIndex(input, currentKeyRate)
	forecastRelease := input.Forecast.ReleaseDate

	for _, bond := range input.Bonds {
		coupons := projectionCouponRows(bond.Rows)
		eligible := make([]cashflowRow, 0)
		for _, coupon := range coupons {
			end := dateOnly(coupon.CashflowDate)
			if !end.After(calcDate) {
				continue
			}
			start := dateOnly(coupon.PeriodStart)
			if coupon.Amount != nil && *coupon.Amount > 0 && start.Before(calcDate) {
				continue
			}
			eligible = append(eligible, coupon)
		}
		if len(eligible) == 0 {
			continue
		}
		model, failStatus, ok := buildProjectionModel(bond, idx, calcDate)
		if !ok {
			result = append(result, projectionFailureRows(calcDate, updatedAt, bond, failStatus, &model,
				currentKeyPtr, forecastRelease, nextMeeting)...)
			continue
		}
		for _, coupon := range eligible {
			start := dateOnly(coupon.PeriodStart)
			end := dateOnly(coupon.CashflowDate)
			days := daysBetween(start, end)
			face := projectionFaceAtStart(calcDate, start, bond.FaceValue, bond.Rows)
			windowStart, windowEnd := start, end
			effectiveLag := model.lag
			if model.lag == projectionLagPrevious {
				if prevStart, prevEnd, ok := projectionPreviousWindow(coupons, start, end); ok {
					windowStart, windowEnd = prevStart, prevEnd
				} else {
					effectiveLag = projectionLagSame
				}
			}
			avg, avgOK := idx.average(model.base, windowStart, windowEnd)
			row := bondCouponProjectionRow{
				Date: calcDate, SecID: bond.SecID, CashflowDate: end, PeriodStart: start, PeriodEnd: end,
				FaceValue: face, BaseIndex: model.base, LagMode: effectiveLag,
				HistoryPeriods: clampUint8(model.history), FitErrorPP: model.fitError,
				Method: model.method, ForecastReleaseDate: forecastRelease,
				CurrentKeyRate: currentKeyPtr, NextMeetingDate: nextMeeting, UpdatedAt: updatedAt,
			}
			if !avgOK || face <= 0 || days <= 0 {
				row.Status = projectionStatusInsufficientHistory
				result = append(result, row)
				continue
			}
			rate := avg + model.spread
			amount := face * rate / 100 * float64(days) / projectionDaysInYear
			row.SpreadPP = projectionFloatPtr(model.spread)
			row.IndexAvgPct = projectionFloatPtr(avg)
			if rate <= 0 || amount <= 0 {
				row.Status = projectionStatusHighError
				result = append(result, row)
				continue
			}
			row.Status = projectionStatusOK
			row.ProjectedRatePct = projectionFloatPtr(rate)
			row.ProjectedAmount = projectionFloatPtr(amount)
			result = append(result, row)
		}
	}
	return result
}

func projectionFailureRows(calcDate, updatedAt time.Time, bond projectionBond, status string, model *projectionModel,
	currentKeyRate *float64, forecastRelease, nextMeeting time.Time) []bondCouponProjectionRow {
	coupons := projectionCouponRows(bond.Rows)
	rows := make([]bondCouponProjectionRow, 0)
	for _, coupon := range coupons {
		end := dateOnly(coupon.CashflowDate)
		if !end.After(calcDate) {
			continue
		}
		start := dateOnly(coupon.PeriodStart)
		if coupon.Amount != nil && *coupon.Amount > 0 && start.Before(calcDate) {
			continue
		}
		face := projectionFaceAtStart(calcDate, start, bond.FaceValue, bond.Rows)
		row := bondCouponProjectionRow{
			Date: calcDate, SecID: bond.SecID, CashflowDate: end, PeriodStart: start, PeriodEnd: end,
			FaceValue: face, Status: status, ForecastReleaseDate: forecastRelease,
			CurrentKeyRate: currentKeyRate, NextMeetingDate: nextMeeting, UpdatedAt: updatedAt,
		}
		if model != nil {
			row.BaseIndex = model.base
			row.LagMode = model.lag
			row.HistoryPeriods = clampUint8(model.history)
			row.FitErrorPP = model.fitError
			row.Method = model.method
		}
		rows = append(rows, row)
	}
	return rows
}

func clampUint8(v int) uint8 {
	if v < 0 {
		return 0
	}
	if v > 255 {
		return 255
	}
	return uint8(v)
}

func projectionFloatPtr(value float64) *float64 {
	return &value
}
