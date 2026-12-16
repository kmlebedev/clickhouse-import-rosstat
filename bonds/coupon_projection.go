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

type couponProjectionInput struct {
	CalcDate    time.Time
	Bonds       []projectionBond
	Path        *indexPath
	HasForecast bool
	// Extended — окна same_5/same_7 и сложный процент (пункт 1.15); false — набор кандидатов 1.14
	// (same_0/previous, простое начисление), только для сравнения в backtest.
	Extended bool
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
	Window              string
	Accrual             string
	PathConflict        bool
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

type projectionModel struct {
	base     string
	window   string
	accrual  string
	spread   float64
	history  int
	fitError *float64
	method   string
}

func (m projectionModel) lagMode() string {
	if m.window == projectionWindowPrevious {
		return projectionLagPrevious
	}
	return projectionLagSame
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

func projectionActualAt(points []projectionPoint, day time.Time) (float64, bool) {
	day = dateOnly(day)
	idx := sort.Search(len(points), func(i int) bool { return points[i].Date.After(day) }) - 1
	if idx < 0 {
		return 0, false
	}
	return points[idx].Value, true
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
	if face < projectionFaceEpsilon {
		return 0
	}
	return face
}

// projectionFaceEpsilon — остаток номинала ниже этого порога (руб.) — полное погашение: сумма
// амортизаций в float64 оставляет ±1e-13, знак которого зависит от порядка суммирования.
const projectionFaceEpsilon = 1e-6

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

const (
	projectionWindowSame0    = "same_0"
	projectionWindowSame5    = "same_5"
	projectionWindowSame7    = "same_7"
	projectionWindowPrevious = "previous"

	// projectionTieTolerancePP — кандидаты с fit_error в пределах допуска от лучшего считаются
	// равными, выбирается более простой.
	projectionTieTolerancePP = 0.005
)

type projectionCandidate struct {
	Base, Window, Accrual string
}

// projectionCandidates — кандидаты модели купона в порядке простоты: начисление (simple <
// compound), окно (same_0 < same_5 < same_7 < previous), база (порядок projectionBases).
// compound — только если coupon_details содержит «индекс».
func projectionCandidates(details string, extended bool) []projectionCandidate {
	bases, ok := projectionBases(details)
	if !ok {
		return nil
	}
	windows := []string{projectionWindowSame0, projectionWindowPrevious}
	accruals := []string{projectionAccrualSimple}
	if extended {
		windows = []string{projectionWindowSame0, projectionWindowSame5, projectionWindowSame7, projectionWindowPrevious}
		if strings.Contains(strings.ToLower(details), "индекс") {
			accruals = append(accruals, projectionAccrualCompound)
		}
	}
	out := make([]projectionCandidate, 0, len(bases)*len(windows)*len(accruals))
	for _, accrual := range accruals {
		for _, window := range windows {
			for _, base := range bases {
				out = append(out, projectionCandidate{Base: base, Window: window, Accrual: accrual})
			}
		}
	}
	return out
}

func projectionWindowShift(window string) int {
	switch window {
	case projectionWindowSame5:
		return 5
	case projectionWindowSame7:
		return 7
	default:
		return 0
	}
}

// projectionWindowBounds — границы окна индекса для периода [start, end): same_N — сдвиг на N
// рабочих дней назад, previous — предыдущий купонный период.
func projectionWindowBounds(path *indexPath, window string, start, end time.Time, prev *projectionPeriodDates) (time.Time, time.Time, bool) {
	if window == projectionWindowPrevious {
		if prev == nil {
			return time.Time{}, time.Time{}, false
		}
		return prev.start, prev.end, true
	}
	n := projectionWindowShift(window)
	ws, ok := path.shiftBusinessDays(start, n)
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	we, ok := path.shiftBusinessDays(end, n)
	if !ok || !ws.Before(we) {
		return time.Time{}, time.Time{}, false
	}
	return ws, we, true
}

func projectionPeriodRate(period projectionPeriod) float64 {
	return period.amount / period.face * projectionDaysInYear / float64(daysBetween(period.start, period.end)) * projectionPercentMultiplier
}

func buildProjectionModel(bond projectionBond, path *indexPath, calcDate time.Time, extended bool) (projectionModel, string, bool) {
	candidates := projectionCandidates(bond.CouponDetails, extended)
	if len(candidates) == 0 {
		return projectionModel{}, projectionStatusUnsupportedBase, false
	}
	bases, _ := projectionBases(bond.CouponDetails)
	coupons := projectionCouponRows(bond.Rows)
	known := make([]projectionPeriod, 0, len(coupons))
	for i, coupon := range coupons {
		if coupon.Amount == nil || *coupon.Amount <= 0 {
			continue
		}
		start := dateOnly(coupon.PeriodStart)
		end := dateOnly(coupon.CashflowDate)
		if !start.Before(end) || end.After(calcDate) {
			continue
		}
		face := projectionFaceAtStart(calcDate, start, bond.FaceValue, bond.Rows)
		if face <= 0 || daysBetween(start, end) <= 0 {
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
		known = append(known, projectionPeriod{start: start, end: end, amount: *coupon.Amount, face: face, prev: prev})
	}
	if len(known) > projectionMaxHistory {
		known = known[len(known)-projectionMaxHistory:]
	}

	if len(known) == 0 {
		if bond.CouponPercent == nil || *bond.CouponPercent <= 0 {
			return projectionModel{}, projectionStatusInsufficientHistory, false
		}
		ref := projectionCouponPercentReference(coupons, calcDate)
		if ref == nil {
			return projectionModel{}, projectionStatusInsufficientHistory, false
		}
		avg, ok := path.windowRate(bases[0], projectionAccrualSimple, ref.start, ref.end)
		if !ok {
			return projectionModel{}, projectionStatusInsufficientHistory, false
		}
		return projectionModel{
			base: bases[0], window: projectionWindowSame0, accrual: projectionAccrualSimple,
			spread: *bond.CouponPercent - avg, method: projectionMethodCouponPercent,
		}, "", true
	}

	if len(known) == 1 {
		period := known[0]
		for _, base := range bases {
			avg, ok := path.windowRate(base, projectionAccrualSimple, period.start, period.end)
			if !ok {
				continue
			}
			return projectionModel{
				base: base, window: projectionWindowSame0, accrual: projectionAccrualSimple,
				spread: projectionPeriodRate(period) - avg, history: 1,
				fitError: projectionFloatPtr(0), method: projectionMethodHistory,
			}, "", true
		}
		return projectionModel{}, projectionStatusInsufficientHistory, false
	}

	type fit struct {
		candidate projectionCandidate
		spread    float64
		fitError  float64
		history   int
	}
	baseOrder := make(map[string]int, len(bases))
	for i, b := range bases {
		baseOrder[b] = i
	}
	fits := make([]fit, 0, len(candidates))
	for _, c := range candidates {
		spreads := make([]float64, 0, len(known))
		for _, period := range known {
			ws, we, ok := projectionWindowBounds(path, c.Window, period.start, period.end, period.prev)
			if !ok {
				continue
			}
			avg, ok := path.windowRate(c.Base, c.Accrual, ws, we)
			if !ok {
				continue
			}
			spreads = append(spreads, projectionPeriodRate(period)-avg)
		}
		if len(spreads) == 0 {
			continue
		}
		median := medianFloat(spreads)
		absDev := make([]float64, len(spreads))
		for i, spread := range spreads {
			absDev[i] = math.Abs(spread - median)
		}
		fits = append(fits, fit{candidate: c, spread: median, fitError: medianFloat(absDev), history: len(spreads)})
	}
	if len(fits) == 0 {
		return projectionModel{}, projectionStatusInsufficientHistory, false
	}
	bestFit := fits[0].fitError
	for _, f := range fits[1:] {
		if f.fitError < bestFit {
			bestFit = f.fitError
		}
	}
	accrualOrder := map[string]int{projectionAccrualSimple: 0, projectionAccrualCompound: 1}
	windowOrder := map[string]int{projectionWindowSame0: 0, projectionWindowSame5: 1, projectionWindowSame7: 2, projectionWindowPrevious: 3}
	less := func(a, b fit) bool {
		if accrualOrder[a.candidate.Accrual] != accrualOrder[b.candidate.Accrual] {
			return accrualOrder[a.candidate.Accrual] < accrualOrder[b.candidate.Accrual]
		}
		if windowOrder[a.candidate.Window] != windowOrder[b.candidate.Window] {
			return windowOrder[a.candidate.Window] < windowOrder[b.candidate.Window]
		}
		if a.history != b.history {
			return a.history > b.history
		}
		return baseOrder[a.candidate.Base] < baseOrder[b.candidate.Base]
	}
	var best *fit
	for i := range fits {
		f := fits[i]
		if f.fitError > bestFit+projectionTieTolerancePP+1e-12 {
			continue
		}
		if best == nil || less(f, *best) {
			best = &fits[i]
		}
	}
	model := projectionModel{
		base: best.candidate.Base, window: best.candidate.Window, accrual: best.candidate.Accrual,
		spread: best.spread, history: best.history, fitError: projectionFloatPtr(best.fitError),
		method: projectionMethodHistory,
	}
	if best.fitError > projectionMaxFitErrorPP {
		return model, projectionStatusHighError, false
	}
	return model, "", true
}

// projectionCouponPercentReference — период для fallback по coupon_percent: текущий (начат не
// позже даты расчёта), иначе первый будущий (правило 1.14).
func projectionCouponPercentReference(coupons []cashflowRow, calcDate time.Time) *projectionPeriodDates {
	var ref *projectionPeriodDates
	for _, coupon := range coupons {
		start := dateOnly(coupon.PeriodStart)
		end := dateOnly(coupon.CashflowDate)
		if !start.Before(end) {
			continue
		}
		if !start.After(calcDate) {
			ref = &projectionPeriodDates{start: start, end: end}
			if !end.Before(calcDate) {
				break
			}
		}
	}
	if ref != nil {
		return ref
	}
	for _, coupon := range coupons {
		start := dateOnly(coupon.PeriodStart)
		end := dateOnly(coupon.CashflowDate)
		if !start.Before(end) || start.Before(calcDate) {
			continue
		}
		return &projectionPeriodDates{start: start, end: end}
	}
	return nil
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
	var currentKey *float64
	var forecastRelease, nextMeeting time.Time
	if input.Path != nil {
		currentKey = input.Path.CurrentKeyRate
		forecastRelease = input.Path.ForecastRelease
		nextMeeting = input.Path.NextMeeting
	}
	if !input.HasForecast || input.Path == nil {
		for _, bond := range input.Bonds {
			result = append(result, projectionFailureRows(calcDate, updatedAt, bond, projectionStatusNoForecast, nil,
				currentKey, time.Time{}, nextMeeting)...)
		}
		return result
	}
	path := input.Path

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
		model, failStatus, ok := buildProjectionModel(bond, path, calcDate, input.Extended)
		if !ok {
			result = append(result, projectionFailureRows(calcDate, updatedAt, bond, failStatus, &model,
				currentKey, forecastRelease, nextMeeting)...)
			continue
		}
		for _, coupon := range eligible {
			start := dateOnly(coupon.PeriodStart)
			end := dateOnly(coupon.CashflowDate)
			days := daysBetween(start, end)
			face := projectionFaceAtStart(calcDate, start, bond.FaceValue, bond.Rows)
			window := model.window
			var prev *projectionPeriodDates
			if window == projectionWindowPrevious {
				if prevStart, prevEnd, found := projectionPreviousWindow(coupons, start, end); found {
					prev = &projectionPeriodDates{start: prevStart, end: prevEnd}
				} else {
					window = projectionWindowSame0
				}
			}
			effective := model
			effective.window = window
			row := bondCouponProjectionRow{
				Date: calcDate, SecID: bond.SecID, CashflowDate: end, PeriodStart: start, PeriodEnd: end,
				FaceValue: face, BaseIndex: model.base, LagMode: effective.lagMode(),
				Window: window, Accrual: model.accrual,
				HistoryPeriods: clampUint8(model.history), FitErrorPP: model.fitError,
				Method: model.method, ForecastReleaseDate: forecastRelease,
				CurrentKeyRate: currentKey, NextMeetingDate: nextMeeting, UpdatedAt: updatedAt,
			}
			ws, we, boundsOK := projectionWindowBounds(path, window, start, end, prev)
			avg, avgOK := 0.0, false
			if boundsOK {
				avg, avgOK = path.windowRate(model.base, model.accrual, ws, we)
				row.PathConflict = path.windowConflict(ws, we)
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
		if model != nil && model.base != "" {
			row.BaseIndex = model.base
			row.LagMode = model.lagMode()
			row.Window = model.window
			row.Accrual = model.accrual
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
