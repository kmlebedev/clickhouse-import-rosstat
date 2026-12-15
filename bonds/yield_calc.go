package bonds

import (
	"errors"
	"math"
	"sort"
	"time"
)

const (
	calcStatusOK                   = "ok"
	calcStatusNoPrice              = "no_price"
	calcStatusMissingSchedule      = "missing_schedule"
	calcStatusUnknownCoupon        = "unknown_coupon"
	calcStatusMissingAccrued       = "missing_accrued"
	calcStatusNoSolution           = "no_solution"
	calcStatusUnsupportedPerpetual = "unsupported_perpetual"

	priceSourceTrade  = "transaq_trade"
	priceSourceQuote  = "transaq_quote"
	priceSourceCandle = "transaq_candle"

	liquidityDaily = "daily"

	liquidityTraded = "traded"
	liquidityQuoted = "quoted"
	liquidityStale  = "stale"
	liquidityNone   = "none"

	riskHighYield     = "high_yield_gt_40"
	riskVeryHighYield = "very_high_yield_gt_80"
	riskNoBid         = "no_bid"
	riskNoTrades      = "no_trades"
	riskLowTurnover   = "low_turnover"
	riskWideSpread    = "wide_spread"
	riskPriceStale    = "price_stale"
	riskPutWithin90d  = "put_within_90d"
	riskAmortizing    = "amortizing"
	riskYieldOutlier  = "yield_outlier"
	riskOfferAssumed  = "offer_price_assumed"
	// riskFloatingAssumed: у флоатера в горизонт выбранной доходности попал
	// больше чем один будущий купон — суммы после следующего это проекция MOEX
	// по текущей ставке, и доходность посчитана при плоском купоне.
	riskFloatingAssumed = "floating_coupon_assumed"
	// riskIndexedNominal: линкер — номинал индексируется, а в графике он
	// текущий; реальная доходность к погашению другая.
	riskIndexedNominal = "indexed_nominal"

	riskLevelHigh   = "high"
	riskLevelMedium = "medium"
	riskLevelLow    = "low"
)

var errBondYieldNoSolution = errors.New("bond yield: no solution")

type bondCashflow struct {
	Date   time.Time
	Amount float64
}

type bondYieldMeta struct {
	SecID          string
	Isin           string
	Board          string
	ShortName      string
	InstrumentType string
	Currency       string
	FaceValue      float64
	Maturity       time.Time
	// CalcDate — дата расчёта (МСК); settle — дата расчётов T+1. Устаревание
	// цены меряется от CalcDate, чтобы выходные между ними не давали price_stale.
	CalcDate time.Time
	// CouponType — fixed / floating / indexed / "" из снимка MOEX.
	CouponType string
}

type bondPrice struct {
	Clean      *float64
	Bid        *float64
	Ask        *float64
	Source     string
	TradeCount uint32
	Time       time.Time
}

type bondYieldResult struct {
	SecID          string
	Isin           string
	Board          string
	ShortName      string
	InstrumentType string
	Currency       string
	FaceValue      float64
	Maturity       time.Time

	CalculationStatus    string
	YTM                  *float64
	YTP                  *float64
	YTC                  *float64
	YTW                  *float64
	YieldToPutOrMaturity *float64
	YieldDate            time.Time
	YieldDateType        string
	CashflowCount        int
	AccruedInterest      *float64
	DirtyPrice           *float64
	CleanPrice           *float64
	CouponRate           *float64
	CurrentYield         *float64
	Duration             *float64
	ModifiedDuration     *float64
	SpreadBP             *float64
	LiquidityStatus      string
	RiskFlags            []string
	RiskLevel            string
}

type bondScheduleFlow struct {
	bondCashflow
	kind string
}

// effectiveYield solves the annual effective yield (ACT/365) for a dirty price
// quoted in percent of face and cash flows in the issue currency.
func effectiveYield(settle time.Time, dirtyPrice float64, flows []bondCashflow, faceValue float64) (float64, error) {
	if dirtyPrice <= 0 || faceValue <= 0 || len(flows) == 0 {
		return 0, errBondYieldNoSolution
	}
	settle = dateOnly(settle)
	normalized := make([]bondCashflow, 0, len(flows))
	for _, flow := range flows {
		if flow.Amount <= 0 {
			continue
		}
		normalized = append(normalized, bondCashflow{
			Date:   dateOnly(flow.Date),
			Amount: flow.Amount / faceValue * 100,
		})
	}
	if len(normalized) == 0 {
		return 0, errBondYieldNoSolution
	}
	f := func(rate float64) float64 {
		var present float64
		for _, flow := range normalized {
			years := float64(daysBetween(settle, flow.Date)) / 365
			present += flow.Amount / math.Pow(1+rate, years)
		}
		return present - dirtyPrice
	}

	lo, hi := -0.99, 10.0
	flo, fhi := f(lo), f(hi)
	if math.IsNaN(flo) || math.IsNaN(fhi) {
		return 0, errBondYieldNoSolution
	}
	// A very short-dated or deeply discounted bond can need a yield above 1000%.
	for fhi > 0 && hi < 1e9 {
		hi *= 2
		fhi = f(hi)
	}
	if math.IsNaN(fhi) || flo*fhi > 0 {
		return 0, errBondYieldNoSolution
	}
	for i := 0; i < 200; i++ {
		mid := (lo + hi) / 2
		fmid := f(mid)
		if fmid == 0 {
			return mid * 100, nil
		}
		if flo*fmid < 0 {
			hi = mid
		} else {
			lo = mid
			flo = fmid
		}
	}
	return (lo + hi) / 2 * 100, nil
}

// macaulayDuration returns Macaulay duration in years for the same ACT/365
// discounting used by effectiveYield.
func macaulayDuration(settle time.Time, yieldPercent float64, flows []bondCashflow) (float64, error) {
	if len(flows) == 0 || math.IsNaN(yieldPercent) {
		return 0, errBondYieldNoSolution
	}
	settle = dateOnly(settle)
	rate := yieldPercent / 100
	var present, weighted float64
	for _, flow := range flows {
		if flow.Amount <= 0 {
			continue
		}
		years := float64(daysBetween(settle, flow.Date)) / 365
		value := flow.Amount / math.Pow(1+rate, years)
		present += value
		weighted += years * value
	}
	if present <= 0 {
		return 0, errBondYieldNoSolution
	}
	return weighted / present, nil
}

// settlementDate returns the T+1 settlement date MOEX uses for TQCB/TQOB
// trades and for its YIELD/ACCRUEDINT: the next weekday after calcDate.
// Exchange holidays are not modelled; they shift settlement by a day, which
// changes the yield by basis points, not percent.
func settlementDate(calcDate time.Time) time.Time {
	settle := dateOnly(calcDate).AddDate(0, 0, 1)
	for settle.Weekday() == time.Saturday || settle.Weekday() == time.Sunday {
		settle = settle.AddDate(0, 0, 1)
	}
	return settle
}

func daysBetween(from, to time.Time) int {
	return int(dateOnly(to).Sub(dateOnly(from)).Hours() / 24)
}

func hasFutureAmortization(rows []cashflowRow, settle time.Time) bool {
	settle = dateOnly(settle)
	for _, row := range rows {
		if row.Kind == "amortization" && dateOnly(row.CashflowDate).After(settle) {
			return true
		}
	}
	return false
}

// scheduleFlows converts future cash-flow rows into the flows used for yield.
// A future coupon with no amount is not substituted: its date is returned in
// unknownCoupons, and the caller decides whether that date falls inside the
// horizon of the yield being computed. A putable bond may have known coupons
// up to the put and unknown ones after it.
func scheduleFlows(settle time.Time, rows []cashflowRow) ([]bondScheduleFlow, []time.Time, int, string) {
	settle = dateOnly(settle)
	flows := make([]bondScheduleFlow, 0, len(rows))
	var unknownCoupons []time.Time
	count := 0
	for _, row := range rows {
		date := dateOnly(row.CashflowDate)
		if !date.After(settle) {
			continue
		}
		switch row.Kind {
		case "coupon":
			count++
			if row.Amount == nil || *row.Amount <= 0 {
				unknownCoupons = append(unknownCoupons, date)
				continue
			}
			flows = append(flows, bondScheduleFlow{bondCashflow{Date: date, Amount: *row.Amount}, row.Kind})
		case "amortization", "maturity":
			if row.Amount == nil {
				return nil, nil, 0, calcStatusMissingSchedule
			}
			if *row.Amount <= 0 {
				continue
			}
			count++
			flows = append(flows, bondScheduleFlow{bondCashflow{Date: date, Amount: *row.Amount}, row.Kind})
		}
	}
	return flows, unknownCoupons, count, ""
}

func unknownCouponBefore(unknown []time.Time, horizon time.Time) bool {
	horizon = dateOnly(horizon)
	if horizon.IsZero() {
		return false
	}
	for _, date := range unknown {
		if !date.After(horizon) {
			return true
		}
	}
	return false
}

func nextCouponUnknown(rows []cashflowRow, settle time.Time) bool {
	settle = dateOnly(settle)
	var next *cashflowRow
	for i := range rows {
		if rows[i].Kind != "coupon" {
			continue
		}
		date := dateOnly(rows[i].CashflowDate)
		if date.After(settle) && (next == nil || date.Before(dateOnly(next.CashflowDate))) {
			next = &rows[i]
		}
	}
	return next != nil && (next.Amount == nil || *next.Amount <= 0)
}

// accruedInterest returns the accrued coupon in the issue currency from the
// MOEX coupon period that contains settle. Transaq's accruedint is zero in the
// native path and is not used.
func accruedInterest(settle time.Time, rows []cashflowRow) (float64, bool) {
	settle = dateOnly(settle)
	var next *cashflowRow
	var previous time.Time
	for i := range rows {
		row := &rows[i]
		if row.Kind != "coupon" {
			continue
		}
		date := dateOnly(row.CashflowDate)
		if date.After(settle) {
			if next == nil || date.Before(dateOnly(next.CashflowDate)) {
				next = row
			}
		} else if date.After(previous) {
			previous = date
		}
	}
	if next == nil {
		return 0, true
	}
	if next.Amount == nil || *next.Amount <= 0 {
		return 0, false
	}
	start := dateOnly(next.PeriodStart)
	if start.IsZero() {
		start = previous
	}
	if start.IsZero() || !start.Before(settle) {
		return 0, true
	}
	period := daysBetween(start, next.CashflowDate)
	if period <= 0 {
		return 0, false
	}
	elapsed := daysBetween(start, settle)
	if elapsed < 0 || elapsed > period {
		elapsed = 0
	}
	return *next.Amount * float64(elapsed) / float64(period), true
}

func firstFutureOffer(rows []cashflowRow, settle time.Time, kind string) (time.Time, *float64, bool) {
	settle = dateOnly(settle)
	var date time.Time
	var price *float64
	for _, row := range rows {
		if row.Kind != kind {
			continue
		}
		candidate := dateOnly(row.CashflowDate)
		if !candidate.After(settle) {
			continue
		}
		if date.IsZero() || candidate.Before(date) {
			date = candidate
			price = row.Price
		}
	}
	return date, price, !date.IsZero()
}

// offerFlows truncates the schedule at the offer date and adds redemption of
// the outstanding principal at the offer price (100 when not published).
func offerFlows(flows []bondScheduleFlow, faceValue float64, offerDate time.Time, offerPrice *float64) ([]bondCashflow, bool) {
	price := 100.0
	assumed := false
	if offerPrice != nil && *offerPrice > 0 {
		price = *offerPrice
	} else {
		assumed = true
	}
	outstanding := faceValue
	result := make([]bondCashflow, 0, len(flows)+1)
	for _, flow := range flows {
		if flow.Date.After(offerDate) {
			continue
		}
		result = append(result, flow.bondCashflow)
		if flow.kind == "amortization" || (flow.kind == "maturity" && flow.Date.Before(offerDate)) {
			outstanding -= flow.Amount
		}
	}
	if outstanding < 0 {
		outstanding = 0
	}
	result = append(result, bondCashflow{Date: offerDate, Amount: outstanding * price / 100})
	return result, assumed
}

func couponRate(settle time.Time, meta bondYieldMeta, rows []cashflowRow) *float64 {
	settle = dateOnly(settle)
	var next *cashflowRow
	var previous time.Time
	for i := range rows {
		row := &rows[i]
		if row.Kind != "coupon" {
			continue
		}
		date := dateOnly(row.CashflowDate)
		if date.After(settle) {
			if next == nil || date.Before(dateOnly(next.CashflowDate)) {
				next = row
			}
		} else if date.After(previous) {
			previous = date
		}
	}
	if next == nil || next.Amount == nil || *next.Amount <= 0 || meta.FaceValue <= 0 {
		return nil
	}
	start := dateOnly(next.PeriodStart)
	if start.IsZero() {
		start = previous
	}
	period := daysBetween(start, next.CashflowDate)
	if period <= 0 {
		return nil
	}
	rate := *next.Amount * 365 / float64(period) / meta.FaceValue * 100
	return &rate
}

func minYield(values ...*float64) *float64 {
	var result *float64
	for _, value := range values {
		if value == nil {
			continue
		}
		if result == nil || *value < *result {
			copied := *value
			result = &copied
		}
	}
	return result
}

func spreadBasisPoints(bid, ask *float64) *float64 {
	if bid == nil || ask == nil || *bid <= 0 || *ask <= 0 || *ask < *bid {
		return nil
	}
	mid := (*bid + *ask) / 2
	if mid <= 0 {
		return nil
	}
	spread := (*ask - *bid) / mid * 10000
	return &spread
}

func finalizeBondYield(result bondYieldResult, settle, calcDate time.Time, couponType string, price bondPrice,
	rows []cashflowRow, amortizing, assumedOffer bool) bondYieldResult {
	result.SpreadBP = spreadBasisPoints(price.Bid, price.Ask)
	result.LiquidityStatus = liquidityStatus(price)
	putDate, _, hasPut := firstFutureOffer(rows, settle, "put")
	result.RiskFlags = riskFlags(settle, calcDate, price, result, putDate, amortizing, hasPut, assumedOffer)
	result.RiskFlags = append(result.RiskFlags, couponTypeFlags(couponType, settle, result, rows)...)
	result.RiskLevel = riskLevel(result.RiskFlags)
	return result
}

// scheduleGapStatus detects a coupon schedule that MOEX published only up to
// the currently known coupon. Without this check a bond whose coupons stop a
// year before maturity would get a plausible but wrong YTM from the remaining
// principal flows. A gap longer than 1.5 coupon periods between future coupons
// or between the last coupon and the horizon (next principal flow, put/call or
// maturity) is treated as a missing schedule; zero-coupon bonds (no coupon
// rows) are not affected. The caller checks each horizon separately: a putable
// bond may have a complete schedule up to the put and unknown coupons after it.
func scheduleGapStatus(rows []cashflowRow, settle, horizon time.Time) string {
	settle = dateOnly(settle)
	horizon = dateOnly(horizon)
	if horizon.IsZero() {
		return ""
	}
	type couponPeriod struct {
		date  time.Time
		start time.Time
	}
	coupons := make([]couponPeriod, 0, len(rows))
	for _, row := range rows {
		if row.Kind != "coupon" {
			continue
		}
		date := dateOnly(row.CashflowDate)
		if date.After(horizon) {
			continue
		}
		coupons = append(coupons, couponPeriod{date: date, start: dateOnly(row.PeriodStart)})
	}
	if len(coupons) == 0 {
		return ""
	}
	sort.Slice(coupons, func(i, j int) bool { return coupons[i].date.Before(coupons[j].date) })

	last := coupons[len(coupons)-1]
	period := 0
	if !last.start.IsZero() && last.date.After(last.start) {
		period = daysBetween(last.start, last.date)
	}
	if period <= 0 && len(coupons) >= 2 {
		period = daysBetween(coupons[len(coupons)-2].date, last.date)
	}
	if period <= 0 {
		return ""
	}
	maxGap := period * 3 / 2

	for i := 1; i < len(coupons); i++ {
		if !coupons[i].date.After(settle) {
			continue
		}
		if daysBetween(coupons[i-1].date, coupons[i].date) > maxGap {
			return calcStatusMissingSchedule
		}
	}

	end := time.Time{}
	for _, row := range rows {
		if row.Kind != "amortization" && row.Kind != "maturity" {
			continue
		}
		date := dateOnly(row.CashflowDate)
		if date.After(last.date) && !date.After(horizon) && (end.IsZero() || date.Before(end)) {
			end = date
		}
	}
	if end.IsZero() {
		end = horizon
	}
	if end.After(last.date) && daysBetween(last.date, end) > maxGap {
		return calcStatusMissingSchedule
	}
	return ""
}

// computeBondYield — замороженный Go-оракул для арифметических parity-фикстур;
// прод-путь считает доходность SQL-запросом bonds/yield_sql.go и эту функцию
// не вызывает. Цена сюда передаётся фикстурой, выбор цены — не её задача.
func computeBondYield(settle time.Time, meta bondYieldMeta, rows []cashflowRow, price bondPrice) bondYieldResult {
	settle = dateOnly(settle)
	calcDate := dateOnly(meta.CalcDate)
	if meta.CalcDate.IsZero() {
		calcDate = settle
	}
	result := bondYieldResult{
		SecID:          meta.SecID,
		Isin:           meta.Isin,
		Board:          meta.Board,
		ShortName:      meta.ShortName,
		InstrumentType: meta.InstrumentType,
		Currency:       meta.Currency,
		FaceValue:      meta.FaceValue,
		Maturity:       meta.Maturity,
		CleanPrice:     price.Clean,
		RiskLevel:      riskLevelLow,
	}
	if meta.FaceValue <= 0 {
		result.CalculationStatus = calcStatusMissingSchedule
		return finalizeBondYield(result, settle, calcDate, meta.CouponType, price, rows, false, false)
	}
	amortizing := hasFutureAmortization(rows, settle)

	flows, unknownCoupons, cashflowCount, status := scheduleFlows(settle, rows)
	if status != "" {
		result.CalculationStatus = status
		return finalizeBondYield(result, settle, calcDate, meta.CouponType, price, rows, amortizing, false)
	}
	if len(flows) == 0 {
		if len(unknownCoupons) > 0 {
			result.CalculationStatus = calcStatusUnknownCoupon
		} else {
			result.CalculationStatus = calcStatusMissingSchedule
		}
		return finalizeBondYield(result, settle, calcDate, meta.CouponType, price, rows, amortizing, false)
	}
	redemption := false
	for _, flow := range flows {
		if flow.kind == "maturity" || flow.kind == "amortization" {
			redemption = true
		}
	}
	if !redemption {
		result.CalculationStatus = calcStatusUnsupportedPerpetual
		return finalizeBondYield(result, settle, calcDate, meta.CouponType, price, rows, amortizing, false)
	}
	result.CashflowCount = cashflowCount
	maturityGap := scheduleGapStatus(rows, settle, meta.Maturity)
	maturityUnknown := unknownCouponBefore(unknownCoupons, meta.Maturity)

	accrued, ok := accruedInterest(settle, rows)
	if !ok {
		if nextCouponUnknown(rows, settle) {
			result.CalculationStatus = calcStatusUnknownCoupon
		} else {
			result.CalculationStatus = calcStatusMissingAccrued
		}
		return finalizeBondYield(result, settle, calcDate, meta.CouponType, price, rows, amortizing, false)
	}
	result.AccruedInterest = &accrued

	if price.Clean == nil || *price.Clean <= 0 {
		result.CalculationStatus = calcStatusNoPrice
		return finalizeBondYield(result, settle, calcDate, meta.CouponType, price, rows, amortizing, false)
	}

	dirty := *price.Clean*meta.FaceValue/100 + accrued
	result.DirtyPrice = &dirty
	dirtyPercent := dirty / meta.FaceValue * 100

	full := make([]bondCashflow, 0, len(flows))
	for _, flow := range flows {
		full = append(full, flow.bondCashflow)
	}

	if maturityGap == "" && !maturityUnknown {
		if ytm, err := effectiveYield(settle, dirtyPercent, full, meta.FaceValue); err == nil {
			result.YTM = &ytm
		}
	}

	result.YieldDate = meta.Maturity
	result.YieldDateType = "maturity"
	if last := lastFlowDate(flows); result.YieldDate.IsZero() {
		result.YieldDate = last
	}

	assumedOffer := false
	var putFlows []bondCashflow
	putDate, putPrice, hasPut := firstFutureOffer(rows, settle, "put")
	if hasPut && (meta.Maturity.IsZero() || putDate.Before(dateOnly(meta.Maturity))) &&
		scheduleGapStatus(rows, settle, putDate) == "" &&
		!unknownCouponBefore(unknownCoupons, putDate) {
		var assumed bool
		putFlows, assumed = offerFlows(flows, meta.FaceValue, putDate, putPrice)
		assumedOffer = assumedOffer || assumed
		if ytp, err := effectiveYield(settle, dirtyPercent, putFlows, meta.FaceValue); err == nil {
			result.YTP = &ytp
			result.YieldDate = putDate
			result.YieldDateType = "put"
		}
	}
	if callDate, callPrice, found := firstFutureOffer(rows, settle, "call"); found &&
		(meta.Maturity.IsZero() || callDate.Before(dateOnly(meta.Maturity))) &&
		scheduleGapStatus(rows, settle, callDate) == "" &&
		!unknownCouponBefore(unknownCoupons, callDate) {
		callFlows, assumed := offerFlows(flows, meta.FaceValue, callDate, callPrice)
		assumedOffer = assumedOffer || assumed
		if ytc, err := effectiveYield(settle, dirtyPercent, callFlows, meta.FaceValue); err == nil {
			result.YTC = &ytc
		}
	}

	// Put — опцион держателя: он не ухудшает доходность для инвестора, поэтому
	// yield-to-worst берётся только по датам, которые выбирает эмитент (call) и
	// погашению.
	result.YTW = minYield(result.YTM, result.YTC)
	result.YieldToPutOrMaturity = result.YTP
	durationFlows := putFlows
	if result.YieldToPutOrMaturity == nil {
		result.YieldToPutOrMaturity = result.YTM
		result.YieldDate = meta.Maturity
		result.YieldDateType = "maturity"
		durationFlows = full
	}
	// Дюрация считается к тому же горизонту, что и выбранная доходность:
	// у putable-бумаги — к оферте, как в котировках MOEX.
	if chosen := result.YieldToPutOrMaturity; chosen != nil {
		if duration, err := macaulayDuration(settle, *chosen, durationFlows); err == nil {
			result.Duration = &duration
			modified := duration / (1 + *chosen/100)
			result.ModifiedDuration = &modified
		}
	}
	if result.YieldToPutOrMaturity == nil {
		result.YieldDate = time.Time{}
		result.YieldDateType = ""
		switch {
		case maturityUnknown:
			result.CalculationStatus = calcStatusUnknownCoupon
		case maturityGap != "":
			result.CalculationStatus = maturityGap
		default:
			result.CalculationStatus = calcStatusNoSolution
		}
	} else {
		result.CalculationStatus = calcStatusOK
	}

	if rate := couponRate(settle, meta, rows); rate != nil {
		result.CouponRate = rate
		cleanAmount := *price.Clean * meta.FaceValue / 100
		if cleanAmount > 0 {
			current := *rate * meta.FaceValue / 100 / cleanAmount * 100
			result.CurrentYield = &current
		}
	}
	return finalizeBondYield(result, settle, calcDate, meta.CouponType, price, rows, amortizing, assumedOffer)
}

func lastFlowDate(flows []bondScheduleFlow) time.Time {
	var result time.Time
	for _, flow := range flows {
		if flow.Date.After(result) {
			result = flow.Date
		}
	}
	return result
}

func liquidityStatus(price bondPrice) string {
	if price.Clean == nil || *price.Clean <= 0 {
		return liquidityNone
	}
	switch price.Source {
	case priceSourceTrade:
		return liquidityTraded
	case priceSourceQuote:
		return liquidityQuoted
	case priceSourceCandle:
		return liquidityDaily
	default:
		return liquidityNone
	}
}

func riskFlags(settle, calcDate time.Time, price bondPrice, result bondYieldResult,
	putDate time.Time, amortizing, hasPut, assumedOffer bool) []string {
	flags := make([]string, 0, 8)
	chosen := result.YieldToPutOrMaturity
	if chosen != nil {
		if *chosen > 80 {
			flags = append(flags, riskVeryHighYield)
		}
		if *chosen > 40 {
			flags = append(flags, riskHighYield)
		}
		if *chosen > 150 {
			flags = append(flags, riskYieldOutlier)
		}
	}
	if amortizing {
		flags = append(flags, riskAmortizing)
	}
	if hasPut && !putDate.IsZero() && daysBetween(settle, putDate) <= 90 {
		flags = append(flags, riskPutWithin90d)
	}
	if assumedOffer {
		flags = append(flags, riskOfferAssumed)
	}
	if price.Source == priceSourceQuote && (price.Bid == nil || *price.Bid <= 0) {
		flags = append(flags, riskNoBid)
	}
	if price.TradeCount == 0 && price.Source != priceSourceTrade {
		flags = append(flags, riskNoTrades)
	}
	if price.TradeCount > 0 && price.TradeCount < 3 {
		flags = append(flags, riskLowTurnover)
	}
	spread := spreadBasisPoints(price.Bid, price.Ask)
	if spread != nil && *spread > 200 {
		flags = append(flags, riskWideSpread)
	}
	if !price.Time.IsZero() && daysBetween(price.Time, calcDate) > 3 {
		flags = append(flags, riskPriceStale)
	}
	return flags
}

// couponTypeFlags помечает доходности, посчитанные на проекции MOEX, а не на
// известных потоках: флоатер с несколькими будущими купонами в горизонте и
// линкер. Без посчитанной доходности флаги не нужны.
func couponTypeFlags(couponType string, settle time.Time, result bondYieldResult, rows []cashflowRow) []string {
	if result.YTM == nil && result.YTP == nil && result.YTC == nil {
		return nil
	}
	switch couponType {
	case couponTypeIndexed:
		return []string{riskIndexedNominal}
	case couponTypeFloating:
		horizon := result.YieldDate
		if horizon.IsZero() {
			horizon = result.Maturity
		}
		known := 0
		for _, row := range rows {
			date := dateOnly(row.CashflowDate)
			if row.Kind == "coupon" && row.Amount != nil && *row.Amount > 0 &&
				date.After(settle) && (horizon.IsZero() || !date.After(horizon)) {
				known++
			}
		}
		if known > 1 {
			return []string{riskFloatingAssumed}
		}
	}
	return nil
}

func riskLevel(flags []string) string {
	high := map[string]bool{
		riskVeryHighYield: true,
		riskNoBid:         true,
		riskPriceStale:    true,
		riskYieldOutlier:  true,
	}
	medium := map[string]bool{
		riskHighYield:   true,
		riskWideSpread:  true,
		riskLowTurnover: true,
		riskNoTrades:    true,
		// Доходность при плоском купоне/неиндексированном номинале — условная.
		riskFloatingAssumed: true,
		riskIndexedNominal:  true,
	}
	level := riskLevelLow
	for _, flag := range flags {
		if high[flag] {
			return riskLevelHigh
		}
		if medium[flag] {
			level = riskLevelMedium
		}
	}
	return level
}
