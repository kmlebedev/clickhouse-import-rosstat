package bonds

import (
	"math"
	"testing"
	"time"
)

func TestSelectLatestKeyRateForecastAsOf(t *testing.T) {
	rows := []keyRateForecastRow{
		{ReleaseDate: date(2026, time.October, 23), MeetingDate: date(2026, time.October, 23), Year: 2027, Lo: 12.5, Hi: 13.5},
		{ReleaseDate: date(2026, time.November, 5), MeetingDate: date(2026, time.October, 23), Year: 2027, Lo: 12.5, Hi: 13.5},
		{ReleaseDate: date(2027, time.February, 12), MeetingDate: date(2027, time.February, 12), Year: 2027, Lo: 11, Hi: 12},
	}
	got := selectLatestKeyRateForecast(rows, date(2026, time.December, 16))
	if got == nil || got.ReleaseDate != date(2026, time.November, 5) {
		t.Fatalf("forecast = %+v, want release 2026-11-05", got)
	}
	if v := got.Years[2027]; !almostEqual(v, 13.0, 0.001) {
		t.Fatalf("2027 mid = %v, want 13", v)
	}
	if got := selectLatestKeyRateForecast(rows, date(2026, time.November, 1)); got == nil || got.ReleaseDate != date(2026, time.October, 23) {
		t.Fatalf("forecast on 2026-11-01 = %+v, want release 2026-10-23", got)
	}
	if got := selectLatestKeyRateForecast(rows, date(2026, time.October, 1)); got != nil {
		t.Fatalf("forecast before first release = %+v, want nil", got)
	}
}

func projectionCoupon(secid string, end, start time.Time, amount *float64) cashflowRow {
	return cashflowRow{SecID: secid, Kind: "coupon", CashflowDate: end, PeriodStart: start, Amount: amount}
}

func projectionAmort(secid string, day time.Time, amount float64) cashflowRow {
	return cashflowRow{SecID: secid, Kind: "amortization", CashflowDate: day, Amount: floatPtr(amount)}
}

func TestProjectFloatingCouponsRuoniaSameLag(t *testing.T) {
	calc := date(2026, time.December, 2)
	ruonia := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	keyRate := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}
	bond := projectionBond{
		SecID: "SU29023RMFS7", FaceValue: 1000, CouponDetails: "Ставка RUONIA",
		Rows: []cashflowRow{
			projectionCoupon("SU29023RMFS7", date(2026, time.March, 1), date(2025, time.December, 1), floatPtr(35.29)),
			projectionCoupon("SU29023RMFS7", date(2026, time.June, 1), date(2026, time.March, 1), floatPtr(35.29)),
			projectionCoupon("SU29023RMFS7", date(2026, time.September, 1), date(2026, time.June, 1), floatPtr(35.29)),
			projectionCoupon("SU29023RMFS7", date(2026, time.December, 1), date(2026, time.September, 1), floatPtr(34.90)),
			projectionCoupon("SU29023RMFS7", date(2027, time.March, 1), date(2026, time.December, 1), nil),
		},
	}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{bond}, keyRate, ruonia, forecast, date(2026, time.December, 18)), calc)
	if len(rows) != 1 {
		t.Fatalf("projection rows = %d, want 1: %+v", len(rows), rows)
	}
	row := rows[0]
	if row.Status != projectionStatusOK || row.BaseIndex != projectionBaseRuonia || row.LagMode != projectionLagSame {
		t.Fatalf("projection = %+v", row)
	}
	if row.SpreadPP == nil || !almostEqual(*row.SpreadPP, 0, 0.05) {
		t.Fatalf("spread = %v, want ~0", row.SpreadPP)
	}
	if row.ProjectedAmount == nil || *row.ProjectedAmount <= 0 {
		t.Fatalf("projected amount = %v", row.ProjectedAmount)
	}
	if row.ProjectedRatePct == nil || row.IndexAvgPct == nil || row.SpreadPP == nil ||
		!almostEqual(*row.ProjectedRatePct, *row.IndexAvgPct+*row.SpreadPP, 1e-9) {
		t.Fatalf("rate formula broken: %+v", row)
	}
}

func TestProjectFloatingCouponsUsesPreviousPeriodForLaggedRuonia(t *testing.T) {
	calc := date(2026, time.October, 2)
	ruonia := []projectionPoint{
		{Date: date(2026, time.January, 1), Value: 10},
		{Date: date(2026, time.April, 1), Value: 15},
		{Date: date(2026, time.July, 1), Value: 11},
	}
	keyRate := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}
	bond := projectionBond{
		SecID: "SU29010RMFS4", FaceValue: 1000, CouponDetails: "Ставка RUONIA",
		Rows: []cashflowRow{
			projectionCoupon("SU29010RMFS4", date(2026, time.April, 1), date(2026, time.January, 1), nil),
			// Купоны 29010 считаются по средней RUONIA предыдущего периода + 1.5 п.п.
			projectionCoupon("SU29010RMFS4", date(2026, time.July, 1), date(2026, time.April, 1), floatPtr(1000*0.115*91/365)),
			projectionCoupon("SU29010RMFS4", date(2026, time.October, 1), date(2026, time.July, 1), floatPtr(1000*0.165*92/365)),
			projectionCoupon("SU29010RMFS4", date(2027, time.January, 1), date(2026, time.October, 1), nil),
		},
	}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{bond}, keyRate, ruonia, forecast, date(2026, time.October, 23)), calc)
	if len(rows) != 1 {
		t.Fatalf("projection rows = %d, want 1: %+v", len(rows), rows)
	}
	row := rows[0]
	if row.Status != projectionStatusOK || row.BaseIndex != projectionBaseRuonia || row.LagMode != projectionLagPrevious {
		t.Fatalf("projection = %+v", row)
	}
	if row.SpreadPP == nil || !almostEqual(*row.SpreadPP, 1.5, 0.01) {
		t.Fatalf("spread = %v, want 1.5", row.SpreadPP)
	}
	wantRate := 11.0 + 1.5
	if row.ProjectedRatePct == nil || !almostEqual(*row.ProjectedRatePct, wantRate, 0.01) {
		t.Fatalf("rate = %v, want %v", row.ProjectedRatePct, wantRate)
	}
	wantAmount := 1000 * wantRate / 100 * 92 / 365
	if row.ProjectedAmount == nil || !almostEqual(*row.ProjectedAmount, wantAmount, 0.01) {
		t.Fatalf("amount = %v, want %v", row.ProjectedAmount, wantAmount)
	}
}

func TestProjectFloatingCouponsKeyRateWithAmortization(t *testing.T) {
	calc := date(2026, time.April, 2)
	keyRate := []projectionPoint{{Date: date(2025, time.January, 1), Value: 14}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.March, 20), Years: map[int]float64{2027: 14.0}}
	bond := projectionBond{
		SecID: "CORPKEY", FaceValue: 500, CouponDetails: "Ключевая ставка",
		Rows: []cashflowRow{
			projectionAmort("CORPKEY", date(2026, time.January, 1), 500),
			projectionCoupon("CORPKEY", date(2026, time.January, 1), date(2025, time.October, 1), floatPtr(1000*0.14*92/365)),
			projectionCoupon("CORPKEY", date(2026, time.April, 1), date(2026, time.January, 1), floatPtr(500*0.14*90/365)),
			projectionCoupon("CORPKEY", date(2026, time.July, 1), date(2026, time.April, 1), nil),
		},
	}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{bond}, keyRate, keyRate, forecast, date(2026, time.April, 24)), calc)
	if len(rows) != 1 {
		t.Fatalf("projection rows = %d, want 1: %+v", len(rows), rows)
	}
	row := rows[0]
	if row.Status != projectionStatusOK || row.BaseIndex != projectionBaseKeyRate {
		t.Fatalf("projection = %+v", row)
	}
	if row.FaceValue != 500 {
		t.Fatalf("face = %v, want 500", row.FaceValue)
	}
	if row.ProjectedRatePct == nil || !almostEqual(*row.ProjectedRatePct, 14, 0.01) {
		t.Fatalf("rate = %v, want 14", row.ProjectedRatePct)
	}
	wantAmount := 500 * 0.14 * 91 / 365
	if row.ProjectedAmount == nil || !almostEqual(*row.ProjectedAmount, wantAmount, 0.01) {
		t.Fatalf("amount = %v, want %v", row.ProjectedAmount, wantAmount)
	}
}

func TestProjectFloatingCouponsSkipsKnownStartedCouponAndReportsFailures(t *testing.T) {
	calc := date(2026, time.December, 16)
	keyRate := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}

	known := projectionBond{
		SecID: "KNOWN", FaceValue: 1000, CouponDetails: "Ключевая ставка",
		Rows: []cashflowRow{
			projectionCoupon("KNOWN", date(2026, time.December, 1), date(2026, time.September, 1), floatPtr(35)),
			projectionCoupon("KNOWN", date(2027, time.March, 1), date(2026, time.December, 1), floatPtr(35)),
			projectionCoupon("KNOWN", date(2027, time.June, 1), date(2027, time.March, 1), nil),
		},
	}
	ipc := projectionBond{
		SecID: "IPC", FaceValue: 1000, CouponDetails: "ИПЦ",
		Rows: []cashflowRow{
			projectionCoupon("IPC", date(2027, time.March, 1), date(2026, time.December, 1), nil),
		},
	}
	noHistory := projectionBond{
		SecID: "NOHIST", FaceValue: 1000,
		Rows: []cashflowRow{
			projectionCoupon("NOHIST", date(2027, time.March, 1), date(2026, time.December, 1), nil),
		},
	}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{known, ipc, noHistory}, keyRate, keyRate, forecast, date(2026, time.December, 18)), calc)
	byKey := map[string]bondCouponProjectionRow{}
	for _, row := range rows {
		byKey[row.SecID+":"+row.CashflowDate.Format(dateLayout)] = row
	}
	if _, ok := byKey["KNOWN:2027-03-01"]; ok {
		t.Fatal("known coupon with started period must not be projected")
	}
	if row, ok := byKey["KNOWN:2027-06-01"]; !ok || row.Status != projectionStatusOK {
		t.Fatalf("future coupon projection = %+v (all: %+v)", row, rows)
	}
	if row, ok := byKey["IPC:2027-03-01"]; !ok || row.Status != projectionStatusUnsupportedBase || row.ProjectedAmount != nil {
		t.Fatalf("IPC projection = %+v", row)
	}
	if row, ok := byKey["NOHIST:2027-03-01"]; !ok || row.Status != projectionStatusInsufficientHistory || row.ProjectedAmount != nil {
		t.Fatalf("no-history projection = %+v", row)
	}

	noForecast := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{known}, keyRate, keyRate, nil, date(2026, time.December, 18)), calc)
	if len(noForecast) != 1 || noForecast[0].Status != projectionStatusNoForecast {
		t.Fatalf("no-forecast projections = %+v", noForecast)
	}
	if noForecast[0].CurrentKeyRate == nil || !almostEqual(*noForecast[0].CurrentKeyRate, 14, 0.001) ||
		noForecast[0].NextMeetingDate.IsZero() {
		t.Fatalf("no-forecast diagnostics lost: %+v", noForecast[0])
	}
}

func TestProjectFloatingCouponsHighErrorAndCouponPercentFallback(t *testing.T) {
	calc := date(2026, time.December, 16)
	keyRate := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}

	highError := projectionBond{
		SecID: "NOISY", FaceValue: 1000, CouponDetails: "Ключевая ставка",
		Rows: []cashflowRow{
			projectionCoupon("NOISY", date(2026, time.April, 1), date(2026, time.January, 1), floatPtr(1000*0.10*90/365)),
			projectionCoupon("NOISY", date(2026, time.July, 1), date(2026, time.April, 1), floatPtr(1000*0.20*91/365)),
			projectionCoupon("NOISY", date(2026, time.October, 1), date(2026, time.July, 1), floatPtr(1000*0.05*92/365)),
			projectionCoupon("NOISY", date(2027, time.January, 1), date(2026, time.October, 1), nil),
		},
	}
	percent := 16.0
	fallback := projectionBond{
		SecID: "PCT", FaceValue: 1000, CouponDetails: "Ключевая ставка", CouponPercent: &percent,
		Rows: []cashflowRow{
			projectionCoupon("PCT", date(2027, time.March, 1), date(2026, time.December, 1), nil),
		},
	}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{highError, fallback}, keyRate, keyRate, forecast, date(2026, time.December, 18)), calc)
	bySec := map[string]bondCouponProjectionRow{}
	for _, row := range rows {
		bySec[row.SecID] = row
	}
	if row := bySec["NOISY"]; row.Status != projectionStatusHighError || row.ProjectedAmount != nil {
		t.Fatalf("noisy projection = %+v", row)
	}
	row, ok := bySec["PCT"]
	if !ok || row.Status != projectionStatusOK || row.Method != projectionMethodCouponPercent {
		t.Fatalf("coupon_percent fallback = %+v", row)
	}
	if row.HistoryPeriods != 0 || row.SpreadPP == nil || row.ProjectedAmount == nil || *row.ProjectedAmount <= 0 {
		t.Fatalf("coupon_percent fallback fields = %+v", row)
	}
}

func TestProjectionTrailingRuoniaSpreadAndFutureFace(t *testing.T) {
	calc := date(2026, time.October, 1)
	key := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	ruonia := []projectionPoint{
		{Date: date(2026, time.January, 1), Value: 13.5},
		{Date: date(2026, time.January, 2), Value: 13.6},
		{Date: date(2026, time.January, 3), Value: 13.7},
		{Date: date(2026, time.January, 4), Value: 13.8},
		{Date: date(2026, time.January, 5), Value: 13.9},
	}
	if got := trailingRuoniaSpread(key, ruonia, calc, 3); !almostEqual(got, -0.2, 1e-9) {
		t.Fatalf("trailing spread = %v, want -0.2", got)
	}
	rows := []cashflowRow{projectionAmort("F", date(2027, time.January, 15), 200)}
	if got := projectionFaceAtStart(calc, date(2027, time.February, 1), 1000, rows); got != 800 {
		t.Fatalf("future face = %v, want 800", got)
	}
	if got := projectionFaceAtStart(calc, date(2026, time.December, 1), 1000, rows); got != 1000 {
		t.Fatalf("past face = %v, want 1000", got)
	}
}

func TestProjectFloatingCouponsRejectsNonPositiveProjectedRate(t *testing.T) {
	calc := date(2026, time.October, 2)
	keyRate := []projectionPoint{
		{Date: date(2026, time.January, 1), Value: 20},
		{Date: date(2026, time.September, 1), Value: 14},
	}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.September, 1), Years: map[int]float64{2027: 14.0}}
	bond := projectionBond{
		SecID: "NEG", FaceValue: 1000, CouponDetails: "Ключевая ставка",
		Rows: []cashflowRow{
			projectionCoupon("NEG", date(2026, time.July, 1), date(2026, time.January, 1), floatPtr(1000*0.05*181/365)),
			projectionCoupon("NEG", date(2027, time.January, 1), date(2026, time.October, 1), nil),
		},
	}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{bond}, keyRate, keyRate, forecast, date(2026, time.October, 23)), calc)
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1: %+v", len(rows), rows)
	}
	if rows[0].Status != projectionStatusHighError || rows[0].ProjectedRatePct != nil || rows[0].ProjectedAmount != nil {
		t.Fatalf("non-positive projection = %+v", rows[0])
	}
}

func TestProjectFloatingCouponsProjectsZeroAmountStartedCoupon(t *testing.T) {
	calc := date(2026, time.December, 16)
	keyRate := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}
	bond := projectionBond{
		SecID: "ZERO", FaceValue: 1000, CouponDetails: "Ключевая ставка",
		Rows: []cashflowRow{
			projectionCoupon("ZERO", date(2026, time.December, 1), date(2026, time.June, 1), floatPtr(1000*0.14*183/365)),
			projectionCoupon("ZERO", date(2027, time.March, 1), date(2026, time.December, 1), floatPtr(0)),
		},
	}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{bond}, keyRate, keyRate, forecast, date(2026, time.December, 18)), calc)
	if len(rows) != 1 || rows[0].Status != projectionStatusOK || rows[0].ProjectedAmount == nil || *rows[0].ProjectedAmount <= 0 {
		t.Fatalf("zero-amount started coupon projection = %+v", rows)
	}
}

func TestProjectFloatingCouponsCouponPercentUsesFirstFuturePeriod(t *testing.T) {
	calc := date(2026, time.December, 16)
	keyRate := []projectionPoint{{Date: date(2026, time.January, 1), Value: 14}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}
	percent := 16.0
	bond := projectionBond{
		SecID: "PCT2", FaceValue: 1000, CouponDetails: "Ключевая ставка", CouponPercent: &percent,
		Rows: []cashflowRow{
			projectionCoupon("PCT2", date(2027, time.June, 1), date(2027, time.March, 1), nil),
			projectionCoupon("PCT2", date(2027, time.September, 1), date(2027, time.June, 1), nil),
		},
	}
	input := testProjectionInput(t, calc, []projectionBond{bond}, keyRate, keyRate, forecast, date(2026, time.December, 18))
	rows := projectFloatingCoupons(input, calc)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2: %+v", len(rows), rows)
	}
	firstAvg, ok := input.Path.windowRate(projectionBaseKeyRate, projectionAccrualSimple, date(2027, time.March, 1), date(2027, time.June, 1))
	if !ok {
		t.Fatal("first future period average unavailable")
	}
	for i, row := range rows {
		if row.Status != projectionStatusOK || row.Method != projectionMethodCouponPercent {
			t.Fatalf("fallback row = %+v", row)
		}
		if i == 0 && (row.IndexAvgPct == nil || !almostEqual(*row.IndexAvgPct, firstAvg, 1e-9) ||
			row.ProjectedRatePct == nil || !almostEqual(*row.ProjectedRatePct, percent, 1e-9)) {
			t.Fatalf("fallback must use first future period: got %+v, want index_avg %.6f and rate %.6f", row, firstAvg, percent)
		}
	}
}

// testProjectionInput строит траекторию из фактических рядов, одного известного заседания и
// прогноза (без фьючерсов) и собирает вход оракула с расширенным набором кандидатов.
func testProjectionInput(t *testing.T, calc time.Time, bonds []projectionBond, key, ruonia []projectionPoint,
	forecast *keyRateForecast, nextMeeting time.Time) couponProjectionInput {
	t.Helper()
	end := calc
	for _, b := range bonds {
		for _, r := range b.Rows {
			if r.CashflowDate.After(end) {
				end = r.CashflowDate
			}
		}
	}
	var meetings []time.Time
	if !nextMeeting.IsZero() {
		meetings = []time.Time{nextMeeting}
	}
	p, err := buildIndexPath(indexPathInput{CalcDate: calc, KeyRate: key, Ruonia: ruonia, Meetings: meetings,
		Forecast: forecast, End: end})
	if err != nil {
		t.Fatal(err)
	}
	return couponProjectionInput{CalcDate: calc, Bonds: bonds, Path: p, HasForecast: forecast != nil, Extended: true}
}

// waveRuonia — RUONIA по будним дням, меняющаяся каждый день: любой сдвиг окна меняет среднюю.
func waveRuonia(from, to time.Time, amplitude float64) []projectionPoint {
	return weekdaysPoints(from, to, func(d time.Time) float64 {
		return 15 + amplitude*math.Sin(float64(daysBetween(from, d))/20)
	})
}

// syntheticCoupons генерирует квартальные купоны по траектории: окно со сдвигом n рабочих дней,
// заданное начисление и спред; последний период — будущий (сумма неизвестна).
func syntheticCoupons(t *testing.T, p *indexPath, secid string, starts []time.Time, n int, accrual string, spread float64) []cashflowRow {
	t.Helper()
	var rows []cashflowRow
	for i := 0; i+1 < len(starts); i++ {
		s, e := starts[i], starts[i+1]
		if i+2 == len(starts) {
			rows = append(rows, projectionCoupon(secid, e, s, nil))
			continue
		}
		ws, ok1 := p.shiftBusinessDays(s, n)
		we, ok2 := p.shiftBusinessDays(e, n)
		avg, ok3 := p.windowRate(projectionBaseRuonia, accrual, ws, we)
		if !ok1 || !ok2 || !ok3 {
			t.Fatalf("synthetic window %s–%s unavailable", s.Format(dateLayout), e.Format(dateLayout))
		}
		rows = append(rows, projectionCoupon(secid, e, s, floatPtr(1000*(avg+spread)/100*float64(daysBetween(s, e))/365)))
	}
	return rows
}

func quarterStarts() []time.Time {
	return []time.Time{
		date(2025, time.March, 3), date(2025, time.June, 2), date(2025, time.September, 1), date(2025, time.December, 1),
		date(2026, time.March, 2), date(2026, time.June, 1), date(2026, time.September, 1), date(2026, time.December, 1),
		date(2027, time.March, 1),
	}
}

func syntheticRuoniaInput(t *testing.T, details string, n int, accrual string, spread float64) (couponProjectionInput, string) {
	t.Helper()
	calc := date(2026, time.December, 16)
	ruonia := waveRuonia(date(2025, time.January, 1), calc, 5)
	key := []projectionPoint{{Date: date(2025, time.January, 1), Value: 16}}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}
	base := testProjectionInput(t, calc, nil, key, ruonia, forecast, date(2026, time.December, 18))
	// Траектория должна покрыть будущий купон: перестроить с концом на последнем старте.
	p, err := buildIndexPath(indexPathInput{CalcDate: calc, KeyRate: key, Ruonia: ruonia,
		Meetings: []time.Time{date(2026, time.December, 18)}, Forecast: forecast, End: date(2027, time.March, 1)})
	if err != nil {
		t.Fatal(err)
	}
	base.Path = p
	bond := projectionBond{SecID: "SYN", FaceValue: 1000, CouponDetails: details,
		Rows: syntheticCoupons(t, p, "SYN", quarterStarts(), n, accrual, spread)}
	base.Bonds = []projectionBond{bond}
	return base, "SYN"
}

func singleOKRow(t *testing.T, rows []bondCouponProjectionRow) bondCouponProjectionRow {
	t.Helper()
	if len(rows) != 1 || rows[0].Status != projectionStatusOK {
		t.Fatalf("rows = %+v, want one ok row", rows)
	}
	return rows[0]
}

func TestOracleSelectsSame7ForLookbackCoupon(t *testing.T) {
	input, _ := syntheticRuoniaInput(t, "Ставка RUONIA", 7, projectionAccrualSimple, 0.5)
	row := singleOKRow(t, projectFloatingCoupons(input, input.CalcDate))
	if row.Window != projectionWindowSame7 || row.Accrual != projectionAccrualSimple || row.LagMode != projectionLagSame {
		t.Fatalf("model = %s/%s/%s, want same_7/simple/same", row.Window, row.Accrual, row.LagMode)
	}
	if !almostEqual(*row.SpreadPP, 0.5, 1e-9) || *row.FitErrorPP > 1e-9 {
		t.Fatalf("spread %.12f fit %.12f, want 0.5 and 0", *row.SpreadPP, *row.FitErrorPP)
	}
}

func TestOracleSelectsCompoundForIndexRuonia(t *testing.T) {
	input, _ := syntheticRuoniaInput(t, "Индекс RUONIA", 0, projectionAccrualCompound, 0.3)
	row := singleOKRow(t, projectFloatingCoupons(input, input.CalcDate))
	if row.Window != projectionWindowSame0 || row.Accrual != projectionAccrualCompound {
		t.Fatalf("model = %s/%s, want same_0/compound", row.Window, row.Accrual)
	}
	if !almostEqual(*row.SpreadPP, 0.3, 1e-9) {
		t.Fatalf("spread %.12f, want 0.3", *row.SpreadPP)
	}
}

func TestOracleNoCompoundWithoutIndexWord(t *testing.T) {
	input, _ := syntheticRuoniaInput(t, "Ставка RUONIA", 0, projectionAccrualCompound, 0.3)
	row := singleOKRow(t, projectFloatingCoupons(input, input.CalcDate))
	if row.Accrual != projectionAccrualSimple {
		t.Fatalf("accrual = %s, want simple without «индекс» in coupon_details", row.Accrual)
	}
}

func TestOracleTieBreakPrefersSimpler(t *testing.T) {
	calc := date(2026, time.April, 2)
	key := weekdaysPoints(date(2025, time.January, 1), calc, func(time.Time) float64 { return 14 })
	bond := projectionBond{
		SecID: "FLAT", FaceValue: 1000, CouponDetails: "Индекс RUONIA",
		Rows: []cashflowRow{
			projectionCoupon("FLAT", date(2025, time.October, 1), date(2025, time.July, 1), floatPtr(1000*0.15*92/365)),
			projectionCoupon("FLAT", date(2026, time.January, 1), date(2025, time.October, 1), floatPtr(1000*0.15*92/365)),
			projectionCoupon("FLAT", date(2026, time.April, 1), date(2026, time.January, 1), floatPtr(1000*0.15*90/365)),
			projectionCoupon("FLAT", date(2026, time.July, 1), date(2026, time.April, 1), nil),
		},
	}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.March, 20), Years: map[int]float64{2027: 14.0}}
	row := singleOKRow(t, projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{bond}, key, key, forecast, date(2026, time.April, 24)), calc))
	if row.Window != projectionWindowSame0 || row.Accrual != projectionAccrualSimple {
		t.Fatalf("model = %s/%s, want same_0/simple on a flat index", row.Window, row.Accrual)
	}
}

func TestOracleSkipsWindowsOutsidePath(t *testing.T) {
	calc := date(2014, time.May, 5)
	key := weekdaysPoints(date(2014, time.January, 1), calc, func(time.Time) float64 { return 5.5 })
	bond := projectionBond{
		SecID: "OLD", FaceValue: 1000, CouponDetails: "Ключевая ставка",
		Rows: []cashflowRow{
			projectionCoupon("OLD", date(2014, time.January, 1), date(2013, time.July, 1), floatPtr(30)),
			projectionCoupon("OLD", date(2014, time.April, 1), date(2014, time.January, 1), floatPtr(1000*0.065*90/365)),
			projectionCoupon("OLD", date(2014, time.July, 1), date(2014, time.April, 1), nil),
		},
	}
	forecast := &keyRateForecast{ReleaseDate: date(2014, time.April, 1), Years: map[int]float64{2015: 5.5}}
	rows := projectFloatingCoupons(testProjectionInput(t, calc, []projectionBond{bond}, key, key, forecast, date(2014, time.June, 6)), calc)
	row := singleOKRow(t, rows)
	if row.HistoryPeriods != 1 || !almostEqual(*row.SpreadPP, 1.0, 1e-9) {
		t.Fatalf("history %d spread %v, want 1 period inside path and spread 1.0", row.HistoryPeriods, *row.SpreadPP)
	}
}

func TestOraclePathConflictFlag(t *testing.T) {
	calc := date(2026, time.December, 17)
	key := weekdaysPoints(date(2026, time.January, 1), calc, func(time.Time) float64 { return 16 })
	p, err := buildIndexPath(indexPathInput{
		CalcDate: calc, KeyRate: key, Ruonia: key, Meetings: testCanonicalMeetings(),
		Futures: []keyRateFutureQuote{
			testFuture(date(2026, time.December, 18), 13.0, 10),
			testFuture(date(2027, time.February, 12), 12.0, 10),
		},
		Forecast: &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 14.0}},
		End:      date(2027, time.September, 1),
	})
	if err != nil {
		t.Fatal(err)
	}
	bond := projectionBond{
		SecID: "CONF", FaceValue: 1000, CouponDetails: "Ключевая ставка",
		Rows: []cashflowRow{
			projectionCoupon("CONF", date(2026, time.September, 1), date(2026, time.June, 1), floatPtr(1000*0.17*92/365)),
			projectionCoupon("CONF", date(2026, time.December, 1), date(2026, time.September, 1), floatPtr(1000*0.17*91/365)),
			projectionCoupon("CONF", date(2027, time.March, 1), date(2026, time.December, 1), nil),
			projectionCoupon("CONF", date(2027, time.June, 1), date(2027, time.March, 1), nil),
			projectionCoupon("CONF", date(2027, time.September, 1), date(2027, time.June, 1), nil),
		},
	}
	rows := projectFloatingCoupons(couponProjectionInput{CalcDate: calc, Bonds: []projectionBond{bond}, Path: p,
		HasForecast: true, Extended: true}, calc)
	byDate := map[string]bondCouponProjectionRow{}
	for _, r := range rows {
		byDate[r.CashflowDate.Format(dateLayout)] = r
	}
	if byDate["2027-03-01"].PathConflict {
		t.Fatal("window Dec–Mar ends before the conflict tail and must not be flagged")
	}
	if !byDate["2027-09-01"].PathConflict || byDate["2027-09-01"].Status != projectionStatusOK {
		t.Fatalf("window Jun–Sep row = %+v, want ok with path_conflict", byDate["2027-09-01"])
	}
}

func TestOracleExtendedFalseMatches114Candidates(t *testing.T) {
	got := projectionCandidates("Индекс RUONIA", false)
	want := []projectionCandidate{
		{Base: projectionBaseRuonia, Window: projectionWindowSame0, Accrual: projectionAccrualSimple},
		{Base: projectionBaseRuonia, Window: projectionWindowPrevious, Accrual: projectionAccrualSimple},
	}
	if len(got) != len(want) {
		t.Fatalf("candidates = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("candidates = %+v, want %+v", got, want)
		}
	}
	if n := len(projectionCandidates("", false)); n != 4 {
		t.Fatalf("empty details candidates = %d, want 4 (2 bases × 2 windows)", n)
	}
	if n := len(projectionCandidates("Индекс RUONIA", true)); n != 8 {
		t.Fatalf("extended «Индекс RUONIA» candidates = %d, want 8 (4 windows × 2 accruals)", n)
	}
	if n := len(projectionCandidates("ИПЦ", true)); n != 0 {
		t.Fatalf("CPI candidates = %d, want 0", n)
	}
}

// Полностью погашенный номинал с плавающим остатком (1000 − 343.4 − 275.21 − 381.39 ≈ 5.7e-14)
// равен нулю: иначе статус купона зависит от порядка суммирования (SQL ↔ Go, день ко дню).
func TestProjectionFaceAtStartFullyAmortizedIsZero(t *testing.T) {
	calc := date(2026, time.December, 17)
	rows := []cashflowRow{
		projectionAmort("FULL", date(2027, time.January, 15), 343.4),
		projectionAmort("FULL", date(2027, time.February, 15), 275.21),
		projectionAmort("FULL", date(2027, time.March, 3), 381.39),
	}
	if face := projectionFaceAtStart(calc, date(2027, time.March, 3), 1000, rows); face != 0 {
		t.Fatalf("face after full amortization = %g, want exactly 0", face)
	}
	if face := projectionFaceAtStart(calc, date(2027, time.February, 15), 1000, rows); math.Abs(face-381.39) > 1e-9 {
		t.Fatalf("face before last amortization = %g, want 381.39", face)
	}
}
