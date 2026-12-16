package bonds

import (
	"testing"
	"time"
)

func TestCouponProjectionKeyRatePath(t *testing.T) {
	calc := date(2026, time.December, 16)
	actual := []projectionPoint{
		{Date: date(2026, time.January, 1), Value: 16},
		{Date: date(2026, time.September, 1), Value: 14},
	}
	forecast := &keyRateForecast{
		ReleaseDate: date(2026, time.November, 5),
		MeetingDate: date(2026, time.October, 23),
		Years:       map[int]float64{2027: 13.0, 2028: 9.5, 2029: 8.0},
	}
	path := computeKeyRatePath(calc, actual, 14, date(2026, time.December, 18), forecast)
	cases := []struct {
		day  time.Time
		want float64
	}{
		{date(2026, time.December, 17), 14},
		{date(2026, time.December, 18), 14},
		{date(2027, time.July, 1), 13},
		{date(2028, time.July, 1), 9.5},
		{date(2029, time.July, 1), 8},
		{date(2030, time.July, 1), 8},
	}
	for _, tc := range cases {
		if got := path.valueOn(tc.day); !almostEqual(got, tc.want, 0.001) {
			t.Fatalf("key rate on %s = %.4f, want %.4f", tc.day.Format(dateLayout), got, tc.want)
		}
	}
	// Between anchors 2027-07-01 (13) and 2028-07-01 (9.5) the path is linear.
	mid := date(2028, time.January, 1)
	got := path.valueOn(mid)
	if got >= 13 || got <= 9.5 {
		t.Fatalf("key rate on %s = %.4f, want between 13 and 9.5", mid.Format(dateLayout), got)
	}
}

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
	rows := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{bond},
		KeyRate: keyRate, Ruonia: ruonia, Forecast: forecast,
		NextMeeting: date(2026, time.December, 18),
	}, calc)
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
	rows := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{bond},
		KeyRate: keyRate, Ruonia: ruonia, Forecast: forecast,
		NextMeeting: date(2026, time.October, 23),
	}, calc)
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
	rows := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{bond},
		KeyRate: keyRate, Ruonia: keyRate, Forecast: forecast,
		NextMeeting: date(2026, time.April, 24),
	}, calc)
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
	rows := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{known, ipc, noHistory},
		KeyRate: keyRate, Ruonia: keyRate, Forecast: forecast,
		NextMeeting: date(2026, time.December, 18),
	}, calc)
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

	noForecast := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{known},
		KeyRate: keyRate, Ruonia: keyRate, NextMeeting: date(2026, time.December, 18),
	}, calc)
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
	rows := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{highError, fallback},
		KeyRate: keyRate, Ruonia: keyRate, Forecast: forecast,
		NextMeeting: date(2026, time.December, 18),
	}, calc)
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
	rows := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{bond},
		KeyRate: keyRate, Ruonia: keyRate, Forecast: forecast,
		NextMeeting: date(2026, time.October, 23),
	}, calc)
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
	rows := projectFloatingCoupons(couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{bond},
		KeyRate: keyRate, Ruonia: keyRate, Forecast: forecast,
		NextMeeting: date(2026, time.December, 18),
	}, calc)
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
	input := couponProjectionInput{
		CalcDate: calc, Bonds: []projectionBond{bond},
		KeyRate: keyRate, Ruonia: keyRate, Forecast: forecast,
		NextMeeting: date(2026, time.December, 18),
	}
	rows := projectFloatingCoupons(input, calc)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2: %+v", len(rows), rows)
	}
	idx := newProjectionIndex(input, 14)
	firstAvg, ok := idx.average(projectionBaseKeyRate, date(2027, time.March, 1), date(2027, time.June, 1))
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
