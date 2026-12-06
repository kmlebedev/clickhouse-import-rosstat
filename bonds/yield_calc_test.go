package bonds

import (
	"testing"
	"time"
)

func floatPtr(v float64) *float64 { return &v }

func TestEffectiveYieldKnownCashflow(t *testing.T) {
	settle := date(2026, time.January, 1)
	flows := []bondCashflow{{Date: date(2027, time.January, 1), Amount: 105}}
	got, err := effectiveYield(settle, 100, flows, 100)
	if err != nil {
		t.Fatal(err)
	}
	if !almostEqual(got, 5, 1e-6) {
		t.Fatalf("yield = %f, want 5", got)
	}
}

func TestComputeBondYieldBullet(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "TEST", Isin: "TEST", Board: "TQCB", ShortName: "тест",
		InstrumentType: "corporate_bond", Currency: "RUB", FaceValue: 1000,
		Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "TEST", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
		{SecID: "TEST", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "TEST", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade", TradeCount: 2})
	if got.CalculationStatus != "ok" {
		t.Fatalf("status = %q, want ok: %+v", got.CalculationStatus, got)
	}
	if got.YTM == nil || !almostEqual(*got.YTM, 10.25, 0.1) {
		t.Fatalf("ytm = %v, want ~10.25", got.YTM)
	}
	if got.YieldToPutOrMaturity == nil || !almostEqual(*got.YieldToPutOrMaturity, 10.25, 0.1) {
		t.Fatalf("chosen yield = %v, want ~10.25", got.YieldToPutOrMaturity)
	}
	if got.CashflowCount != 3 {
		t.Fatalf("cashflows = %d, want 3", got.CashflowCount)
	}
}

func TestComputeBondYieldPutTruncates(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "PUT", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
		{SecID: "PUT", Kind: "put", CashflowDate: date(2026, time.July, 1), Price: floatPtr(100)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(99), Source: "transaq_trade"})
	if got.YieldDateType != "put" || !got.YieldDate.Equal(date(2026, time.July, 1)) {
		t.Fatalf("yield date = %s/%s, want put 2026-07-01", got.YieldDateType, got.YieldDate)
	}
	if got.YTP == nil || !almostEqual(*got.YTP, 12.6, 0.1) {
		t.Fatalf("ytp = %v, want ~12.6 put yield", got.YTP)
	}
	if got.YTM == nil || !almostEqual(*got.YTM, 11.39, 0.1) {
		t.Fatalf("ytm = %v, want ~11.39", got.YTM)
	}
	if got.YieldToPutOrMaturity == nil || !almostEqual(*got.YieldToPutOrMaturity, *got.YTP, 1e-9) {
		t.Fatalf("chosen = %v, want ytp %v", got.YieldToPutOrMaturity, got.YTP)
	}
}

func TestComputeBondYieldAmortization(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "AMORT", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "AMORT", Kind: "coupon", CashflowDate: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "AMORT", Kind: "amortization", CashflowDate: date(2026, time.July, 1), Amount: floatPtr(500)},
		{SecID: "AMORT", Kind: "coupon", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(50)},
		{SecID: "AMORT", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(500)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.CalculationStatus != "ok" {
		t.Fatalf("status = %q: %+v", got.CalculationStatus, got)
	}
	if got.CashflowCount != 4 {
		t.Fatalf("cashflows = %d, want 4", got.CashflowCount)
	}
}

func TestComputeBondYieldFXAccrued(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "FX", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "USD",
		FaceValue: 1000, Maturity: date(2027, time.June, 29),
	}
	rows := []cashflowRow{
		{SecID: "FX", Kind: "coupon", CashflowDate: date(2026, time.December, 29), PeriodStart: date(2026, time.June, 29), Amount: floatPtr(38.23)},
		{SecID: "FX", Kind: "coupon", CashflowDate: date(2027, time.June, 29), PeriodStart: date(2026, time.December, 29), Amount: floatPtr(38.02)},
		{SecID: "FX", Kind: "maturity", CashflowDate: date(2027, time.June, 29), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.December, 6), meta, rows, bondPrice{Clean: floatPtr(101), Source: "transaq_trade"})
	wantAccrued := 38.23 * float64(daysBetween(date(2026, time.June, 29), date(2026, time.December, 6))) / float64(daysBetween(date(2026, time.June, 29), date(2026, time.December, 29)))
	if got.AccruedInterest == nil || !almostEqual(*got.AccruedInterest, wantAccrued, 0.01) {
		t.Fatalf("accrued = %v, want %.4f", got.AccruedInterest, wantAccrued)
	}
	if got.DirtyPrice == nil || !almostEqual(*got.DirtyPrice, 101*1000/100+wantAccrued, 0.01) {
		t.Fatalf("dirty = %v", got.DirtyPrice)
	}
}

func TestComputeBondYieldUnknownCoupon(t *testing.T) {
	meta := bondYieldMeta{SecID: "UNK", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB", FaceValue: 1000, Maturity: date(2027, time.January, 1)}
	rows := []cashflowRow{
		{SecID: "UNK", Kind: "coupon", CashflowDate: date(2026, time.July, 1), Amount: nil},
		{SecID: "UNK", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.CalculationStatus != "unknown_coupon" {
		t.Fatalf("status = %q, want unknown_coupon", got.CalculationStatus)
	}
	if got.YTM != nil {
		t.Fatalf("ytm = %v, want nil", *got.YTM)
	}
	if got.LiquidityStatus == "" || got.RiskLevel == "" {
		t.Fatalf("unknown_coupon row must keep liquidity/risk metadata: %+v", got)
	}
}

func TestComputeBondYieldNoPrice(t *testing.T) {
	meta := bondYieldMeta{SecID: "NP", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB", FaceValue: 1000, Maturity: date(2027, time.January, 1)}
	rows := []cashflowRow{
		{SecID: "NP", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
		{SecID: "NP", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.March, 1), meta, rows, bondPrice{})
	if got.CalculationStatus != "no_price" {
		t.Fatalf("status = %q, want no_price", got.CalculationStatus)
	}
	if got.AccruedInterest == nil || *got.AccruedInterest <= 0 {
		t.Fatalf("accrued = %v, want positive even without price", got.AccruedInterest)
	}
	if got.DirtyPrice != nil {
		t.Fatalf("dirty price = %v, want nil without price", *got.DirtyPrice)
	}
}

func TestComputeBondYieldRiskFlags(t *testing.T) {
	meta := bondYieldMeta{SecID: "RISK", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "USD", FaceValue: 1000, Maturity: date(2027, time.January, 1)}
	rows := []cashflowRow{
		{SecID: "RISK", Kind: "coupon", CashflowDate: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "RISK", Kind: "coupon", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(50)},
		{SecID: "RISK", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(50), Source: "transaq_trade"})
	if got.RiskLevel != "high" {
		t.Fatalf("risk level = %q, want high; flags=%q", got.RiskLevel, got.RiskFlags)
	}
}

func TestComputeBondYieldCallIsSeparateFromChosenYield(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "CALL", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "CALL", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
		{SecID: "CALL", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "CALL", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
		{SecID: "CALL", Kind: "call", CashflowDate: date(2026, time.July, 1), Price: floatPtr(100)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.YTC == nil {
		t.Fatal("ytc = nil, want call yield")
	}
	if got.YieldDateType != "maturity" {
		t.Fatalf("yield date type = %q, want maturity: call must not be chosen", got.YieldDateType)
	}
	if got.YieldToPutOrMaturity == nil || got.YTM == nil || !almostEqual(*got.YieldToPutOrMaturity, *got.YTM, 1e-9) {
		t.Fatalf("chosen = %v, want ytm %v", got.YieldToPutOrMaturity, got.YTM)
	}
}

func TestComputeBondYieldOfferPriceAssumed(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "PUTASSUMED", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "PUTASSUMED", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
		{SecID: "PUTASSUMED", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
		{SecID: "PUTASSUMED", Kind: "put", CashflowDate: date(2026, time.July, 1)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.YTP == nil {
		t.Fatal("ytp = nil, want put yield with assumed 100")
	}
	if !hasRiskFlag(got.RiskFlags, riskOfferAssumed) {
		t.Fatalf("risk flags = %v, want %s", got.RiskFlags, riskOfferAssumed)
	}
}

func TestComputeBondYieldIncompleteCouponSchedule(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "GAP", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "USD",
		FaceValue: 1000, Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "GAP", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.June, 1), Amount: floatPtr(50)},
		{SecID: "GAP", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.June, 15), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.CalculationStatus != "missing_schedule" {
		t.Fatalf("status = %q, want missing_schedule: %+v", got.CalculationStatus, got)
	}
	if got.YTM != nil {
		t.Fatalf("ytm = %v, want nil on incomplete coupon schedule", *got.YTM)
	}
	if !got.YieldDate.IsZero() || got.YieldDateType != "" {
		t.Fatalf("yield date = %s/%s, want empty when no yield", got.YieldDate, got.YieldDateType)
	}
}

func TestComputeBondYieldPutUsesScheduleUpToPut(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "PUTGAP", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "PUTGAP", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.June, 1), Amount: floatPtr(50)},
		{SecID: "PUTGAP", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
		{SecID: "PUTGAP", Kind: "put", CashflowDate: date(2026, time.July, 1), Price: floatPtr(100)},
	}
	got := computeBondYield(date(2026, time.June, 15), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.CalculationStatus != calcStatusOK {
		t.Fatalf("status = %q, want ok: %+v", got.CalculationStatus, got)
	}
	if got.YTM != nil {
		t.Fatalf("ytm = %v, want nil: coupons after put are unknown", *got.YTM)
	}
	if got.YTP == nil || got.YieldDateType != "put" {
		t.Fatalf("ytp = %v, date type = %q, want put", got.YTP, got.YieldDateType)
	}
}

func TestComputeBondYieldMissingCouponAfterSettle(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "GAP2", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.January, 1),
	}
	rows := []cashflowRow{
		{SecID: "GAP2", Kind: "coupon", CashflowDate: date(2026, time.January, 1), PeriodStart: date(2025, time.July, 1), Amount: floatPtr(50)},
		{SecID: "GAP2", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "GAP2", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.February, 1), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.CalculationStatus != calcStatusMissingSchedule || got.YTM != nil {
		t.Fatalf("status = %q, ytm = %v; want missing_schedule with nil YTM", got.CalculationStatus, got.YTM)
	}
}

func TestComputeBondYieldPutWithUnknownCouponsAfterPut(t *testing.T) {
	meta := bondYieldMeta{
		SecID: "PUTUNK", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.June, 1),
	}
	rows := []cashflowRow{
		{SecID: "PUTUNK", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
		{SecID: "PUTUNK", Kind: "put", CashflowDate: date(2026, time.July, 1), Price: floatPtr(100)},
		{SecID: "PUTUNK", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1)},
		{SecID: "PUTUNK", Kind: "maturity", CashflowDate: date(2027, time.June, 1), Amount: floatPtr(1000)},
	}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(100), Source: "transaq_trade"})
	if got.CalculationStatus != calcStatusOK {
		t.Fatalf("status = %q, want ok: %+v", got.CalculationStatus, got)
	}
	if got.YTP == nil || got.YieldDateType != "put" {
		t.Fatalf("ytp = %v, date type = %q, want put", got.YTP, got.YieldDateType)
	}
	if got.YTM != nil {
		t.Fatalf("ytm = %v, want nil: coupon after put is unknown", *got.YTM)
	}
}

func TestSettlementDateIsNextWeekday(t *testing.T) {
	for _, tc := range []struct{ calc, want time.Time }{
		{date(2026, time.December, 7), date(2026, time.December, 8)}, // Mon -> Tue
		{date(2026, time.December, 4), date(2026, time.December, 7)}, // Fri -> Mon
		{date(2026, time.December, 5), date(2026, time.December, 7)}, // Sat -> Mon
		{date(2026, time.December, 6), date(2026, time.December, 7)}, // Sun -> Mon
	} {
		if got := settlementDate(tc.calc); !got.Equal(tc.want) {
			t.Fatalf("settlementDate(%s) = %s, want %s", tc.calc.Format(dateLayout), got.Format(dateLayout), tc.want.Format(dateLayout))
		}
	}
}

func TestComputeBondYieldPutHorizonDurationAndWorst(t *testing.T) {
	meta := bondYieldMeta{SecID: "PUT", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2029, time.January, 1)}
	rows := []cashflowRow{
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2027, time.July, 1), PeriodStart: date(2027, time.January, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2028, time.January, 1), PeriodStart: date(2027, time.July, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2028, time.July, 1), PeriodStart: date(2028, time.January, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "coupon", CashflowDate: date(2029, time.January, 1), PeriodStart: date(2028, time.July, 1), Amount: floatPtr(50)},
		{SecID: "PUT", Kind: "maturity", CashflowDate: date(2029, time.January, 1), Amount: floatPtr(1000)},
		{SecID: "PUT", Kind: "put", CashflowDate: date(2027, time.January, 1), Price: floatPtr(100)},
	}
	// Цена выше номинала: к оферте доходность ниже, чем к погашению.
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{Clean: floatPtr(103), Source: "transaq_trade"})
	if got.CalculationStatus != "ok" || got.YTP == nil || got.YTM == nil || got.Duration == nil {
		t.Fatalf("result = %+v", got)
	}
	if !(*got.YTP < *got.YTM) {
		t.Fatalf("ytp %.4f must be below ytm %.4f for a premium bond", *got.YTP, *got.YTM)
	}
	if got.YTW == nil || !almostEqual(*got.YTW, *got.YTM, 1e-9) {
		t.Fatalf("ytw = %v, want ytm %.4f: put is the holder's option", got.YTW, *got.YTM)
	}
	if *got.Duration >= 1 {
		t.Fatalf("duration = %.4f, want < 1 year (to the put)", *got.Duration)
	}
	wantModified := *got.Duration / (1 + *got.YTP/100)
	if got.ModifiedDuration == nil || !almostEqual(*got.ModifiedDuration, wantModified, 1e-9) {
		t.Fatalf("modified duration = %v, want %.6f", got.ModifiedDuration, wantModified)
	}
}

func TestComputeBondYieldStalenessUsesCalcDate(t *testing.T) {
	meta := bondYieldMeta{SecID: "ST", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.January, 1), CalcDate: date(2026, time.December, 4)}
	rows := []cashflowRow{
		{SecID: "ST", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(50)},
		{SecID: "ST", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
	}
	price := bondPrice{Clean: floatPtr(100), Source: "transaq_trade", TradeCount: 5, Time: date(2026, time.December, 1)}
	// Пятница: расчёты в понедельник 7.12, но цене три дня от даты расчёта.
	got := computeBondYield(settlementDate(meta.CalcDate), meta, rows, price)
	for _, flag := range got.RiskFlags {
		if flag == riskPriceStale {
			t.Fatalf("price_stale must be measured from calc date, flags = %v", got.RiskFlags)
		}
	}
}

func floaterRows(secid string) []cashflowRow {
	return []cashflowRow{
		{SecID: secid, Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(80)},
		{SecID: secid, Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(80)},
		{SecID: secid, Kind: "coupon", CashflowDate: date(2027, time.July, 1), PeriodStart: date(2027, time.January, 1), Amount: floatPtr(80)},
		{SecID: secid, Kind: "maturity", CashflowDate: date(2027, time.July, 1), Amount: floatPtr(1000)},
	}
}

func hasFlag(flags []string, flag string) bool {
	for _, f := range flags {
		if f == flag {
			return true
		}
	}
	return false
}

func TestComputeBondYieldFloatingCouponAssumed(t *testing.T) {
	meta := bondYieldMeta{SecID: "FLT", Board: "TQOB", InstrumentType: "ofz_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2027, time.July, 1), CouponType: couponTypeFloating}
	price := bondPrice{Clean: floatPtr(100), Source: "transaq_trade", TradeCount: 10}
	got := computeBondYield(date(2026, time.January, 1), meta, floaterRows("FLT"), price)
	if got.CalculationStatus != "ok" || !hasFlag(got.RiskFlags, riskFloatingAssumed) || got.RiskLevel != riskLevelMedium {
		t.Fatalf("floater with projected coupons: status=%s flags=%v level=%s", got.CalculationStatus, got.RiskFlags, got.RiskLevel)
	}

	meta.CouponType = couponTypeFixed
	got = computeBondYield(date(2026, time.January, 1), meta, floaterRows("FIX"), price)
	if hasFlag(got.RiskFlags, riskFloatingAssumed) || got.RiskLevel != riskLevelLow {
		t.Fatalf("fixed bond must not be flagged: flags=%v level=%s", got.RiskFlags, got.RiskLevel)
	}

	meta.CouponType = couponTypeIndexed
	got = computeBondYield(date(2026, time.January, 1), meta, floaterRows("IDX"), price)
	if !hasFlag(got.RiskFlags, riskIndexedNominal) {
		t.Fatalf("linker must be flagged indexed_nominal: flags=%v", got.RiskFlags)
	}
}

func TestComputeBondYieldFloaterKnownToPutIsNotFlagged(t *testing.T) {
	meta := bondYieldMeta{SecID: "FLP", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB",
		FaceValue: 1000, Maturity: date(2028, time.July, 1), CouponType: couponTypeFloating}
	rows := []cashflowRow{
		{SecID: "FLP", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(80)},
		{SecID: "FLP", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: nil},
		{SecID: "FLP", Kind: "coupon", CashflowDate: date(2027, time.July, 1), PeriodStart: date(2027, time.January, 1), Amount: nil},
		{SecID: "FLP", Kind: "maturity", CashflowDate: date(2028, time.July, 1), Amount: floatPtr(1000)},
		{SecID: "FLP", Kind: "put", CashflowDate: date(2026, time.July, 5), Price: floatPtr(100)},
	}
	price := bondPrice{Clean: floatPtr(100), Source: "transaq_trade", TradeCount: 10}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, price)
	if got.CalculationStatus != "ok" || got.YTP == nil {
		t.Fatalf("floater to put: status=%s ytp=%v", got.CalculationStatus, got.YTP)
	}
	if hasFlag(got.RiskFlags, riskFloatingAssumed) {
		t.Fatalf("only the known coupon is inside the put horizon: flags=%v", got.RiskFlags)
	}
}
