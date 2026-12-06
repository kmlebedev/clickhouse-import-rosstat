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
}

func TestComputeBondYieldNoPrice(t *testing.T) {
	meta := bondYieldMeta{SecID: "NP", Board: "TQCB", InstrumentType: "corporate_bond", Currency: "RUB", FaceValue: 1000, Maturity: date(2027, time.January, 1)}
	rows := []cashflowRow{{SecID: "NP", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)}}
	got := computeBondYield(date(2026, time.January, 1), meta, rows, bondPrice{})
	if got.CalculationStatus != "no_price" {
		t.Fatalf("status = %q, want no_price", got.CalculationStatus)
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
