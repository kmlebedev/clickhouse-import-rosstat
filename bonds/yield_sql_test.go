package bonds

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBondYieldCalcQueryContract(t *testing.T) {
	q := bondYieldCalcQuery(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), true, true, true, true)
	for _, want := range []string{
		"toDate('2026-12-14')",
		"arrayFold", "range(60)", "isFinite", "pow(1 +",
		"groupArray", "arraySort",
		"missing_schedule", "unknown_coupon", "missing_accrued", "no_solution",
		"unsupported_perpetual", "no_price",
		"settle_date", "lot_size", "buy_price", "buy_yield_to_put_or_maturity",
		"coupon_due_30d", "principal_due_30d", "fits_horizon_30d",
		"offer_price_assumed", "risk_flags",
	} {
		if !strings.Contains(q, want) {
			t.Fatalf("SQL query does not contain %q", want)
		}
	}
}

func TestBondYieldCalcQueryEmptyTransaq(t *testing.T) {
	q := bondYieldCalcQuery(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), false, false, false, false)
	for _, want := range []string{"secmeta AS", "trades AS", "quotes AS", "candles AS", "WHERE 0"} {
		if !strings.Contains(q, want) {
			t.Fatalf("empty-source query does not contain %q", want)
		}
	}
	if strings.Contains(q, "FROM transaq_trades") || strings.Contains(q, "FROM transaq_quotes") {
		t.Fatal("empty-source query still references absent transaq tables")
	}
}

type goldenFixture struct {
	Name       string   `json:"name"`
	SecID      string   `json:"secid"`
	Board      string   `json:"board"`
	FaceValue  float64  `json:"face_value"`
	Maturity   string   `json:"maturity"`
	CleanPrice *float64 `json:"clean_price"`
	Rows       []struct {
		Kind        string   `json:"kind"`
		Date        string   `json:"date"`
		PeriodStart string   `json:"period_start"`
		Amount      *float64 `json:"amount"`
		Price       *float64 `json:"price"`
	} `json:"rows"`
	Want struct {
		Status        string   `json:"status"`
		YTM           *float64 `json:"ytm"`
		YTP           *float64 `json:"ytp"`
		YTW           *float64 `json:"ytw"`
		Duration      *float64 `json:"duration"`
		Accrued       *float64 `json:"accrued"`
		YieldDateType string   `json:"yield_date_type"`
	} `json:"want"`
}

func TestBondYieldGoldenFixtureMatchesOracle(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("testdata", "yield_golden.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []goldenFixture
	if err = json.Unmarshal(body, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) < 5 {
		t.Fatalf("golden cases = %d, want >= 5", len(cases))
	}
	settle := date(2026, time.January, 1)
	for _, c := range cases {
		meta := bondYieldMeta{
			SecID: c.SecID, Board: c.Board, InstrumentType: "corporate_bond",
			Currency: "RUB", FaceValue: c.FaceValue, Maturity: mustParseDate(t, c.Maturity),
		}
		var rows []cashflowRow
		for _, r := range c.Rows {
			row := cashflowRow{
				SecID: c.SecID, Kind: r.Kind, CashflowDate: mustParseDate(t, r.Date),
				Amount: r.Amount, Price: r.Price,
			}
			if r.PeriodStart != "" {
				row.PeriodStart = mustParseDate(t, r.PeriodStart)
			}
			rows = append(rows, row)
		}
		got := computeBondYield(settle, meta, rows, bondPrice{Clean: c.CleanPrice, Source: priceSourceTrade, TradeCount: 2})
		if got.CalculationStatus != c.Want.Status {
			t.Fatalf("%s: status = %q, want %q", c.Name, got.CalculationStatus, c.Want.Status)
		}
		assertPrice := func(field string, got, want *float64) {
			t.Helper()
			if (got == nil) != (want == nil) {
				t.Fatalf("%s: %s = %v, want %v", c.Name, field, got, want)
			}
			if got != nil && !almostEqual(*got, *want, 1e-9) {
				t.Fatalf("%s: %s = %v, want %v", c.Name, field, *got, *want)
			}
		}
		assertPrice("ytm", got.YTM, c.Want.YTM)
		assertPrice("ytp", got.YTP, c.Want.YTP)
		assertPrice("ytw", got.YTW, c.Want.YTW)
		assertPrice("duration", got.Duration, c.Want.Duration)
		assertPrice("accrued", got.AccruedInterest, c.Want.Accrued)
		if got.YieldDateType != c.Want.YieldDateType {
			t.Fatalf("%s: yield_date_type = %q, want %q", c.Name, got.YieldDateType, c.Want.YieldDateType)
		}
	}
}

func mustParseDate(t *testing.T, value string) time.Time {
	t.Helper()
	d, err := time.Parse("2006-01-02", value)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
