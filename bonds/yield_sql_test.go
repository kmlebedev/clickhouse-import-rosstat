package bonds

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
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
		YTC           *float64 `json:"ytc"`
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
		assertPrice("ytc", got.YTC, c.Want.YTC)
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

func TestBondYieldSQLParityLive(t *testing.T) {
	if os.Getenv("BOND_SQL_PARITY") != "1" {
		t.Skip("set BOND_SQL_PARITY=1 and CLICKHOUSE_URL for live SQL parity")
	}
	dsn := os.Getenv("CLICKHOUSE_URL")
	if dsn == "" {
		t.Fatal("CLICKHOUSE_URL is not set")
	}
	ctx := context.Background()
	options, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		t.Fatal("CLICKHOUSE_URL parse failed")
	}
	admin, err := clickhouse.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	db := fmt.Sprintf("bond_sql_parity_%d", time.Now().UnixNano())
	if err = admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+db) }()
	parityOpts := *options
	parityOpts.Auth.Database = db
	conn, err := clickhouse.Open(&parityOpts)
	if err != nil {
		t.Fatal(err)
	}
	if err = conn.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	ddl := `CREATE TABLE v_bond_cashflow_calendar (
		secid String, isin String, board String, short_name String, instrument_type String,
		currency String, coupon_type String, face_value Float64, list_level String,
		kind String, date Date, period_start Nullable(Date), amount Nullable(Float64), price Nullable(Float64)
	) ENGINE = MergeTree ORDER BY (secid, date, kind)`
	if err = conn.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	tradeDDL := `CREATE TABLE transaq_trades (
		sec_code String, board String, price Float64, time DateTime('Europe/Moscow')
	) ENGINE = ReplacingMergeTree(time) ORDER BY (sec_code, board, time)`
	if err = conn.Exec(ctx, tradeDDL); err != nil {
		t.Fatal(err)
	}

	body, err := os.ReadFile(filepath.Join("testdata", "yield_golden.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []goldenFixture
	if err = json.Unmarshal(body, &cases); err != nil {
		t.Fatal(err)
	}
	cfBatch, err := conn.PrepareBatch(ctx, "INSERT INTO v_bond_cashflow_calendar")
	if err != nil {
		t.Fatal(err)
	}
	trBatch, err := conn.PrepareBatch(ctx, "INSERT INTO transaq_trades")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for _, c := range cases {
		for _, r := range c.Rows {
			var periodStart any
			if r.PeriodStart != "" {
				periodStart = mustParseDate(t, r.PeriodStart)
			}
			if err = cfBatch.Append(c.SecID, c.SecID, c.Board, c.Name, "corporate_bond",
				"RUB", "fixed", c.FaceValue, "2", r.Kind, mustParseDate(t, r.Date), periodStart, r.Amount, r.Price); err != nil {
				t.Fatal(err)
			}
		}
		if c.CleanPrice != nil {
			if err = trBatch.Append(c.SecID, c.Board, *c.CleanPrice, now); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err = cfBatch.Send(); err != nil {
		t.Fatal(err)
	}
	if err = trBatch.Send(); err != nil {
		t.Fatal(err)
	}

	query := bondYieldCalcQuery(time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC), false, true, false, false)
	rows, err := conn.Query(ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]bondYieldRow)
	for rows.Next() {
		row, scanErr := scanBondYieldSQLRow(rows)
		if scanErr != nil {
			t.Fatal(scanErr)
		}
		got[row.SecID] = row
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if len(got) != len(cases) {
		t.Fatalf("SQL rows = %d, want %d", len(got), len(cases))
	}
	for _, c := range cases {
		row, ok := got[c.SecID]
		if !ok {
			t.Fatalf("%s: missing SQL row", c.Name)
		}
		if row.CalculationStatus != c.Want.Status {
			t.Fatalf("%s: SQL status = %q, want %q", c.Name, row.CalculationStatus, c.Want.Status)
		}
		checkSQLFloat := func(field string, got, want *float64) {
			t.Helper()
			if (got == nil) != (want == nil) {
				t.Fatalf("%s: SQL %s = %v, want %v", c.Name, field, got, want)
			}
			if got != nil && !almostEqual(*got, *want, 1e-6) {
				t.Fatalf("%s: SQL %s = %.9f, want %.9f", c.Name, field, *got, *want)
			}
		}
		checkSQLFloat("ytm", row.YTM, c.Want.YTM)
		checkSQLFloat("ytp", row.YTP, c.Want.YTP)
		checkSQLFloat("ytc", row.YTC, c.Want.YTC)
		checkSQLFloat("ytw", row.YTW, c.Want.YTW)
		checkSQLFloat("duration", row.Duration, c.Want.Duration)
		checkSQLFloat("accrued", row.AccruedInterest, c.Want.Accrued)
		if row.YieldDateType != c.Want.YieldDateType {
			t.Fatalf("%s: SQL yield_date_type = %q, want %q", c.Name, row.YieldDateType, c.Want.YieldDateType)
		}
	}
}
