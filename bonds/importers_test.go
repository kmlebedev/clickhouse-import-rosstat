package bonds

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kmlebedev/clickhouse-import-rosstat/chimport"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
)

func TestMoexBondCashflowsDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"secid LowCardinality(String)",
		"kind LowCardinality(String)",
		"board LowCardinality(String),\n    list_level LowCardinality(String),",
		"cashflow_date Date",
		"period_start Nullable(Date)",
		"amount Nullable(Float64)",
		"amount_rub Nullable(Float64)",
		"price Nullable(Float64)",
		"issue_hash String",
		"currency LowCardinality(String),\n    coupon_type LowCardinality(String),\n    bond_type LowCardinality(String),\n    bond_subtype LowCardinality(String),\n    coupon_details LowCardinality(String),\n    coupon_percent Nullable(Float64),\n    face_value Float64,",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (secid, kind, cashflow_date, offer_type)",
	} {
		if !strings.Contains(moexBondCashflowsDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, moexBondCashflowsDdl)
		}
	}
}

func TestMoexBondCashflowsName(t *testing.T) {
	if got := (&moexBondCashflows{}).Name(); got != moexBondCashflowsTable {
		t.Fatalf("Name() = %q, want %q", got, moexBondCashflowsTable)
	}
}

func TestMoexBondCashflowsRegisteredOnce(t *testing.T) {
	var found int
	for _, stat := range chimport.Stats {
		if stat.Name() == moexBondCashflowsTable {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("moex_bond_cashflows registered %d times, want 1", found)
	}
	if len(bondImporters) != 4 {
		t.Fatalf("package registry = %d importers, want 4", len(bondImporters))
	}
}

func TestBondCashflowView(t *testing.T) {
	if vBondCashflowCalendar.Name != "v_bond_cashflow_calendar" {
		t.Fatalf("view name = %q", vBondCashflowCalendar.Name)
	}
	if len(vBondCashflowCalendar.Tables) == 0 || vBondCashflowCalendar.Tables[0] != moexBondCashflowsTable {
		t.Fatalf("view tables = %v", vBondCashflowCalendar.Tables)
	}
	if !strings.Contains(vBondCashflowCalendar.Select, "FROM moex_bond_cashflows AS c FINAL") {
		t.Fatalf("view reads not only the raw table:\n%s", vBondCashflowCalendar.Select)
	}
	if !strings.Contains(vBondCashflowCalendar.Select, "max(updated_at) AS latest_updated_at") {
		t.Fatalf("view does not hide stale schedule versions by updated_at:\n%s", vBondCashflowCalendar.Select)
	}
	if !strings.Contains(vBondCashflowCalendar.Select, "c.updated_at = l.latest_updated_at") {
		t.Fatalf("view does not join the latest fetch:\n%s", vBondCashflowCalendar.Select)
	}
	if !strings.Contains(vBondCashflowCalendar.Select, "c.list_level") {
		t.Fatalf("view does not expose list_level:\n%s", vBondCashflowCalendar.Select)
	}
	for _, field := range []string{"c.bond_type", "c.bond_subtype", "c.coupon_details", "c.coupon_percent"} {
		if !strings.Contains(vBondCashflowCalendar.Select, field) {
			t.Fatalf("view does not expose %s:\n%s", field, vBondCashflowCalendar.Select)
		}
	}
	if strings.Contains(vBondCashflowCalendar.Select, "FROM cbr_") || strings.Contains(vBondCashflowCalendar.Select, "FROM transaq_") {
		t.Fatalf("view reads a raw source:\n%s", vBondCashflowCalendar.Select)
	}
	if len(vBondCashflowCalendar.Columns) == 0 {
		t.Fatal("view has no column comments")
	}
}

func TestDaguStepMatchesImporterName(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("..", "dagu", "bonds.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	if !strings.Contains(text, "id: "+moexBondCashflowsTable) {
		t.Fatalf("dagu step id missing:\n%s", text)
	}
	if !strings.Contains(text, "CLICKHOUSE_IMPORT_STAT="+moexBondCashflowsTable) {
		t.Fatalf("dagu env missing importer name:\n%s", text)
	}
	if !strings.Contains(text, "id: "+bondYieldImporter) {
		t.Fatalf("dagu step id missing for %s:\n%s", bondYieldImporter, text)
	}
	if !strings.Contains(text, "CLICKHOUSE_IMPORT_STAT="+bondYieldImporter) {
		t.Fatalf("dagu env missing importer name %s:\n%s", bondYieldImporter, text)
	}
	if !strings.Contains(text, "id: "+bondLiquidityImporter) {
		t.Fatalf("dagu step id missing for %s:\n%s", bondLiquidityImporter, text)
	}
	if !strings.Contains(text, "CLICKHOUSE_IMPORT_STAT="+bondLiquidityImporter) {
		t.Fatalf("dagu env missing importer name %s:\n%s", bondLiquidityImporter, text)
	}
}

func TestReadScheduleStatesQueryHasNoAggregateAliasCollision(t *testing.T) {
	for _, want := range []string{
		"argMax(issue_hash, updated_at) AS latest_hash",
		"max(updated_at) AS latest_updated_at",
	} {
		if !strings.Contains(readScheduleStatesQuery, want) {
			t.Fatalf("cache query does not contain %q:\n%s", want, readScheduleStatesQuery)
		}
	}
	if strings.Contains(readScheduleStatesQuery, "AS updated_at") {
		t.Fatalf("cache query aliases max(updated_at) back to updated_at and ClickHouse nests aggregates:\n%s", readScheduleStatesQuery)
	}
}

func TestFetchBoardAndBondizationOverHTTP(t *testing.T) {
	boardBody, err := os.ReadFile(filepath.Join("testdata", "tqcb_securities.json"))
	if err != nil {
		t.Fatal(err)
	}
	bondizationBody, err := os.ReadFile(filepath.Join("testdata", "bondization_ru000a1056u0.json"))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "bondization") {
			// ISS по умолчанию отдаёт не больше 20 строк на блок.
			if r.URL.Query().Get("limit") != "unlimited" {
				http.Error(w, "bondization without limit=unlimited", http.StatusBadRequest)
				return
			}
			_, _ = w.Write(bondizationBody)
			return
		}
		_, _ = w.Write(boardBody)
	}))
	defer server.Close()

	old := moexBondBaseURLVar
	moexBondBaseURLVar = server.URL
	defer func() { moexBondBaseURLVar = old }()

	securities, err := fetchBoard(context.Background(), boardTQCB, date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	if len(securities) != 3 {
		t.Fatalf("securities = %d, want 3", len(securities))
	}
	blocks, err := fetchBondization(context.Background(), "RU000A1056U0")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks["coupons"].Data) != 10 || len(blocks["amortizations"].Data) != 1 {
		t.Fatalf("bondization blocks = coupons %d, amortizations %d", len(blocks["coupons"].Data), len(blocks["amortizations"].Data))
	}
}

func TestBondYieldDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"date Date",
		"secid LowCardinality(String)",
		"currency LowCardinality(String),\n    coupon_type LowCardinality(String),",
		"maturity_date Nullable(Date)",
		"yield_date_type LowCardinality(String)",
		"clean_price Nullable(Float64)",
		"accrued_interest Nullable(Float64)",
		"ytm Nullable(Float64)",
		"yield_to_put_or_maturity Nullable(Float64)",
		"duration Nullable(Float64)",
		"spread_bp Nullable(Float64)",
		"avg_daily_turnover_7d Nullable(Float64)",
		"risk_flags String",
		"calculation_status LowCardinality(String)",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (date, secid)",
	} {
		if !strings.Contains(bondYieldDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, bondYieldDdl)
		}
	}
}

func TestBondYieldNameAndRegistration(t *testing.T) {
	if got := (&bondYield{}).Name(); got != bondYieldImporter {
		t.Fatalf("Name() = %q, want %q", got, bondYieldImporter)
	}
	var found int
	for _, stat := range chimport.Stats {
		if stat.Name() == bondYieldImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("%s registered %d times, want 1", bondYieldImporter, found)
	}
}

func TestBondYieldViews(t *testing.T) {
	if vBondYield.Name != "v_bond_yield" {
		t.Fatalf("view name = %q", vBondYield.Name)
	}
	if !strings.Contains(vBondYield.Select, "FROM bond_yield_daily AS y FINAL") {
		t.Fatalf("base view does not read its derived table:\n%s", vBondYield.Select)
	}
	if strings.Contains(vBondYield.Select, "FROM transaq_") ||
		strings.Contains(vBondYield.Select, "FROM v_bond_cashflow_calendar") {
		t.Fatalf("base view reads a source instead of bond_yield_daily:\n%s", vBondYield.Select)
	}
	if !strings.Contains(vBondYield.Select, "max(date) AS date") {
		t.Fatalf("base view does not pick the latest date per secid:\n%s", vBondYield.Select)
	}
	if !strings.Contains(vBondYield.Select, "avg_daily_turnover_7d") {
		t.Fatalf("base view does not expose avg_daily_turnover_7d:\n%s", vBondYield.Select)
	}

	if !strings.Contains(vCorporateFxBondYield.Select, "FROM v_bond_yield") {
		t.Fatalf("fx view does not read v_bond_yield:\n%s", vCorporateFxBondYield.Select)
	}
	for _, want := range []string{"board = 'TQCB'", "currency NOT IN ('', 'RUB')",
		"instrument_type = 'corporate_bond'", "maturity_date IS NULL OR maturity_date > today()"} {
		if !strings.Contains(vCorporateFxBondYield.Select, want) {
			t.Fatalf("fx view does not contain %q:\n%s", want, vCorporateFxBondYield.Select)
		}
	}

	if !strings.Contains(vCorporateFxBondTop.Select, "FROM v_corporate_fx_bond_yield") {
		t.Fatalf("top view does not read the fx view:\n%s", vCorporateFxBondTop.Select)
	}
	for _, want := range []string{
		"calculation_status = 'ok'",
		"liquidity_status IN ('traded', 'quoted', 'daily')",
		"ORDER BY yield_to_put_or_maturity DESC, trade_count DESC",
		"AS rank",
	} {
		if !strings.Contains(vCorporateFxBondTop.Select, want) {
			t.Fatalf("top view does not contain %q:\n%s", want, vCorporateFxBondTop.Select)
		}
	}

	for _, view := range []util.View{vBondYield, vCorporateFxBondYield, vCorporateFxBondTop} {
		if len(view.Columns) == 0 {
			t.Fatalf("view %s has no column comments", view.Name)
		}
		if len(view.Tables) == 0 {
			t.Fatalf("view %s has no dependency tables", view.Name)
		}
	}
}

func TestBondYieldSeriesCatalog(t *testing.T) {
	meta := bondYieldSeriesMeta()
	if len(meta) != 18 {
		t.Fatalf("series = %d, want 18", len(meta))
	}
	seen := make(map[string]bool, len(meta))
	for _, row := range meta {
		if row.Source != bondYieldTable || row.Frequency != "D" || row.Origin == "" || row.Description == "" {
			t.Fatalf("incomplete series meta: %+v", row)
		}
		if seen[row.Series] {
			t.Fatalf("duplicate series %q", row.Series)
		}
		seen[row.Series] = true
	}
	for _, series := range []string{"ytm", "ytp", "ytw", "yield_to_put_or_maturity", "clean_price", "accrued_interest",
		"buy_ytm", "buy_ytp", "buy_ytw", "buy_yield_to_put_or_maturity", "avg_daily_turnover_7d"} {
		if !seen[series] {
			t.Fatalf("series %q missing", series)
		}
	}
}

func TestSelectBondPricePriority(t *testing.T) {
	bid, ask := 100.8, 101.2
	trade := map[string]transaqTradePrice{
		"BOND|TQCB": {Price: 99.5, Time: date(2026, time.December, 5), TradeCount: 4},
	}
	quotes := map[string]transaqQuotePrice{
		"BOND|TQCB": {Bid: &bid, Ask: &ask, Time: date(2026, time.December, 5)},
	}
	candles := map[string]transaqCandlePrice{
		"BOND": {Close: 100.5, Time: date(2026, time.December, 5)},
	}

	got, _ := selectBondPrice("BOND", boardTQCB, trade, quotes, candles)
	if got.Source != priceSourceTrade || got.Clean == nil || *got.Clean != 99.5 || got.TradeCount != 4 {
		t.Fatalf("trade priority = %+v", got)
	}
	got, _ = selectBondPrice("BOND", boardTQCB, nil, quotes, candles)
	if got.Source != priceSourceQuote || got.Clean == nil || *got.Clean != 101 || got.Bid == nil || got.Ask == nil {
		t.Fatalf("quote priority = %+v", got)
	}
	crossedBid, crossedAsk := 101.5, 101.0
	crossed := map[string]transaqQuotePrice{
		"BOND|TQCB": {Bid: &crossedBid, Ask: &crossedAsk, Time: date(2026, time.December, 5)},
	}
	got, _ = selectBondPrice("BOND", boardTQCB, nil, crossed, candles)
	if got.Source != priceSourceCandle {
		t.Fatalf("crossed book must fall back to candle, got %+v", got)
	}
	got, _ = selectBondPrice("BOND", boardTQCB, nil, nil, candles)
	if got.Source != priceSourceCandle || got.Clean == nil || *got.Clean != 100.5 {
		t.Fatalf("candle priority = %+v", got)
	}
	got, _ = selectBondPrice("BOND", boardTQCB, nil, nil, nil)
	if got.Source != "" || got.Clean != nil {
		t.Fatalf("no price = %+v", got)
	}
}

func TestTransaqCurrency(t *testing.T) {
	tests := []struct {
		currency, want string
	}{
		{"USD", "USD"},
		{"cny", "CNY"},
		{"sur", "RUB"},
		{"RUR", "RUB"},
		{"840", ""},
		{"", ""},
	}
	for _, test := range tests {
		if got := transaqCurrency(test.currency); got != test.want {
			t.Fatalf("transaqCurrency(%q) = %q, want %q", test.currency, got, test.want)
		}
	}
}

func TestBuildBondYieldRowsUsesTransaqCurrencyAndPrice(t *testing.T) {
	settle := date(2026, time.January, 1)
	universe := cashflowUniverse{
		Meta: map[string]cashflowMeta{
			"BOND": {
				Isin: "RU000TEST01", Board: boardTQCB, ShortName: "тест",
				InstrumentType: "corporate_bond", Currency: "RUB", FaceValue: 1000,
			},
		},
		Rows: map[string][]cashflowRow{
			"BOND": {
				{SecID: "BOND", Kind: "coupon", CashflowDate: date(2026, time.July, 1), PeriodStart: date(2026, time.January, 1), Amount: floatPtr(50)},
				{SecID: "BOND", Kind: "coupon", CashflowDate: date(2027, time.January, 1), PeriodStart: date(2026, time.July, 1), Amount: floatPtr(50)},
				{SecID: "BOND", Kind: "maturity", CashflowDate: date(2027, time.January, 1), Amount: floatPtr(1000)},
				{SecID: "BOND", Kind: "put", CashflowDate: date(2026, time.July, 1), Price: floatPtr(100)},
			},
		},
	}
	securities := map[string]transaqSecurityMeta{"BOND|TQCB": {Currency: "USD"}}
	trades := map[string]transaqTradePrice{
		"BOND|TQCB": {Price: 99, Time: settle, TradeCount: 5},
	}
	rows := buildBondYieldRows(settle, settle, settle, universe, securities, trades, nil, nil)
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if row.Currency != "USD" {
		t.Fatalf("currency = %q, want Transaq USD over MOEX RUB", row.Currency)
	}
	if row.CalculationStatus != calcStatusOK || row.YTM == nil || row.YTP == nil {
		t.Fatalf("calculation = %+v", row)
	}
	if row.PriceSource != priceSourceTrade || row.CleanPrice == nil || *row.CleanPrice != 99 || row.TradeCount != 5 {
		t.Fatalf("price = %+v", row)
	}
	if !row.PutDate.Equal(date(2026, time.July, 1)) || row.YieldDateType != "put" {
		t.Fatalf("put = %s/%s", row.PutDate, row.YieldDateType)
	}
	if row.MaturityDate.IsZero() || !row.MaturityDate.Equal(date(2027, time.January, 1)) {
		t.Fatalf("maturity = %s", row.MaturityDate)
	}
}

func TestBondTypeMigrationsKeepDDLOrder(t *testing.T) {
	for name, tc := range map[string]struct {
		stmt string
		want []string
	}{
		"moex_bond_cashflows bond_type": {
			stmt: moexBondCashflowsMigrateBondType,
			want: []string{"ADD COLUMN IF NOT EXISTS bond_type LowCardinality(String)", "AFTER coupon_type"},
		},
		"moex_bond_cashflows bond_subtype": {
			stmt: moexBondCashflowsMigrateBondSubtype,
			want: []string{"ADD COLUMN IF NOT EXISTS bond_subtype LowCardinality(String)", "AFTER bond_type"},
		},
		"moex_bond_cashflows coupon_details": {
			stmt: moexBondCashflowsMigrateCouponDetails,
			want: []string{"ADD COLUMN IF NOT EXISTS coupon_details LowCardinality(String)", "AFTER bond_subtype"},
		},
		"moex_bond_cashflows coupon_percent": {
			stmt: moexBondCashflowsMigrateCouponPercent,
			want: []string{"ADD COLUMN IF NOT EXISTS coupon_percent Nullable(Float64)", "AFTER coupon_details"},
		},
	} {
		for _, want := range tc.want {
			if !strings.Contains(tc.stmt, want) {
				t.Fatalf("%s migration %q does not contain %q", name, tc.stmt, want)
			}
		}
	}
}

func TestCouponTypeMigrationsKeepDDLOrder(t *testing.T) {
	for name, stmt := range map[string]string{
		"moex_bond_cashflows": moexBondCashflowsMigrateCouponType,
		"bond_yield_daily":    bondYieldMigrateCouponType,
	} {
		for _, want := range []string{"ADD COLUMN IF NOT EXISTS coupon_type LowCardinality(String)", "AFTER currency"} {
			if !strings.Contains(stmt, want) {
				t.Fatalf("%s migration %q does not contain %q", name, stmt, want)
			}
		}
	}
	for _, view := range []string{vBondCashflowCalendar.Select, vBondYield.Select, vCorporateFxBondYield.Select} {
		if !strings.Contains(view, "coupon_type") {
			t.Fatalf("view does not expose coupon_type:\n%s", view)
		}
	}
}
