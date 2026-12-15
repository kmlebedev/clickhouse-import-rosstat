package bonds

import (
	"strings"
	"testing"
	"time"

	"github.com/kmlebedev/clickhouse-import-rosstat/chimport"
)

func TestBondLiquidityDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"date Date",
		"sec_code LowCardinality(String)",
		"board LowCardinality(String)",
		"instrument_type LowCardinality(String)",
		"currency LowCardinality(String)",
		"bid Nullable(Float64)",
		"ask Nullable(Float64)",
		"mid Nullable(Float64)",
		"spread_bp Nullable(Float64)",
		"turnover Nullable(Float64)",
		"trade_count UInt32",
		"avg_trade_size Nullable(Float64)",
		"max_trade_size Nullable(Float64)",
		"last_price Nullable(Float64)",
		"days_since_last_trade Nullable(UInt32)",
		"quote_age_sec Nullable(UInt64)",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (date, sec_code, board)",
	} {
		if !strings.Contains(bondLiquidityDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, bondLiquidityDdl)
		}
	}
}

func TestBondLiquidityNameAndRegistration(t *testing.T) {
	if got := (&bondLiquidity{}).Name(); got != bondLiquidityImporter {
		t.Fatalf("Name() = %q, want %q", got, bondLiquidityImporter)
	}
	var found int
	for _, stat := range chimport.Stats {
		if stat.Name() == bondLiquidityImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("%s registered %d times, want 1", bondLiquidityImporter, found)
	}
}

func TestBondLiquidityView(t *testing.T) {
	if vBondLiquidity.Name != "v_bond_liquidity" {
		t.Fatalf("view name = %q", vBondLiquidity.Name)
	}
	if len(vBondLiquidity.Tables) != 1 || vBondLiquidity.Tables[0] != bondLiquidityTable {
		t.Fatalf("view tables = %v", vBondLiquidity.Tables)
	}
	for _, want := range []string{
		"FROM bond_liquidity_daily AS l FINAL",
		"max(date) AS date",
		"GROUP BY sec_code, board",
		"l.board IN ('TQCB', 'TQOB')",
	} {
		if !strings.Contains(vBondLiquidity.Select, want) {
			t.Fatalf("view does not contain %q:\n%s", want, vBondLiquidity.Select)
		}
	}
	if strings.Contains(vBondLiquidity.Select, "FROM transaq_") {
		t.Fatalf("view reads raw transaq instead of the derived table:\n%s", vBondLiquidity.Select)
	}
	if len(vBondLiquidity.Columns) == 0 {
		t.Fatal("view has no column comments")
	}
}

func TestBondLiquiditySeriesCatalog(t *testing.T) {
	meta := bondLiquiditySeriesMeta()
	if len(meta) != 11 {
		t.Fatalf("series = %d, want 11", len(meta))
	}
	seen := make(map[string]bool, len(meta))
	for _, row := range meta {
		if row.Source != bondLiquidityTable || row.Frequency != "D" || row.Origin == "" || row.Description == "" {
			t.Fatalf("incomplete series meta: %+v", row)
		}
		if seen[row.Series] {
			t.Fatalf("duplicate series %q", row.Series)
		}
		seen[row.Series] = true
	}
	for _, series := range []string{"bid", "ask", "spread_bp", "turnover", "trade_count", "quote_age_sec"} {
		if !seen[series] {
			t.Fatalf("series %q missing", series)
		}
	}
}

func TestBuildLiquidityRows(t *testing.T) {
	settle := date(2026, time.December, 6)
	updatedAt := time.Date(2026, time.December, 6, 20, 17, 0, 0, moscowLocation)
	bid, ask := 99.0, 101.0
	universe := map[string]liquidityMeta{
		"CORP|TQCB": {Currency: "USD", LotSize: 10},
		"OFZ|TQOB":  {Currency: "RUB", LotSize: 1},
	}
	faces := map[string]float64{"CORP": 1000, "OFZ": 1000}
	trades := map[string]liquidityTrade{
		"CORP|TQCB": {
			DayPriceQty: 50, DayMaxPriceQty: 30, LastPrice: 99,
			LastTime: date(2026, time.December, 5), TradeCount: 2,
		},
	}
	quotes := map[string]liquidityQuote{
		"CORP|TQCB": {Bid: &bid, Ask: &ask, Time: updatedAt.Add(-30 * time.Second)},
	}

	rows := buildLiquidityRows(settle, updatedAt, universe, faces, trades, quotes)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	byCode := make(map[string]bondLiquidityRow, len(rows))
	for _, row := range rows {
		byCode[row.SecCode] = row
	}
	corp := byCode["CORP"]
	if corp.InstrumentType != "corporate_bond" || corp.Currency != "USD" {
		t.Fatalf("corp meta = %+v", corp)
	}
	if corp.Turnover == nil || !almostEqual(*corp.Turnover, 5000, 1e-9) {
		t.Fatalf("turnover = %v, want 5000", corp.Turnover)
	}
	if corp.AvgTradeSize == nil || !almostEqual(*corp.AvgTradeSize, 2500, 1e-9) {
		t.Fatalf("avg = %v, want 2500", corp.AvgTradeSize)
	}
	if corp.MaxTradeSize == nil || !almostEqual(*corp.MaxTradeSize, 3000, 1e-9) {
		t.Fatalf("max = %v, want 3000", corp.MaxTradeSize)
	}
	if corp.TradeCount != 2 || corp.DaysSinceLastTrade == nil || *corp.DaysSinceLastTrade != 1 {
		t.Fatalf("trades = %+v", corp)
	}
	if corp.Mid == nil || !almostEqual(*corp.Mid, 100, 1e-9) ||
		corp.SpreadBP == nil || !almostEqual(*corp.SpreadBP, 200, 1e-9) {
		t.Fatalf("quote = %+v", corp)
	}
	if corp.QuoteAgeSec == nil || *corp.QuoteAgeSec != 30 {
		t.Fatalf("quote age = %v, want 30", corp.QuoteAgeSec)
	}

	ofz := byCode["OFZ"]
	if ofz.InstrumentType != "ofz_bond" || ofz.Bid != nil || ofz.Ask != nil || ofz.Mid != nil {
		t.Fatalf("ofz quote = %+v", ofz)
	}
	if ofz.Turnover == nil || *ofz.Turnover != 0 || ofz.TradeCount != 0 {
		t.Fatalf("ofz trades = %+v", ofz)
	}
	if ofz.AvgTradeSize != nil || ofz.MaxTradeSize != nil || ofz.DaysSinceLastTrade != nil || ofz.QuoteAgeSec != nil {
		t.Fatalf("ofz nullable metrics = %+v", ofz)
	}
}

func TestBuildLiquidityRowsCrossedBook(t *testing.T) {
	settle := date(2026, time.December, 6)
	updatedAt := time.Date(2026, time.December, 6, 20, 17, 0, 0, moscowLocation)
	bid, ask := 101.0, 99.0
	rows := buildLiquidityRows(settle, updatedAt,
		map[string]liquidityMeta{"CROSS|TQCB": {Currency: "RUB", LotSize: 1}},
		map[string]float64{"CROSS": 1000}, nil,
		map[string]liquidityQuote{"CROSS|TQCB": {Bid: &bid, Ask: &ask, Time: updatedAt}})
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if row.Bid == nil || row.Ask == nil {
		t.Fatalf("crossed book must keep bid/ask: %+v", row)
	}
	if row.Mid != nil || row.SpreadBP != nil {
		t.Fatalf("crossed book must not produce mid/spread: %+v", row)
	}
}

func TestBondLiquidityRegisteredInPackage(t *testing.T) {
	var found int
	for _, stat := range bondImporters {
		if stat.Name() == bondLiquidityImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("%s in package registry = %d, want 1", bondLiquidityImporter, found)
	}
}

func TestBondLiquidityViewColumnsDocumented(t *testing.T) {
	for _, col := range []string{"bid", "ask", "mid", "spread_bp", "turnover", "trade_count",
		"avg_trade_size", "max_trade_size", "last_price", "days_since_last_trade", "quote_age_sec"} {
		if vBondLiquidity.Columns[col] == "" {
			t.Fatalf("column %q has no comment", col)
		}
	}
}

// transaq_trades.price у экспортёра — Float32; без явного toFloat64 Scan в
// float64 падает на staging («converting Float32 to *float64 is unsupported»).
func TestBondLiquidityTradesQueryCastsFloat32Price(t *testing.T) {
	for _, want := range []string{
		"toFloat64(argMax(price, time)) AS last_price",
		"toFloat64(sumIf(toFloat64(price) * quantity",
		"toFloat64(maxIf(toFloat64(price) * quantity",
	} {
		if !strings.Contains(readLiquidityTradesQuery, want) {
			t.Fatalf("readLiquidityTradesQuery does not contain %q", want)
		}
	}
}

// Снимки L2-стакана экспортёра: bid_px по убыванию, ask_px по возрастанию,
// последний снимок за 7 дней, только TQCB/TQOB.
func TestBondLiquiditySnapshotsQueryContract(t *testing.T) {
	for _, want := range []string{
		"FROM transaq_orderbook_snapshots",
		"argMax(bid_px, (observed_at, source_seq)) AS bids",
		"argMax(ask_px, (observed_at, source_seq)) AS asks",
		"if(length(bids) > 0, bids[1], 0) AS bid",
		"if(length(asks) > 0, asks[1], 0) AS ask",
		"toDateTime(max(observed_at), 'Europe/Moscow') AS quote_time",
		"board IN ('TQCB', 'TQOB')",
		"observed_at >= now() - INTERVAL 7 DAY",
		"GROUP BY sec_code, board",
	} {
		if !strings.Contains(readLiquiditySnapshotsQuery, want) {
			t.Fatalf("readLiquiditySnapshotsQuery does not contain %q:\n%s", want, readLiquiditySnapshotsQuery)
		}
	}
	if strings.Contains(readLiquiditySnapshotsQuery, "transaq_quotes") {
		t.Fatal("snapshot query must not read legacy transaq_quotes")
	}
}

func TestMergeLiquidityQuotesPrefersSnapshots(t *testing.T) {
	at := time.Date(2026, time.December, 16, 15, 0, 0, 0, moscowLocation)
	snapshots := map[string]liquidityQuote{
		"BOTH|TQCB":  newLiquidityQuote(99.5, 100.5, at),
		"EMPTY|TQOB": newLiquidityQuote(0, 0, at), // пустой снимок авторитетен
	}
	legacy := map[string]liquidityQuote{
		"BOTH|TQCB":   newLiquidityQuote(90, 110, at.Add(-time.Hour)),
		"EMPTY|TQOB":  newLiquidityQuote(95, 96, at.Add(-time.Hour)), // фантомные уровни
		"LEGACY|TQCB": newLiquidityQuote(98, 0, at.Add(-time.Hour)),
	}
	merged, fromLegacy := mergeLiquidityQuotes(snapshots, legacy)
	if len(merged) != 3 || fromLegacy != 1 {
		t.Fatalf("merged = %d, fromLegacy = %d, want 3 and 1", len(merged), fromLegacy)
	}
	both := merged["BOTH|TQCB"]
	if both.Bid == nil || *both.Bid != 99.5 || both.Ask == nil || *both.Ask != 100.5 || !both.Time.Equal(at) {
		t.Fatalf("snapshot must win: %+v", both)
	}
	empty := merged["EMPTY|TQOB"]
	if empty.Bid != nil || empty.Ask != nil || !empty.Time.Equal(at) {
		t.Fatalf("empty snapshot must not fall back to legacy levels: %+v", empty)
	}
	fallback := merged["LEGACY|TQCB"]
	if fallback.Bid == nil || *fallback.Bid != 98 || fallback.Ask != nil {
		t.Fatalf("symbol without snapshot must use legacy: %+v", fallback)
	}
}
