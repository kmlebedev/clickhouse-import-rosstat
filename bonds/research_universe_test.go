package bonds

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

func testU32(v uint32) *uint32 { return &v }
func testU8(v uint8) *uint8    { return &v }
func testI64(v int64) *int64   { return &v }
func testTimePtr(t time.Time) *time.Time {
	return &t
}

func TestBondThinV1NearestRankQuantileAndMedian(t *testing.T) {
	vals := []float64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	got, ok := nearestRankQuantile(vals, 0.60)
	if !ok || got != 60 {
		t.Fatalf("nearestRankQuantile(p=0.60, N=10) = %v ok=%v, want 6th ascending = 60", got, ok)
	}
	got, ok = nearestRankQuantile(vals, 0.50)
	if !ok || got != 50 {
		t.Fatalf("nearestRankQuantile(p=0.50, N=10) = %v ok=%v, want 50", got, ok)
	}
	got, ok = nearestRankQuantile(vals, 0.61)
	if !ok || got != 70 {
		t.Fatalf("nearestRankQuantile(p=0.61, N=10) = %v, want ceil(6.1)=7th = 70", got)
	}
	// unsorted input must yield same ascending rank
	unsorted := []float64{100, 10, 90, 20, 80, 30, 70, 40, 60, 50}
	got, ok = nearestRankQuantile(unsorted, 0.60)
	if !ok || got != 60 {
		t.Fatalf("nearestRankQuantile(unsorted) = %v", got)
	}
	if _, ok := nearestRankQuantile(nil, 0.6); ok {
		t.Fatal("empty population has no quantile")
	}
	// median: odd middle; even average of two middle.
	med, ok := exactMedian([]float64{5, 1, 3})
	if !ok || med != 3 {
		t.Fatalf("odd median = %v, want 3", med)
	}
	med, ok = exactMedian([]float64{4, 1, 3, 2})
	if !ok || med != 2.5 {
		t.Fatalf("even median = %v, want 2.5", med)
	}
	if _, ok := exactMedian(nil); ok {
		t.Fatal("empty median must be missing, not zero")
	}
}

func TestBondResearchUniverseDDLAndKey(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"ruleset_version LowCardinality(String)",
		"universe_month Date",
		"board LowCardinality(String)",
		"sec_code LowCardinality(String)",
		"universe_status LowCardinality(String)",
		"selected UInt8",
		"valid_days UInt8",
		"turnover_rub Nullable(Float64)",
		"trade_count Nullable(Float64)",
		"spread_bp Nullable(Float64)",
		"turnover_rub_p60 Nullable(Float64)",
		"spread_bp_p60 Nullable(Float64)",
		"trade_count_p50 Nullable(Float64)",
		"created_at DateTime64(3, 'UTC')",
		"updated_at DateTime64(3, 'UTC')",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (ruleset_version, universe_month, board, sec_code)",
	} {
		if !strings.Contains(bondResearchUniverseDdl, want) {
			t.Fatalf("universe DDL does not contain %q:\n%s", want, bondResearchUniverseDdl)
		}
	}
	if strings.Contains(strings.ToUpper(bondResearchUniverseDdl), "TTL") {
		t.Fatal("universe must not have TTL")
	}
	if got := (&bondResearchUniverse{}).Name(); got != bondResearchUniverseImporter {
		t.Fatalf("Name() = %q", got)
	}
	var found int
	for _, stat := range bondImporters {
		if stat.Name() == bondResearchUniverseImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("%s in registry %d times, want 1", bondResearchUniverseImporter, found)
	}
}

func TestBondResearchViewsContract(t *testing.T) {
	if vTransaqOrderbookMain.Name != "v_transaq_orderbook_main" {
		t.Fatalf("view name = %q", vTransaqOrderbookMain.Name)
	}
	if vBondOrderbookMinute.Name != "v_bond_orderbook_minute" {
		t.Fatalf("view name = %q", vBondOrderbookMinute.Name)
	}
	if vBondResearchUniverse.Name != "v_bond_research_universe" {
		t.Fatalf("view name = %q", vBondResearchUniverse.Name)
	}
	main := vTransaqOrderbookMain.Select
	for _, want := range []string{
		"FROM transaq_orderbook_snapshots AS s FINAL",
		"bond_session_calendar",
		"version_rank = 1 AND regime = 'main'",
		"effective_from <= date",
		"s.observed_at >= c.start_at",
		"s.observed_at < c.end_at",
		"s.quality = 'ok'",
		"bid_px[1]",
		"ask_px[1]",
		"spread_bp",
		"bid_depth_qty",
		"ask_depth_qty",
		"'TQCB'", "'TQOB'", "'TQOY'",
		"NULL",
	} {
		if !strings.Contains(main, want) {
			t.Fatalf("v_transaq_orderbook_main missing %q:\n%s", want, main)
		}
	}
	for _, forbidden := range []string{"lotsize", "lot_size", "facevalue", "face_value", "* 10000 / 100", "now()", "today()"} {
		if strings.Contains(main, forbidden) {
			t.Fatalf("v_transaq_orderbook_main must not normalize/RUB or use volatile time (%q):\n%s", forbidden, main)
		}
	}
	if len(vTransaqOrderbookMain.Tables) != 2 {
		t.Fatalf("main view tables = %v", vTransaqOrderbookMain.Tables)
	}
	for name, comment := range vTransaqOrderbookMain.Columns {
		if strings.TrimSpace(comment) == "" {
			t.Fatalf("v_transaq_orderbook_main column %q has no comment", name)
		}
	}

	minute := vBondOrderbookMinute.Select
	for _, want := range []string{
		"transaq_orderbook_snapshots",
		"transaq_orderbook_events",
		"bond_session_calendar",
		"version_rank = 1 AND regime = 'main'",
		"effective_from <= date",
		"start_at",
		"end_at",
		"toStartOfMinute",
		"GROUP BY minute, board, sec_code",
		"last_valid_at",
		"last_mid",
		"last_valid_mid",
		"spread_bp",
		"bid_depth_qty",
		"ask_depth_qty",
		"valid_snapshot_count",
		"gap_count",
		"quality",
		"'TQCB'", "'TQOB'", "'TQOY'",
	} {
		if !strings.Contains(minute, want) {
			t.Fatalf("v_bond_orderbook_minute missing %q:\n%s", want, minute)
		}
	}
	for _, forbidden := range []string{"lotsize", "facevalue", "face_value", "now()", "today()", "quantile(", "median("} {
		if strings.Contains(minute, forbidden) {
			t.Fatalf("v_bond_orderbook_minute must be raw-unit deterministic (%q):\n%s", forbidden, minute)
		}
	}
	for name, comment := range vBondOrderbookMinute.Columns {
		if strings.TrimSpace(comment) == "" {
			t.Fatalf("v_bond_orderbook_minute column %q has no comment", name)
		}
	}

	universe := vBondResearchUniverse.Select
	for _, want := range []string{"FROM bond_research_universe", "FINAL", "ruleset_version", "universe_month", "formation_start_date", "formation_end_date", "selected", "exclusion_reason", "turnover_rub_p60", "spread_bp_p60", "trade_count_p50", "input_hash", "created_at"} {
		if !strings.Contains(universe, want) {
			t.Fatalf("v_bond_research_universe missing %q:\n%s", want, universe)
		}
	}
	for name, comment := range vBondResearchUniverse.Columns {
		if strings.TrimSpace(comment) == "" {
			t.Fatalf("v_bond_research_universe column %q has no comment", name)
		}
	}

	// Существующая v_bond_liquidity сохраняет прежний смысл TQCB/TQOB.
	if !strings.Contains(vBondLiquidity.Select, "l.board IN ('TQCB', 'TQOB')") || strings.Contains(vBondLiquidity.Select, "TQOY") {
		t.Fatalf("v_bond_liquidity semantics changed retroactively:\n%s", vBondLiquidity.Select)
	}
}

func TestBondResearchSeriesCatalog(t *testing.T) {
	meta := bondResearchSeriesMeta()
	if len(meta) != 8 {
		t.Fatalf("research series meta = %d, want 8", len(meta))
	}
	seen := map[string]bool{}
	for _, row := range meta {
		if row.Source == "" || row.Series == "" || row.Title == "" || row.Unit == "" || row.Frequency == "" || row.Origin == "" || row.Description == "" {
			t.Fatalf("incomplete series meta: %+v", row)
		}
		key := row.Source + "|" + row.Series
		if seen[key] {
			t.Fatalf("duplicate series meta %q", key)
		}
		seen[key] = true
	}
	for _, key := range []string{
		"bond_research_universe|turnover_rub",
		"bond_research_universe|trade_count",
		"bond_research_universe|spread_bp",
		"bond_orderbook_minute|last_valid_mid",
		"bond_orderbook_minute|spread_bp",
		"bond_orderbook_minute|bid_depth_qty",
		"bond_orderbook_minute|ask_depth_qty",
		"bond_fx_snapshot|fx_rate",
	} {
		if !seen[key] {
			t.Fatalf("series meta %q missing", key)
		}
	}
}

type testCandidateSpec struct {
	board     string
	sec       string
	currency  string
	turnover  float64
	trade     uint32
	spread    float64
	omitDays  int
	noSpreads bool
}

func testUniverseBase(boards []string, daysCount int) UniverseInput {
	month := date(2027, time.January, 1)
	cutoff := time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC)
	created := time.Date(2026, 12, 31, 18, 5, 0, 0, time.UTC)
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	effective := date(2026, time.November, 1)
	var days []time.Time
	for i := 1; i <= daysCount; i++ {
		days = append(days, date(2026, time.December, i))
	}
	var calendar []sessionCalendarRow
	for _, board := range boards {
		calendar = append(calendar, testCalendarRows(days, board, observed, effective, strings.Repeat("c", 64))...)
	}
	return UniverseInput{
		RulesetVersion: rulesetBondThinV1,
		UniverseMonth:  month,
		Cutoff:         cutoff,
		CreatedAt:      created,
		Calendar:       calendar,
	}
}

func testCalendarRows(days []time.Time, board string, observed, effective time.Time, hash string) []sessionCalendarRow {
	rows := make([]sessionCalendarRow, 0, len(days))
	for _, day := range days {
		rows = append(rows, sessionCalendarRow{
			Date: day, Board: board, Regime: sessionRegimeMain,
			StartAt:    time.Date(day.Year(), day.Month(), day.Day(), 7, 0, 0, 0, time.UTC),
			EndAt:      time.Date(day.Year(), day.Month(), day.Day(), 15, 50, 0, 0, time.UTC),
			ObservedAt: observed, EffectiveFrom: effective,
			Source: "https://fs.moex.com/files/12345", SourceHash: hash,
		})
	}
	return rows
}

func testInstrumentRow(board, sec, currency string, observed time.Time) bondInstrumentDailyRow {
	return bondInstrumentDailyRow{
		Date: date(2026, time.November, 30), Board: board, SecCode: sec,
		Lotsize: testU32(1), Facevalue: floatPtr(100), Currency: currency,
		Minstep: floatPtr(0.0001), Decimals: testU8(4), Status: instrumentStatusActive,
		Source: instrumentSourceTransaq, SourceHash: strings.Repeat("i", 64), ObservedAt: observed,
	}
}

func testDaysForCandidate(days []time.Time, board, sec string, turnover float64, trade uint32, spread float64, noSpreads bool) []UniverseDayData {
	out := make([]UniverseDayData, 0, len(days))
	for _, day := range days {
		item := UniverseDayData{
			Date: day, Board: board, SecCode: sec, TradeCount: trade,
			PriceQtySum: turnover, TapeCovered: true, BookCovered: true,
		}
		if !noSpreads {
			item.SpreadsBP = []float64{spread}
		}
		out = append(out, item)
	}
	return out
}

func testDays(daysCount int) []time.Time {
	out := make([]time.Time, 0, daysCount)
	for i := 1; i <= daysCount; i++ {
		out = append(out, date(2026, time.December, i))
	}
	return out
}

func TestBondThinV1FullScenarioSeparateBoardsAndGates(t *testing.T) {
	boards := []string{boardTQCB, boardTQOB, boardTQOY}
	input := testUniverseBase(boards, 20)
	days := testDays(20)
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)

	tqcbSpecs := []testCandidateSpec{
		{boardTQCB, "A0", "RUB", 1000, 5, 100, 0, false},
		{boardTQCB, "A1", "RUB", 900, 5, 90, 0, false},
		{boardTQCB, "A2", "RUB", 800, 5, 50, 0, false}, // проходит liquidity, но тонкий спред ниже p60
		{boardTQCB, "A3", "RUB", 700, 5, 70, 0, false},
		{boardTQCB, "A4", "RUB", 600, 5, 60, 0, false},
		{boardTQCB, "A5", "RUB", 500, 6, 40, 0, false},
		{boardTQCB, "A6", "RUB", 400, 5, 30, 0, false},
		{boardTQCB, "A7", "RUB", 300, 5, 20, 0, false},
		{boardTQCB, "A8", "RUB", 200, 7, 10, 0, false},
		{boardTQCB, "A9", "RUB", 100, 4, 80, 0, false},
	}
	for _, spec := range tqcbSpecs {
		input.Instruments = append(input.Instruments, testInstrumentRow(spec.board, spec.sec, spec.currency, observed))
		input.Days = append(input.Days, testDaysForCandidate(days, spec.board, spec.sec, spec.turnover, spec.trade, spec.spread, spec.noSpreads)...)
	}
	// Неполные метрики: остаются в таблице, но не входят в популяцию порогов.
	input.Instruments = append(input.Instruments, testInstrumentRow(boardTQCB, "MISS", "RUB", observed))
	input.Days = append(input.Days, testDaysForCandidate(days, boardTQCB, "MISS", 99999, 5, 0, true)...)
	input.Instruments = append(input.Instruments, testInstrumentRow(boardTQCB, "FXEUR", "EUR", observed))
	input.Days = append(input.Days, testDaysForCandidate(days, boardTQCB, "FXEUR", 99999, 5, 999, false)...)
	// FX для USD есть, для EUR — нет; USD-кандидат не нужен: EUR проверяет missing_fx.

	// TQOB — отдельные значения и отдельные пороги (доска не смешивается с TQCB).
	for i := 0; i < 10; i++ {
		sec := fmt.Sprintf("B%d", i)
		turnover := float64((i + 1) * 1000)
		spread := float64((i + 1) * 100)
		trade := uint32(5)
		if i == 8 {
			trade = 6
		}
		if i == 9 {
			trade = 4
		}
		input.Instruments = append(input.Instruments, testInstrumentRow(boardTQOB, sec, "RUB", observed))
		input.Days = append(input.Days, testDaysForCandidate(days, boardTQOB, sec, turnover, trade, spread, false)...)
	}
	// TQOY — 9 полных кандидатов: недостаточно, когорта insufficient_candidates.
	for i := 0; i < 9; i++ {
		sec := fmt.Sprintf("Y%d", i)
		input.Instruments = append(input.Instruments, testInstrumentRow(boardTQOY, sec, "RUB", observed))
		input.Days = append(input.Days, testDaysForCandidate(days, boardTQOY, sec, float64(1000+i*100), 5, float64(50+i*10), false)...)
	}

	res, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	if res.BoardStatus[boardTQCB] != universeStatusFormed {
		t.Fatalf("TQCB status = %q", res.BoardStatus[boardTQCB])
	}
	if res.BoardStatus[boardTQOB] != universeStatusFormed {
		t.Fatalf("TQOB status = %q", res.BoardStatus[boardTQOB])
	}
	if res.BoardStatus[boardTQOY] != universeStatusInsufficientCandidates {
		t.Fatalf("TQOY status = %q", res.BoardStatus[boardTQOY])
	}
	byKey := map[string]bondResearchUniverseRow{}
	for _, row := range res.Rows {
		byKey[row.Board+"|"+row.SecCode] = row
	}
	if len(byKey) != 10+2+10+9 {
		t.Fatalf("rows = %d, want 31", len(byKey))
	}
	tqcb := byKey["TQCB|A0"]
	if tqcb.TurnoverRubP60 == nil || *tqcb.TurnoverRubP60 != 600 ||
		tqcb.SpreadBPP60 == nil || *tqcb.SpreadBPP60 != 60 ||
		tqcb.TradeCountP50 == nil || *tqcb.TradeCountP50 != 5 {
		t.Fatalf("TQCB thresholds = %+v", tqcb)
	}
	if tqcb.ThresholdPopulation != 10 || tqcb.MinLiquidityTradeCount != 5 {
		t.Fatalf("TQCB population/config = %d/%d, want 10/5", tqcb.ThresholdPopulation, tqcb.MinLiquidityTradeCount)
	}
	for _, sec := range []string{"A0", "A1", "A3", "A4"} {
		row := byKey["TQCB|"+sec]
		if !row.Selected || row.ExclusionReason != "" || row.UniverseStatus != universeStatusFormed {
			t.Fatalf("%s should be selected: %+v", sec, row)
		}
	}
	if row := byKey["TQCB|A2"]; row.Selected || row.ExclusionReason != exclusionThinBookGate {
		t.Fatalf("A2 must fail thin-book gate: %+v", row)
	}
	for _, sec := range []string{"A5", "A6", "A7", "A8", "A9"} {
		if row := byKey["TQCB|"+sec]; row.Selected || row.ExclusionReason != exclusionLiquidityGate {
			t.Fatalf("%s must fail liquidity gate: %+v", sec, row)
		}
	}
	if row := byKey["TQCB|MISS"]; row.Selected || row.ExclusionReason != exclusionMissingSpread || row.SpreadBP != nil {
		t.Fatalf("MISS must be excluded_missing_spread with NULL spread: %+v", row)
	}
	if row := byKey["TQCB|FXEUR"]; row.Selected || row.ExclusionReason != exclusionMissingFX || row.TurnoverRub != nil {
		t.Fatalf("FXEUR must be excluded_missing_fx and not in threshold population: %+v", row)
	}
	tqob := byKey["TQOB|B5"]
	if tqob.TurnoverRubP60 == nil || *tqob.TurnoverRubP60 != 6000 ||
		tqob.SpreadBPP60 == nil || *tqob.SpreadBPP60 != 600 ||
		tqob.TradeCountP50 == nil || *tqob.TradeCountP50 != 5 {
		t.Fatalf("TQOB thresholds must be computed separately: %+v", tqob)
	}
	if !byKey["TQOB|B5"].Selected {
		t.Fatal("TQOB|B5 must be selected")
	}
	if row := byKey["TQOB|B8"]; row.Selected || row.ExclusionReason != exclusionThinBookGate {
		t.Fatalf("TQOB|B8 must fail thin-book gate: %+v", row)
	}
	if row := byKey["TQOB|B9"]; row.Selected || row.ExclusionReason != exclusionLiquidityGate {
		t.Fatalf("TQOB|B9 must fail liquidity gate: %+v", row)
	}
	// TQOY insufficient_candidates — пороги не считаются/не применяются.
	for i := 0; i < 9; i++ {
		row := byKey[fmt.Sprintf("TQOY|Y%d", i)]
		if row.UniverseStatus != universeStatusInsufficientCandidates || row.Selected ||
			row.ExclusionReason != exclusionInsufficientCandidates ||
			row.TurnoverRubP60 != nil || row.SpreadBPP60 != nil || row.TradeCountP50 != nil {
			t.Fatalf("TQOY row must be insufficient_candidates without thresholds: %+v", row)
		}
	}
}

func TestBondThinV1TwentyDayWindowValidDaysAndWarmup(t *testing.T) {
	// 21 календарный день: окно — последние 20 (2..21), данные 1-го не влияют.
	input := testUniverseBase([]string{boardTQCB}, 21)
	days := testDays(21)
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	input.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "AA", "RUB", observed)}
	// День 1 — аномально большой; остальные 20 дней одинаковые.
	day1 := testDaysForCandidate([]time.Time{days[0]}, boardTQCB, "AA", 999999, 0, 0.01, false)
	rest := testDaysForCandidate(days[1:], boardTQCB, "AA", 100, 5, 50, false)
	input.Days = append(day1, rest...)
	res, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	row := res.Rows[0]
	if row.ValidDays != 20 || row.TurnoverRub == nil || *row.TurnoverRub != 100 ||
		row.TradeCount == nil || *row.TradeCount != 5 ||
		row.SpreadBP == nil || *row.SpreadBP != 50 {
		t.Fatalf("21st oldest day leaked into metrics: %+v", row)
	}

	// 10 валидных дней достаточно, 9 — excluded_insufficient_days и не в популяции.
	input10 := testUniverseBase([]string{boardTQCB}, 20)
	input10.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "AA", "RUB", observed)}
	input10.Days = testDaysForCandidate(testDays(10), boardTQCB, "AA", 100, 5, 50, false)
	res10, err := BuildResearchUniverse(input10)
	if err != nil {
		t.Fatal(err)
	}
	if row := res10.Rows[0]; row.ValidDays != 10 || row.UniverseStatus != universeStatusInsufficientCandidates || row.Selected {
		t.Fatalf("10 valid days should be complete candidate: %+v", row)
	}
	input9 := testUniverseBase([]string{boardTQCB}, 20)
	input9.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "AA", "RUB", observed)}
	input9.Days = testDaysForCandidate(testDays(9), boardTQCB, "AA", 100, 5, 50, false)
	res9, err := BuildResearchUniverse(input9)
	if err != nil {
		t.Fatal(err)
	}
	if row := res9.Rows[0]; row.ValidDays != 9 || row.ExclusionReason != exclusionInsufficientDays || row.Selected {
		t.Fatalf("9 valid days must be excluded_insufficient_days: %+v", row)
	}

	// Меньше 20 подтверждённых основных дней — warmup без synthetic backfill.
	warm := testUniverseBase([]string{boardTQCB}, 19)
	warm.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "AA", "RUB", observed)}
	warm.Days = testDaysForCandidate(testDays(19), boardTQCB, "AA", 100, 5, 50, false)
	resWarm, err := BuildResearchUniverse(warm)
	if err != nil {
		t.Fatal(err)
	}
	if resWarm.BoardStatus[boardTQCB] != universeStatusWarmup || len(resWarm.Rows) != 1 {
		t.Fatalf("warmup status/rows = %q/%d", resWarm.BoardStatus[boardTQCB], len(resWarm.Rows))
	}
	if row := resWarm.Rows[0]; row.UniverseStatus != universeStatusWarmup || row.Selected ||
		row.ExclusionReason != exclusionWarmup || row.TurnoverRub != nil || row.TradeCount != nil || row.SpreadBP != nil {
		t.Fatalf("warmup row must be selected=false with NULL metrics: %+v", row)
	}
}

func TestBondThinV1PITCutoffCalendarInstrumentFX(t *testing.T) {
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(20)

	// 1. Календарная версия, наблюдённая после cutoff, не применяется.
	base := testUniverseBase([]string{boardTQCB}, 20)
	base.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "AA", "RUB", observed)}
	base.Days = testDaysForCandidate(days, boardTQCB, "AA", 100, 5, 50, false)
	// Версия 2 для 10 декабря: только вечерняя сессия, наблюдена 31.12 в 10:00 UTC.
	eveningDay := date(2026, time.December, 10)
	base.Calendar = append(base.Calendar, sessionCalendarRow{
		Date: eveningDay, Board: boardTQCB, Regime: sessionRegimeEvening,
		StartAt:    time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC),
		EndAt:      time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC),
		ObservedAt: time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC), EffectiveFrom: date(2026, time.November, 1),
		Source: "https://fs.moex.com/files/2", SourceHash: strings.Repeat("e", 64),
	})
	early := base
	early.Cutoff = time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)
	early.CreatedAt = time.Date(2026, 12, 31, 9, 5, 0, 0, time.UTC)
	resEarly, err := BuildResearchUniverse(early)
	if err != nil {
		t.Fatal(err)
	}
	if row := resEarly.Rows[0]; row.ValidDays != 20 {
		t.Fatalf("cutoff before v2 observation must keep 20 main days: %+v", row)
	}
	late := base
	late.Cutoff = time.Date(2026, 12, 31, 11, 0, 0, 0, time.UTC)
	late.CreatedAt = time.Date(2026, 12, 31, 11, 5, 0, 0, time.UTC)
	resLate, err := BuildResearchUniverse(late)
	if err != nil {
		t.Fatal(err)
	}
	if resLate.BoardStatus[boardTQCB] != universeStatusWarmup {
		t.Fatalf("after cutoff day with only evening must drop below 20 main days -> warmup, got %q", resLate.BoardStatus[boardTQCB])
	}

	// 2. Инструмент, опубликованный после начала дня, не используется задним числом;
	// текущий справочник с другим lotsize/facevalue не пересчитывает прошедший день.
	instInput := testUniverseBase([]string{boardTQCB}, 20)
	instInput.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "AA", "RUB", observed)}
	lateInst := testInstrumentRow(boardTQCB, "AA", "RUB", time.Date(2026, 12, 20, 16, 0, 0, 0, time.UTC))
	lateInst.Date = date(2026, time.December, 20)
	lateInst.Lotsize = testU32(100)
	lateInst.Facevalue = floatPtr(1000)
	lateInst.SourceHash = strings.Repeat("z", 64)
	instInput.Instruments = append(instInput.Instruments, lateInst)
	instInput.Days = testDaysForCandidate(days, boardTQCB, "AA", 1, 5, 50, false)
	resInst, err := BuildResearchUniverse(instInput)
	if err != nil {
		t.Fatal(err)
	}
	if row := resInst.Rows[0]; row.TurnoverRub == nil || *row.TurnoverRub != 1 {
		t.Fatalf("late instrument version applied retroactively: turnover=%v, want 1 (100%% face ×1 lot)", row.TurnoverRub)
	}

	// 3. FX published_at: курс, опубликованный после начала торгового дня, запрещён;
	// старый курс действует до публикации нового; even median двух средних = 90.
	fxInput := testUniverseBase([]string{boardTQCB}, 20)
	fxInput.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "USD", "USD", observed)}
	fxInput.Days = testDaysForCandidate(days, boardTQCB, "USD", 1, 5, 50, false)
	fxInput.FX = []bondFXSnapshotRow{
		{Currency: "USD", Nominal: 1, Rate: 80, EffectiveFrom: date(2026, time.November, 1), ObservedAt: time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC), PublishedAt: time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC), Source: "https://www.cbr.ru/scripts/XML_daily.asp", SourceHash: strings.Repeat("f", 64)},
		{Currency: "USD", Nominal: 1, Rate: 100, EffectiveFrom: date(2026, time.December, 10), ObservedAt: time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC), PublishedAt: time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC), Source: "https://www.cbr.ru/scripts/XML_daily.asp", SourceHash: strings.Repeat("g", 64)},
	}
	resFX, err := BuildResearchUniverse(fxInput)
	if err != nil {
		t.Fatal(err)
	}
	fxRow := resFX.Rows[0]
	if fxRow.TurnoverRub == nil || *fxRow.TurnoverRub != 90 {
		t.Fatalf("FX daily rates must be 80 through Dec10 and 100 from Dec11; even median = 90, got %v", fxRow.TurnoverRub)
	}
	if fxRow.FXRate == nil || *fxRow.FXRate != 100 || fxRow.FXSource != "https://www.cbr.ru/scripts/XML_daily.asp" ||
		fxRow.FXPublishedAt == nil || !fxRow.FXPublishedAt.Equal(time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)) {
		t.Fatalf("FX provenance fields = %+v", fxRow)
	}

	// Ни одной версии до начала дня — excluded_missing_fx, без подстановки effective_from.
	missingFX := testUniverseBase([]string{boardTQCB}, 20)
	missingFX.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "EUR", "EUR", observed)}
	missingFX.Days = testDaysForCandidate(days, boardTQCB, "EUR", 1, 5, 50, false)
	missingFX.FX = []bondFXSnapshotRow{
		{Currency: "EUR", Nominal: 1, Rate: 90, EffectiveFrom: date(2026, time.December, 1), ObservedAt: time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC), PublishedAt: time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC), Source: "https://www.cbr.ru/scripts/XML_daily.asp", SourceHash: strings.Repeat("h", 64)},
	}
	resMissing, err := BuildResearchUniverse(missingFX)
	if err != nil {
		t.Fatal(err)
	}
	if row := resMissing.Rows[0]; row.ExclusionReason != exclusionMissingFX || row.TurnoverRub != nil || row.FXRate != nil {
		t.Fatalf("missing FX candidate = %+v", row)
	}
}

func TestBondThinV1NullVsZero(t *testing.T) {
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(20)

	// Ноль сделок при доказанном покрытии входит как 0; spread NULL не превращается в 0.
	input := testUniverseBase([]string{boardTQCB}, 20)
	input.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "ZERO", "RUB", observed)}
	// 10 дней со spread=0, 10 дней без валидного двустороннего снимка → медиана 0.
	var zDays []UniverseDayData
	for i, day := range days {
		d := UniverseDayData{Date: day, Board: boardTQCB, SecCode: "ZERO", TradeCount: 0, PriceQtySum: 0, TapeCovered: true, BookCovered: true}
		if i < 10 {
			d.SpreadsBP = []float64{0}
		}
		zDays = append(zDays, d)
	}
	input.Days = zDays
	res, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	row := res.Rows[0]
	if row.SpreadBP == nil || *row.SpreadBP != 0 {
		t.Fatalf("today spread 0 must stay 0, nil days ignored not zero: %+v", row.SpreadBP)
	}
	if row.TradeCount == nil || *row.TradeCount != 0 {
		t.Fatalf("zero trades with proven coverage must be 0, not NULL: %+v", row.TradeCount)
	}

	// Лента без доказанного покрытия — missing day, а не 0.
	uncovered := testUniverseBase([]string{boardTQCB}, 20)
	uncovered.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "SILENT", "RUB", observed)}
	var uDays []UniverseDayData
	for _, day := range days {
		uDays = append(uDays, UniverseDayData{Date: day, Board: boardTQCB, SecCode: "SILENT", TradeCount: 0, PriceQtySum: 0, TapeCovered: false, BookCovered: true, SpreadsBP: []float64{10}})
	}
	uncovered.Days = uDays
	resU, err := BuildResearchUniverse(uncovered)
	if err != nil {
		t.Fatal(err)
	}
	if r := resU.Rows[0]; r.ValidDays != 0 || r.TradeCount != nil || r.ExclusionReason != exclusionInsufficientDays {
		t.Fatalf("uncovered silent tape must be missing days, got %+v", r)
	}

	// Все дни без двустороннего снимка: spread_bp NULL и excluded_missing_spread, не 0.
	noSpread := testUniverseBase([]string{boardTQCB}, 20)
	noSpread.Instruments = []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "NOSP", "RUB", observed)}
	noSpread.Days = testDaysForCandidate(days, boardTQCB, "NOSP", 100, 5, 0, true)
	resN, err := BuildResearchUniverse(noSpread)
	if err != nil {
		t.Fatal(err)
	}
	if r := resN.Rows[0]; r.SpreadBP != nil || r.ExclusionReason != exclusionMissingSpread {
		t.Fatalf("no two-sided snapshots must be NULL spread: %+v", r)
	}
}

func TestBondThinV1InsufficientCandidatesAndEmpty(t *testing.T) {
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(20)
	input := testUniverseBase([]string{boardTQCB}, 20)
	for i := 0; i < 9; i++ {
		sec := fmt.Sprintf("C%d", i)
		input.Instruments = append(input.Instruments, testInstrumentRow(boardTQCB, sec, "RUB", observed))
		input.Days = append(input.Days, testDaysForCandidate(days, boardTQCB, sec, float64(100+i*10), 5, float64(10+i), false)...)
	}
	res, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	if res.BoardStatus[boardTQCB] != universeStatusInsufficientCandidates || len(res.Rows) != 9 {
		t.Fatalf("status/rows = %q/%d", res.BoardStatus[boardTQCB], len(res.Rows))
	}
	for _, row := range res.Rows {
		if row.Selected || row.UniverseStatus != universeStatusInsufficientCandidates ||
			row.ExclusionReason != exclusionInsufficientCandidates ||
			row.TurnoverRubP60 != nil || row.SpreadBPP60 != nil || row.TradeCountP50 != nil ||
			row.ThresholdPopulation != 9 {
			t.Fatalf("insufficient candidate row = %+v", row)
		}
	}

	// Пустой результат: нет кандидатов — нулевые строки, без fallback/паники.
	empty := testUniverseBase([]string{boardTQCB, boardTQOB, boardTQOY}, 20)
	resEmpty, err := BuildResearchUniverse(empty)
	if err != nil {
		t.Fatal(err)
	}
	if len(resEmpty.Rows) != 0 || resEmpty.InputHash == "" {
		t.Fatalf("empty universe rows=%d hash=%q", len(resEmpty.Rows), resEmpty.InputHash)
	}
	for _, board := range mainBondBoards {
		if resEmpty.BoardStatus[board] != universeStatusInsufficientCandidates {
			t.Fatalf("empty board %s status = %q, want insufficient_candidates", board, resEmpty.BoardStatus[board])
		}
	}
}

func TestBondThinV1DelistingWithoutReplacementAndAnomalyIndependence(t *testing.T) {
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(20)
	input := testUniverseBase([]string{boardTQCB}, 20)
	for i := 0; i < 10; i++ {
		sec := fmt.Sprintf("A%d", i)
		input.Instruments = append(input.Instruments, testInstrumentRow(boardTQCB, sec, "RUB", observed))
		input.Days = append(input.Days, testDaysForCandidate(days, boardTQCB, sec, float64((i+1)*100), 5, float64((i+1)*10), false)...)
	}
	base, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	selected := false
	for _, row := range base.Rows {
		if row.SecCode == "A9" && row.Selected {
			selected = true
		}
	}
	if !selected {
		t.Fatal("test setup expects A9 selected")
	}

	// После cutoff: делистинг A9 и новый сильный кандидат NEW. Повтор того же
	// versioned входа не заменяет бумагу и не меняет состав/хеш; статус после
	// делистинга читается отдельно из PIT-справочника.
	afterCutoff := time.Date(2027, 1, 5, 12, 0, 0, 0, time.UTC)
	withDelist := input
	withDelist.Instruments = append(append([]bondInstrumentDailyRow(nil), input.Instruments...),
		bondInstrumentDailyRow{
			Date: date(2027, time.January, 5), Board: boardTQCB, SecCode: "A9",
			Lotsize: testU32(1), Facevalue: floatPtr(100), Currency: "RUB",
			Minstep: floatPtr(0.0001), Decimals: testU8(4), Status: instrumentStatusMatured,
			Source: instrumentSourceTransaq, SourceHash: strings.Repeat("d", 64), ObservedAt: afterCutoff,
		},
		testInstrumentRow(boardTQCB, "NEW", "RUB", afterCutoff),
	)
	withDelist.Days = append(append([]UniverseDayData(nil), input.Days...), testDaysForCandidate(days, boardTQCB, "NEW", 999999, 5, 9999, false)...)
	withDelist.Days = append(withDelist.Days, UniverseDayData{Date: date(2027, time.January, 6), Board: boardTQCB, SecCode: "A9", TradeCount: 0, PriceQtySum: 0, TapeCovered: true, BookCovered: true, SpreadsBP: []float64{99999}})
	again, err := BuildResearchUniverse(withDelist)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(base.Rows, again.Rows) || base.InputHash != again.InputHash {
		t.Fatalf("future delisting/new candidate/anomaly changed frozen universe or input hash")
	}
	if _, hasNew := func() (bondResearchUniverseRow, bool) {
		for _, row := range again.Rows {
			if row.SecCode == "NEW" {
				return row, true
			}
		}
		return bondResearchUniverseRow{}, false
	}(); hasNew {
		t.Fatal("new candidate observed after cutoff must not appear")
	}
	// Отдельный PIT-справочник после делистинга показывает matured.
	inst, ok := selectInstrumentVersion(withDelist.Instruments, boardTQCB, "A9", date(2027, time.January, 5), afterCutoff)
	if !ok || inst.Status != instrumentStatusMatured {
		t.Fatalf("PIT instrument status after delisting = %+v ok=%v, want matured", inst, ok)
	}

	// Инвариант независимости от будущих аномалий: добавляем будущие дни/данные.
	anomaly := input
	anomaly.Days = append(append([]UniverseDayData(nil), input.Days...), UniverseDayData{Date: date(2027, time.January, 10), Board: boardTQCB, SecCode: "A0", TradeCount: 0, PriceQtySum: 0, TapeCovered: true, BookCovered: true, SpreadsBP: []float64{999999}})
	resAnomaly, err := BuildResearchUniverse(anomaly)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(base.Rows, resAnomaly.Rows) || base.InputHash != resAnomaly.InputHash {
		t.Fatal("future anomaly data must not affect universe composition or manifest input hash")
	}
}

func TestResearchExportDeterministicCSVAndManifest(t *testing.T) {
	cutoff := time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC)
	observed := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	bidDepth := int64(0)
	lastValidAt := time.Date(2026, 12, 1, 7, 5, 0, 0, time.UTC)
	uid := bondResearchUniverseRow{
		RulesetVersion: rulesetBondThinV1, UniverseMonth: date(2027, time.January, 1),
		Board: boardTQCB, SecCode: "AA", UniverseStatus: universeStatusFormed, Selected: true,
		FormationStartDate: date(2026, time.December, 1), FormationEndDate: date(2026, time.December, 20),
		RequiredFormationDays: 20, ValidDays: 20, InstrumentStatus: instrumentStatusActive, Currency: "RUB",
		TurnoverRub: floatPtr(900), TradeCount: floatPtr(0), SpreadBP: floatPtr(0),
		TurnoverRubP60: floatPtr(500), SpreadBPP60: floatPtr(40), TradeCountP50: floatPtr(5),
		MinLiquidityTradeCount: 5, ThresholdPopulation: 10,
		Cutoff: cutoff, FirstEvaluationTS: time.Date(2026, 12, 31, 21, 0, 0, 0, time.UTC),
		InputHash: strings.Repeat("a", 64), CreatedAt: observed, UpdatedAt: observed,
	}
	data := ResearchExportData{
		Cutoff:         cutoff,
		RulesetVersion: rulesetBondThinV1,
		OrderbookMinutes: []bondOrderbookMinuteExportRow{
			{Minute: time.Date(2026, 12, 1, 7, 2, 0, 0, time.UTC), Board: boardTQCB, SecCode: "BB", LastValidMid: floatPtr(101), Bid: floatPtr(100), Ask: floatPtr(102), SpreadBP: floatPtr(200), BidDepthQty: testI64(10), AskDepthQty: testI64(0), ValidSnapshotCount: 2, GapCount: 1, Quality: "gap", LastValidAt: testTimePtr(lastValidAt), LastMid: floatPtr(101)},
			{Minute: time.Date(2026, 12, 1, 7, 1, 0, 0, time.UTC), Board: boardTQCB, SecCode: "AA", LastMid: floatPtr(100), LastValidMid: floatPtr(100), Bid: floatPtr(99), Ask: floatPtr(101), SpreadBP: floatPtr(200), BidDepthQty: &bidDepth, AskDepthQty: &bidDepth, ValidSnapshotCount: 1, GapCount: 0, Quality: "ok", LastValidAt: testTimePtr(lastValidAt)},
		},
		RegularTrades: []bondRegularTradeExportRow{
			{SecCode: "BB", Board: boardTQCB, TradeNo: 2, Time: time.Date(2026, 12, 1, 7, 2, 0, 0, time.UTC), Price: 100.5, Quantity: 3, BuySell: "B", Period: "N"},
			{SecCode: "AA", Board: boardTQCB, TradeNo: 1, Time: time.Date(2026, 12, 1, 7, 1, 0, 0, time.UTC), Price: 99.5, Quantity: 1, BuySell: "S", Period: "N"},
		},
		Universe: []bondResearchUniverseRow{uid},
		SessionCalendar: []sessionCalendarRow{
			{Date: date(2026, time.December, 1), Board: boardTQCB, Regime: sessionRegimeMain, StartAt: time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC), EndAt: time.Date(2026, 12, 1, 15, 50, 0, 0, time.UTC), ObservedAt: observed, EffectiveFrom: date(2026, time.November, 1), Source: "https://fs.moex.com/files/1", SourceHash: strings.Repeat("c", 64)},
		},
		InstrumentDaily: []bondInstrumentDailyRow{
			{Date: date(2026, time.November, 30), Board: boardTQCB, SecCode: "AA", Lotsize: testU32(1), Facevalue: floatPtr(100), Currency: "RUB", Minstep: floatPtr(0.0001), Decimals: testU8(4), Status: instrumentStatusActive, Source: instrumentSourceTransaq, SourceHash: strings.Repeat("i", 64), ObservedAt: observed},
		},
		FXSnapshots: []bondFXSnapshotRow{
			{Currency: "USD", Nominal: 1, Rate: 80, EffectiveFrom: date(2026, time.December, 1), ObservedAt: observed, PublishedAt: observed, Source: "https://www.cbr.ru/scripts/XML_daily.asp", SourceHash: strings.Repeat("f", 64)},
		},
	}
	dir1 := t.TempDir()
	m1, err := WriteResearchExport(dir1, data)
	if err != nil {
		t.Fatal(err)
	}
	if m1.Cutoff != "2026-12-31T18:00:00.000Z" || m1.RulesetVersion != rulesetBondThinV1 || m1.SQLVersion != researchSQLVersion {
		t.Fatalf("manifest header = %+v", m1)
	}
	if len(m1.Files) != 6 {
		t.Fatalf("manifest files = %d, want 6", len(m1.Files))
	}
	wantRows := map[string]int64{
		"bond_orderbook_minute.csv":  2,
		"transaq_trades_regular.csv": 2,
		"bond_research_universe.csv": 1,
		"bond_session_calendar.csv":  1,
		"bond_instrument_daily.csv":  1,
		"bond_fx_snapshot.csv":       1,
	}
	seenFiles := map[string]bool{}
	for _, file := range m1.Files {
		if file.Rows != wantRows[file.Name] {
			t.Fatalf("%s rows = %d, want %d", file.Name, file.Rows, wantRows[file.Name])
		}
		body, err := os.ReadFile(filepath.Join(dir1, file.Name))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(body)
		if file.SHA256 != hex.EncodeToString(sum[:]) {
			t.Fatalf("%s sha256 mismatch", file.Name)
		}
		seenFiles[file.Name] = true
	}
	if len(seenFiles) != 6 {
		t.Fatalf("manifest files = %v", seenFiles)
	}

	// Перестановка входных строк не меняет CSV/manifest; сортировка детерминирована.
	data2 := data
	data2.OrderbookMinutes = []bondOrderbookMinuteExportRow{data.OrderbookMinutes[1], data.OrderbookMinutes[0]}
	data2.RegularTrades = []bondRegularTradeExportRow{data.RegularTrades[1], data.RegularTrades[0]}
	dir2 := t.TempDir()
	m2, err := WriteResearchExport(dir2, data2)
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := json.Marshal(m1)
	b2, _ := json.Marshal(m2)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("manifest changed on reordered input:\n%s\n%s", b1, b2)
	}
	for name := range wantRows {
		a, err := os.ReadFile(filepath.Join(dir1, name))
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(dir2, name))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(a, b) {
			t.Fatalf("%s not deterministic across input order", name)
		}
	}
	// Проверяем сортировку и NULL(empty) vs 0 в CSV.
	minuteBody, _ := os.ReadFile(filepath.Join(dir1, "bond_orderbook_minute.csv"))
	records, err := csv.NewReader(bytes.NewReader(minuteBody)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 || records[1][2] != "AA" || records[2][2] != "BB" {
		t.Fatalf("minute CSV not sorted by minute/board/sec_code: %v", records)
	}
	header := records[0]
	idx := map[string]int{}
	for i, h := range header {
		idx[h] = i
	}
	if records[1][idx["spread_bp"]] != "200" || records[1][idx["gap_count"]] != "0" {
		t.Fatalf("zero values must be 0, not empty: %v", records[1])
	}
	// NULL в nullable-поле — пустая строка (не 0): у FX-полей RUB-строки universe пусто.
	uniBody, _ := os.ReadFile(filepath.Join(dir1, "bond_research_universe.csv"))
	uniRows, err := csv.NewReader(bytes.NewReader(uniBody)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	uniHeader := map[string]int{}
	for i, h := range uniRows[0] {
		uniHeader[h] = i
	}
	if uniRows[1][uniHeader["trade_count"]] != "0" || uniRows[1][uniHeader["fx_rate"]] != "" {
		t.Fatalf("NULL vs 0 in universe CSV: header=%v row=%v", uniRows[0], uniRows[1])
	}

	// cutoff обязателен: без него deterministic export запрещён.
	if _, err := WriteResearchExport(t.TempDir(), ResearchExportData{}); err == nil {
		t.Fatal("export without cutoff must fail")
	}

	// SQL-запросы экспорта: cutoff/versioned PIT, без volatile now() и приблизительных квантилей.
	queries := researchExportQueries(cutoff, rulesetBondThinV1)
	if len(queries) != 6 {
		t.Fatalf("export queries = %d, want 6", len(queries))
	}
	cutoffLit := clickHouseDateTime64Literal(cutoff)
	byName := map[string]string{}
	for _, q := range queries {
		byName[q.Name] = q.SQL
		for _, forbidden := range []string{"now()", "today()", "quantile(", "median("} {
			if strings.Contains(q.SQL, forbidden) {
				t.Fatalf("export query %s uses volatile/approx function %q:\n%s", q.Name, forbidden, q.SQL)
			}
		}
		if !strings.Contains(q.SQL, cutoffLit) {
			t.Fatalf("export query %s lacks explicit cutoff literal:\n%s", q.Name, q.SQL)
		}
	}
	minuteQ := byName["bond_orderbook_minute"]
	for _, want := range []string{"transaq_orderbook_snapshots", "transaq_orderbook_events", "bond_session_calendar", "version_rank = 1 AND regime = 'main'", "effective_from <= date", "observed_at <=", "'TQCB'", "'TQOB'", "'TQOY'", "last_valid_at", "last_valid_mid", "gap_count"} {
		if !strings.Contains(minuteQ, want) {
			t.Fatalf("minute export query missing %q:\n%s", want, minuteQ)
		}
	}
	for _, forbidden := range []string{"lotsize", "facevalue", "face_value", "_rub"} {
		if strings.Contains(minuteQ, forbidden) {
			t.Fatalf("minute export query must stay raw units (%q):\n%s", forbidden, minuteQ)
		}
	}
	tradesQ := byName["transaq_trades_regular"]
	for _, want := range []string{"transaq_trades", "period = 'N'", "bond_session_calendar", "version_rank = 1 AND regime = 'main'", "effective_from <= date", "observed_at <=", "'TQCB'", "'TQOB'", "'TQOY'"} {
		if !strings.Contains(tradesQ, want) {
			t.Fatalf("trades export query missing %q:\n%s", want, tradesQ)
		}
	}
	for name, want := range map[string][]string{
		"bond_research_universe": {"bond_research_universe", "ruleset_version", "created_at <=", "cutoff <=", "FINAL"},
		"bond_session_calendar":  {"bond_session_calendar", "observed_at <=", "FINAL"},
		"bond_instrument_daily":  {"bond_instrument_daily", "observed_at <=", "FINAL"},
		"bond_fx_snapshot":       {"bond_fx_snapshot", "published_at <=", "observed_at <=", "FINAL"},
	} {
		for _, token := range want {
			if !strings.Contains(byName[name], token) {
				t.Fatalf("%s export query missing %q:\n%s", name, token, byName[name])
			}
		}
	}
}

func TestBuildResearchUniverseCreatedAtAndCutoffContract(t *testing.T) {
	input := testUniverseBase([]string{boardTQCB}, 20)
	input.Days = nil
	input.Instruments = nil
	// created_at обязан быть строго раньше первого дня месяца (00:00 МСК).
	late := input
	late.CreatedAt = firstEvaluationTS(date(2027, time.January, 1))
	if _, err := BuildResearchUniverse(late); err == nil {
		t.Fatal("created_at >= first_evaluation_ts must be rejected (no backdating)")
	}
	// cutoff не может быть позже фактического created_at.
	badCutoff := input
	badCutoff.Cutoff = input.CreatedAt.Add(time.Second)
	if _, err := BuildResearchUniverse(badCutoff); err == nil {
		t.Fatal("cutoff after created_at must be rejected")
	}
	if _, err := BuildResearchUniverse(UniverseInput{RulesetVersion: "unknown", UniverseMonth: input.UniverseMonth, Cutoff: input.Cutoff, CreatedAt: input.CreatedAt}); err == nil {
		t.Fatal("unknown ruleset must be rejected, no silent fallback")
	}
	// Повтор одинакового versioned входа даёт тот же состав/input_hash.
	res1, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	res2, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(res1.Rows, res2.Rows) || res1.InputHash != res2.InputHash {
		t.Fatal("identical versioned input must repeatedly produce the same composition and hash")
	}
}

func TestBondResearchViewCommentsMatchColumns(t *testing.T) {
	check := func(name, selectSQL string, comments map[string]string) {
		t.Helper()
		if len(comments) == 0 {
			t.Fatalf("%s: no column comments", name)
		}
		for col, comment := range comments {
			if strings.TrimSpace(comment) == "" {
				t.Fatalf("%s: empty comment for %s", name, col)
			}
			if !strings.Contains(selectSQL, col) {
				t.Fatalf("%s: comment for unknown column %q", name, col)
			}
		}
	}
	check(vTransaqOrderbookMain.Name, vTransaqOrderbookMain.Select, vTransaqOrderbookMain.Columns)
	check(vBondOrderbookMinute.Name, vBondOrderbookMinute.Select, vBondOrderbookMinute.Columns)
	check(vBondResearchUniverse.Name, vBondResearchUniverse.Select, vBondResearchUniverse.Columns)
}

func TestUniverseTapeCoverageRequiresIndependentEvidence(t *testing.T) {
	month := date(2027, time.January, 1)
	cutoff := time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC)
	created := time.Date(2026, 12, 31, 18, 5, 0, 0, time.UTC)
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(20)
	cal := testCalendarRows(days, boardTQCB, observed, date(2026, time.November, 1), strings.Repeat("c", 64))
	inst := testInstrumentRow(boardTQCB, "AA", "RUB", observed)

	calRows := make([][]any, 0, len(cal))
	for _, r := range cal {
		calRows = append(calRows, []any{r.Date, r.Board, r.Regime, r.StartAt, r.EndAt, r.ObservedAt, r.EffectiveFrom, r.Source, r.SourceHash})
	}
	instRows := [][]any{{
		inst.Date, inst.Board, inst.SecCode, uint32(1), float64(100), inst.Currency,
		float64(0.0001), uint8(4), inst.Status, inst.Source, inst.SourceHash, inst.ObservedAt,
	}}
	// Main-session snapshots есть (BookCovered), regular trades отсутствуют (нет
	// независимого доказательства покрытия ленты сделок).
	snapRows := make([][]any, 0, len(days))
	for _, day := range days {
		snapRows = append(snapRows, []any{boardTQCB, "AA", day, uint32(1), float64(50)})
	}
	conn := &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			if strings.Contains(query, "system.tables") {
				return &bondTestRow{values: []any{uint64(1)}}
			}
			return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
		},
		queryFn: func(query string, args ...any) (driver.Rows, error) {
			switch {
			case strings.Contains(query, "transaq_orderbook_snapshots"):
				return &bondTestRows{rows: snapRows}, nil
			case strings.Contains(query, "transaq_trades"):
				return &bondTestRows{}, nil
			case strings.Contains(query, "FROM bond_session_calendar"):
				return &bondTestRows{rows: calRows}, nil
			case strings.Contains(query, "bond_instrument_daily"):
				return &bondTestRows{rows: instRows}, nil
			case strings.Contains(query, "bond_fx_snapshot"):
				return &bondTestRows{}, nil
			default:
				return nil, fmt.Errorf("unexpected Query: %s", query)
			}
		},
	}
	input, err := loadResearchUniverseInput(context.Background(), conn, rulesetBondThinV1, month, cutoff, created)
	if err != nil {
		t.Fatal(err)
	}
	if len(input.Days) != 20 {
		t.Fatalf("loaded days = %d, want 20", len(input.Days))
	}
	for _, d := range input.Days {
		if !d.BookCovered {
			t.Fatalf("main snapshot must set BookCovered: %+v", d)
		}
		if d.TapeCovered {
			t.Fatalf("L2/main snapshots must not prove tape coverage (TapeCovered=true): %+v", d)
		}
		if d.TradeCount != 0 {
			t.Fatalf("expected zero trades in regression setup, got %d", d.TradeCount)
		}
	}
	res, err := BuildResearchUniverse(input)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(res.Rows))
	}
	row := res.Rows[0]
	if row.ValidDays != 0 || row.TradeCount != nil || row.ExclusionReason != exclusionInsufficientDays {
		t.Fatalf("zero trades without independent tape coverage must be missing days, not 0: %+v", row)
	}

	// Явный TapeCovered=true в pure builder по-прежнему даёт валидный 0.
	pure := testUniverseBase([]string{boardTQCB}, 20)
	pure.Instruments = []bondInstrumentDailyRow{inst}
	pure.Days = nil
	for _, day := range days {
		pure.Days = append(pure.Days, UniverseDayData{
			Date: day, Board: boardTQCB, SecCode: "AA",
			TradeCount: 0, PriceQtySum: 0, TapeCovered: true, BookCovered: true,
			SpreadsBP: []float64{50},
		})
	}
	pureRes, err := BuildResearchUniverse(pure)
	if err != nil {
		t.Fatal(err)
	}
	pureRow := pureRes.Rows[0]
	if pureRow.ValidDays != 20 || pureRow.TradeCount == nil || *pureRow.TradeCount != 0 {
		t.Fatalf("explicit TapeCovered=true must keep zero trades as 0: %+v", pureRow)
	}
}

type universeImportFixture struct {
	existingCount     uint64
	existingHash      string
	existingImmutable uint64
	calendar          []sessionCalendarRow
	instruments       []bondInstrumentDailyRow
	trades            [][]any
	snapshots         [][]any
}

func newUniverseImportTestConn(fx universeImportFixture) *bondTestConn {
	calRows := make([][]any, 0, len(fx.calendar))
	for _, r := range fx.calendar {
		calRows = append(calRows, []any{r.Date, r.Board, r.Regime, r.StartAt, r.EndAt, r.ObservedAt, r.EffectiveFrom, r.Source, r.SourceHash})
	}
	instRows := make([][]any, 0, len(fx.instruments))
	for _, r := range fx.instruments {
		var lotsize, facevalue, minstep, decimals any
		if r.Lotsize != nil {
			lotsize = *r.Lotsize
		}
		if r.Facevalue != nil {
			facevalue = *r.Facevalue
		}
		if r.Minstep != nil {
			minstep = *r.Minstep
		}
		if r.Decimals != nil {
			decimals = *r.Decimals
		}
		instRows = append(instRows, []any{r.Date, r.Board, r.SecCode, lotsize, facevalue, r.Currency, minstep, decimals, r.Status, r.Source, r.SourceHash, r.ObservedAt})
	}
	return &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			switch {
			case strings.Contains(query, "FROM "+bondResearchUniverseTable):
				if strings.Contains(query, "countIf") {
					return &bondTestRow{values: []any{fx.existingCount, fx.existingHash, fx.existingImmutable}}
				}
				return &bondTestRow{values: []any{fx.existingCount, fx.existingHash}}
			case strings.Contains(query, "system.tables"):
				if len(args) > 0 {
					table, _ := args[0].(string)
					switch table {
					case bondSessionCalendarTable, bondInstrumentDailyTable, "transaq_trades", "transaq_orderbook_snapshots", bondFXSnapshotTable:
						return &bondTestRow{values: []any{uint64(1)}}
					}
				}
				return &bondTestRow{values: []any{uint64(0)}}
			default:
				return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
			}
		},
		queryFn: func(query string, args ...any) (driver.Rows, error) {
			switch {
			case strings.Contains(query, "transaq_orderbook_snapshots"):
				return &bondTestRows{rows: fx.snapshots}, nil
			case strings.Contains(query, "transaq_trades"):
				return &bondTestRows{rows: fx.trades}, nil
			case strings.Contains(query, "FROM bond_session_calendar"):
				return &bondTestRows{rows: calRows}, nil
			case strings.Contains(query, "bond_instrument_daily"):
				return &bondTestRows{rows: instRows}, nil
			case strings.Contains(query, "bond_fx_snapshot"):
				return &bondTestRows{}, nil
			default:
				return nil, fmt.Errorf("unexpected Query: %s", query)
			}
		},
		batch: &bondTestBatch{},
	}
}

func universeInsertedRows(batch *bondTestBatch) [][]any {
	out := make([][]any, 0, len(batch.rows))
	for _, row := range batch.rows {
		if len(row) == 29 {
			out = append(out, row)
		}
	}
	return out
}

func warmupUniverseFixtureData() ([]sessionCalendarRow, []bondInstrumentDailyRow) {
	obs := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(19)
	cal := testCalendarRows(days, boardTQCB, obs, date(2026, time.November, 1), strings.Repeat("c", 64))
	inst := []bondInstrumentDailyRow{testInstrumentRow(boardTQCB, "A0", "RUB", obs)}
	return cal, inst
}

func formedUniverseFixtureData() ([]sessionCalendarRow, []bondInstrumentDailyRow, [][]any, [][]any) {
	obs := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(20)
	cal := testCalendarRows(days, boardTQCB, obs, date(2026, time.November, 1), strings.Repeat("f", 64))
	insts := make([]bondInstrumentDailyRow, 0, 10)
	trades := make([][]any, 0, 10*len(days))
	snapshots := make([][]any, 0, 10*len(days))
	for i := 0; i < 10; i++ {
		sec := fmt.Sprintf("A%d", i)
		insts = append(insts, testInstrumentRow(boardTQCB, sec, "RUB", obs))
		priceQty := float64((i + 1) * 100)
		for _, day := range days {
			trades = append(trades, []any{boardTQCB, sec, day, uint32(5), priceQty})
			snapshots = append(snapshots, []any{boardTQCB, sec, day, uint32(1), float64(50)})
		}
	}
	return cal, insts, trades, snapshots
}

func TestBondResearchUniverseWarmupCanBecomeFormedAndFormedIsImmutable(t *testing.T) {
	monthEnv := "2027-01"
	cutoff := time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC)
	createdWarmup := time.Date(2026, 12, 31, 18, 5, 0, 0, time.UTC)
	createdFormed := time.Date(2026, 12, 31, 18, 10, 0, 0, time.UTC)
	createdRepeat := time.Date(2026, 12, 31, 18, 15, 0, 0, time.UTC)
	createdConflict := time.Date(2026, 12, 31, 18, 20, 0, 0, time.UTC)
	t.Setenv(researchMonthEnv, monthEnv)
	t.Setenv(researchCutoffEnv, cutoff.Format(time.RFC3339Nano))

	warmCal, warmInst := warmupUniverseFixtureData()
	warmFx := universeImportFixture{calendar: warmCal, instruments: warmInst}
	connWarm := newUniverseImportTestConn(warmFx)
	impWarm := &bondResearchUniverse{now: func() time.Time { return createdWarmup }}
	got, err := impWarm.Import(context.Background(), connWarm)
	if err != nil {
		t.Fatalf("warmup import: %v", err)
	}
	if got != 1 {
		t.Fatalf("warmup rows = %d, want 1", got)
	}
	warmRows := universeInsertedRows(connWarm.batch)
	if len(warmRows) != 1 {
		t.Fatalf("warmup inserted universe rows = %d, want 1", len(warmRows))
	}
	if warmRows[0][4] != universeStatusWarmup {
		t.Fatalf("warmup status = %v, want %q", warmRows[0][4], universeStatusWarmup)
	}
	if created, ok := warmRows[0][27].(time.Time); !ok || !created.Equal(createdWarmup) {
		t.Fatalf("warmup created_at = %#v, want %s", warmRows[0][27], createdWarmup)
	}
	warmHash := warmRows[0][26].(string)

	// Same-input no-op для warmup: created_at не переписывается, новых строк нет.
	warmFx.existingCount, warmFx.existingHash, warmFx.existingImmutable = uint64(len(warmRows)), warmHash, 0
	connWarmNoop := newUniverseImportTestConn(warmFx)
	got, err = (&bondResearchUniverse{now: func() time.Time { return createdWarmup.Add(time.Minute) }}).Import(context.Background(), connWarmNoop)
	if err != nil {
		t.Fatalf("warmup same-input no-op: %v", err)
	}
	if got != 0 || len(universeInsertedRows(connWarmNoop.batch)) != 0 {
		t.Fatalf("warmup same-input must be no-op: rows=%d inserted=%d", got, len(universeInsertedRows(connWarmNoop.batch)))
	}

	formedCal, formedInst, formedTrades, formedSnaps := formedUniverseFixtureData()
	formedFx := universeImportFixture{
		existingCount: uint64(len(warmRows)), existingHash: warmHash, existingImmutable: 0,
		calendar: formedCal, instruments: formedInst, trades: formedTrades, snapshots: formedSnaps,
	}
	connFormed := newUniverseImportTestConn(formedFx)
	got, err = (&bondResearchUniverse{now: func() time.Time { return createdFormed }}).Import(context.Background(), connFormed)
	if err != nil {
		t.Fatalf("warmup -> formed replacement must be allowed: %v", err)
	}
	if got != 10 {
		t.Fatalf("formed rows = %d, want 10", got)
	}
	formedRows := universeInsertedRows(connFormed.batch)
	if len(formedRows) != 10 {
		t.Fatalf("formed inserted universe rows = %d, want 10", len(formedRows))
	}
	for _, row := range formedRows {
		if row[4] != universeStatusFormed {
			t.Fatalf("replacement status = %v, want %q", row[4], universeStatusFormed)
		}
		if created, ok := row[27].(time.Time); !ok || !created.Equal(createdFormed) {
			t.Fatalf("replacement created_at = %#v, want actual formation time %s (no backdating)", row[27], createdFormed)
		}
		if updated, ok := row[28].(time.Time); !ok || !updated.Equal(createdFormed) {
			t.Fatalf("replacement updated_at = %#v, want %s", row[28], createdFormed)
		}
	}
	formedHash := formedRows[0][26].(string)
	if formedHash == warmHash {
		t.Fatal("formed input_hash must differ from warmup input_hash")
	}

	// Same-input no-op для formed: created_at/updated_at сохраняются, новых строк нет.
	formedFx.existingCount, formedFx.existingHash, formedFx.existingImmutable = uint64(len(formedRows)), formedHash, uint64(len(formedRows))
	connFormedNoop := newUniverseImportTestConn(formedFx)
	got, err = (&bondResearchUniverse{now: func() time.Time { return createdRepeat }}).Import(context.Background(), connFormedNoop)
	if err != nil {
		t.Fatalf("formed same-input no-op: %v", err)
	}
	if got != 0 || len(universeInsertedRows(connFormedNoop.batch)) != 0 {
		t.Fatalf("formed same-input must be no-op: rows=%d inserted=%d", got, len(universeInsertedRows(connFormedNoop.batch)))
	}

	// Different input для formed — ошибка immutable membership, без записи.
	changedFx := formedFx
	changedFx.existingCount, changedFx.existingHash, changedFx.existingImmutable = uint64(len(formedRows)), formedHash, uint64(len(formedRows))
	changedFx.instruments = append(append([]bondInstrumentDailyRow(nil), formedInst...), testInstrumentRow(boardTQCB, "A10", "RUB", time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)))
	connConflict := newUniverseImportTestConn(changedFx)
	got, err = (&bondResearchUniverse{now: func() time.Time { return createdConflict }}).Import(context.Background(), connConflict)
	if err == nil {
		t.Fatal("different input for already formed cohort must fail")
	}
	if !strings.Contains(err.Error(), "immutable") && !strings.Contains(err.Error(), "already formed") {
		t.Fatalf("unexpected error for formed conflict: %v", err)
	}
	if got != 0 || len(universeInsertedRows(connConflict.batch)) != 0 {
		t.Fatalf("formed conflict must not write: rows=%d inserted=%d", got, len(universeInsertedRows(connConflict.batch)))
	}
}

func TestBondResearchDocsGrantsAndMCPCheck(t *testing.T) {
	read := func(rel string) string {
		t.Helper()
		body, err := os.ReadFile(filepath.Join("..", rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		return string(body)
	}
	grants := read(filepath.Join("sql", "mcp_kimi_reader.sql"))
	for _, view := range []string{"v_transaq_orderbook_main", "v_bond_orderbook_minute", "v_bond_research_universe"} {
		if !strings.Contains(grants, "GRANT SELECT ON default."+view+" TO kimi_reader;") {
			t.Fatalf("grant missing for %s", view)
		}
	}
	for _, raw := range []string{"transaq_orderbook_events", "transaq_orderbook_snapshots", "bond_session_calendar", "bond_instrument_daily", "bond_fx_snapshot", "bond_research_universe"} {
		if strings.Contains(grants, "ON default."+raw+" TO kimi_reader;") {
			t.Fatalf("raw table %s must not be granted to kimi_reader", raw)
		}
	}
	mcp := read(filepath.Join("scripts", "mcp_check.py"))
	for _, token := range []string{"v_transaq_orderbook_main", "v_bond_orderbook_minute", "v_bond_research_universe", "transaq_orderbook_events", "transaq_orderbook_snapshots"} {
		if !strings.Contains(mcp, token) {
			t.Fatalf("mcp_check.py missing %q", token)
		}
	}
	dagu := read(filepath.Join("dagu", "bonds.yaml"))
	for _, name := range []string{bondSessionCalendarImporter, bondInstrumentDailyImporter, bondFXSnapshotImporter, bondResearchUniverseImporter} {
		if !strings.Contains(dagu, "id: "+name) || !strings.Contains(dagu, "CLICKHOUSE_IMPORT_STAT="+name) {
			t.Fatalf("dagu/bonds.yaml missing step for %s", name)
		}
	}
	architecture := read("ARCHITECTURE.md")
	for _, token := range []string{
		"CREATE TABLE IF NOT EXISTS transaq_orderbook_events (",
		"CREATE TABLE IF NOT EXISTS transaq_orderbook_snapshots (",
		"schema_version UInt8",
		"TTL observed_at + INTERVAL 90 DAY",
		"TTL observed_at + INTERVAL 400 DAY",
		"bond_session_calendar",
		"bond_instrument_daily",
		"bond_fx_snapshot",
		"bond_research_universe",
		"v_transaq_orderbook_main",
		"v_bond_orderbook_minute",
		"v_bond_research_universe",
		"SETTINGS non_replicated_deduplication_window = 1000",
	} {
		if !strings.Contains(architecture, token) {
			t.Fatalf("ARCHITECTURE.md missing %q", token)
		}
	}
	if got := strings.Count(architecture, "SETTINGS non_replicated_deduplication_window = 1000;"); got != 2 {
		t.Fatalf("ARCHITECTURE.md dedup setting copies = %d, want 2 (events + snapshots)", got)
	}
	readme := read("README.md")
	for _, token := range []string{"v_transaq_orderbook_main", "v_bond_orderbook_minute", "v_bond_research_universe"} {
		if !strings.Contains(readme, token) {
			t.Fatalf("README.md missing %q", token)
		}
	}
	roadmap := read(filepath.Join("docs", "ROADMAP_OFZ_MARKET.md"))
	for _, token := range []string{
		"v_transaq_orderbook_main", "v_bond_orderbook_minute", "v_bond_research_universe",
		"https://github.com/kmlebedev/treasury-autopilot/blob/main/docs/specs/2026-12-15-bond-dislocations-design.md",
		"https://github.com/kmlebedev/treasury-autopilot/blob/main/docs/plans/2026-12-15-bond-dislocations.md",
	} {
		if !strings.Contains(roadmap, token) {
			t.Fatalf("docs/ROADMAP_OFZ_MARKET.md missing %q", token)
		}
	}
	for _, broken := range []string{"superpowers/specs/2026-12-15-bond-dislocations", "superpowers/plans/2026-12-15-bond-dislocations", "`dagu validate dagu/bonds.yaml`"} {
		if strings.Contains(roadmap, broken) {
			t.Fatalf("docs/ROADMAP_OFZ_MARKET.md still contains broken link/command %q", broken)
		}
	}
}

// v_bond_orderbook_minute is a public view: its quality and counters must not
// depend on the client's join_use_nulls setting. ClickHouse unit tests have no
// server, so the test extracts the real outer SELECT expressions and evaluates
// them with NULL for the unmatched LEFT JOIN side (join_use_nulls=1).
func TestBondOrderbookMinuteJoinUseNullsGapOnlyMinute(t *testing.T) {
	sql := buildBondOrderbookMinuteSelect("")
	validExpr := minuteOuterExpr(t, sql, "valid_snapshot_count")
	gapExpr := minuteOuterExpr(t, sql, "gap_count")
	qualityExpr := minuteOuterExpr(t, sql, "quality")

	// Gap-only minute: snap_minutes has no row (all sm.* NULL), gaps has one gap.
	gapOnly := map[string]any{
		"sm.snapshot_count":       nil,
		"sm.valid_snapshot_count": nil,
		"sm.last_mid":             nil,
		"sm.last_valid_mid":       nil,
		"sm.last_valid_at":        nil,
		"sm.bid":                  nil,
		"sm.ask":                  nil,
		"sm.spread_bp":            nil,
		"sm.bid_depth_qty":        nil,
		"sm.ask_depth_qty":        nil,
		"g.gap_count":             int64(1),
	}
	if got := evalMinuteExpr(t, validExpr, gapOnly); got != int64(0) {
		t.Fatalf("gap-only minute under join_use_nulls=1: valid_snapshot_count = %#v, want 0 (NOT NULL); expr=%s", got, validExpr)
	}
	if got := evalMinuteExpr(t, gapExpr, gapOnly); got != int64(1) {
		t.Fatalf("gap-only minute under join_use_nulls=1: gap_count = %#v, want 1; expr=%s", got, gapExpr)
	}
	if got := evalMinuteExpr(t, qualityExpr, gapOnly); got != "gap" {
		t.Fatalf("gap-only minute under join_use_nulls=1: quality = %#v, want gap (not invalid/NULL); expr=%s", got, qualityExpr)
	}

	// Snapshot-only minute: gaps has no row (g.gap_count NULL), snap_minutes has a valid snapshot.
	snapshotOnly := map[string]any{
		"sm.snapshot_count":       int64(2),
		"sm.valid_snapshot_count": int64(2),
		"sm.last_mid":             float64(100),
		"sm.last_valid_mid":       float64(100),
		"sm.last_valid_at":        nil,
		"sm.bid":                  nil,
		"sm.ask":                  nil,
		"sm.spread_bp":            nil,
		"sm.bid_depth_qty":        nil,
		"sm.ask_depth_qty":        nil,
		"g.gap_count":             nil,
	}
	if got := evalMinuteExpr(t, gapExpr, snapshotOnly); got != int64(0) {
		t.Fatalf("snapshot-only minute under join_use_nulls=1: gap_count = %#v, want 0 (NOT NULL); expr=%s", got, gapExpr)
	}
	if got := evalMinuteExpr(t, validExpr, snapshotOnly); got != int64(2) {
		t.Fatalf("snapshot-only minute under join_use_nulls=1: valid_snapshot_count = %#v, want 2; expr=%s", got, validExpr)
	}
	if got := evalMinuteExpr(t, qualityExpr, snapshotOnly); got != "ok" {
		t.Fatalf("snapshot-only minute under join_use_nulls=1: quality = %#v, want ok; expr=%s", got, qualityExpr)
	}
}

func minuteOuterExpr(t *testing.T, sql, alias string) string {
	t.Helper()
	idx := strings.LastIndex(sql, "\nSELECT ")
	if idx < 0 {
		t.Fatalf("outer SELECT not found in v_bond_orderbook_minute SQL:\n%s", sql)
	}
	for _, line := range strings.Split(sql[idx+1:], "\n") {
		trimmed := strings.TrimSuffix(strings.TrimSpace(line), ",")
		if suffix := " AS " + alias; strings.HasSuffix(trimmed, suffix) {
			return strings.TrimSpace(strings.TrimSuffix(trimmed, suffix))
		}
	}
	t.Fatalf("outer SELECT expression %q not found:\n%s", alias, sql)
	return ""
}

type minuteExprParser struct {
	t   *testing.T
	src string
	pos int
}

func evalMinuteExpr(t *testing.T, expr string, env map[string]any) any {
	t.Helper()
	p := &minuteExprParser{t: t, src: expr}
	val := p.parseComparison(env)
	p.skipSpace()
	if p.pos != len(p.src) {
		t.Fatalf("unexpected trailing text %q in expression %q", p.src[p.pos:], expr)
	}
	return val
}

func (p *minuteExprParser) skipSpace() {
	for p.pos < len(p.src) && (p.src[p.pos] == ' ' || p.src[p.pos] == '\n' || p.src[p.pos] == '\t') {
		p.pos++
	}
}

func (p *minuteExprParser) parseComparison(env map[string]any) any {
	left := p.parsePrimary(env)
	p.skipSpace()
	if p.pos < len(p.src) && p.src[p.pos] == '>' {
		p.pos++
		right := p.parsePrimary(env)
		if left == nil || right == nil {
			return nil
		}
		l, okL := left.(int64)
		r, okR := right.(int64)
		if !okL || !okR {
			p.t.Fatalf("comparison expects integers, got %#v > %#v in %q", left, right, p.src)
		}
		return l > r
	}
	return left
}

func (p *minuteExprParser) parsePrimary(env map[string]any) any {
	p.skipSpace()
	if p.pos >= len(p.src) {
		p.t.Fatalf("unexpected end of expression %q", p.src)
	}
	ch := p.src[p.pos]
	switch {
	case ch == '(':
		p.pos++
		val := p.parseComparison(env)
		p.skipSpace()
		if p.pos >= len(p.src) || p.src[p.pos] != ')' {
			p.t.Fatalf("missing ')' in expression %q", p.src)
		}
		p.pos++
		return val
	case ch == '\'':
		p.pos++
		start := p.pos
		for p.pos < len(p.src) && p.src[p.pos] != '\'' {
			p.pos++
		}
		if p.pos >= len(p.src) {
			p.t.Fatalf("unterminated string in expression %q", p.src)
		}
		s := p.src[start:p.pos]
		p.pos++
		return s
	case ch >= '0' && ch <= '9':
		start := p.pos
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
		n, err := strconv.ParseInt(p.src[start:p.pos], 10, 64)
		if err != nil {
			p.t.Fatalf("bad integer %q in expression %q", p.src[start:p.pos], p.src)
		}
		return n
	}
	start := p.pos
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.' {
			p.pos++
			continue
		}
		break
	}
	if start == p.pos {
		p.t.Fatalf("unexpected character %q in expression %q", p.src[p.pos], p.src)
	}
	ident := p.src[start:p.pos]
	p.skipSpace()
	if p.pos < len(p.src) && p.src[p.pos] == '(' {
		p.pos++
		if ident == "CAST" {
			// CAST(NULL AS Nullable(...)) evaluates to NULL.
			depth := 1
			for p.pos < len(p.src) && depth > 0 {
				switch p.src[p.pos] {
				case '(':
					depth++
				case ')':
					depth--
				}
				p.pos++
			}
			return nil
		}
		var args []any
		p.skipSpace()
		if p.pos < len(p.src) && p.src[p.pos] != ')' {
			for {
				args = append(args, p.parseComparison(env))
				p.skipSpace()
				if p.pos < len(p.src) && p.src[p.pos] == ',' {
					p.pos++
					continue
				}
				break
			}
		}
		p.skipSpace()
		if p.pos >= len(p.src) || p.src[p.pos] != ')' {
			p.t.Fatalf("missing ')' after %s in expression %q", ident, p.src)
		}
		p.pos++
		switch ident {
		case "ifNull":
			if len(args) != 2 {
				p.t.Fatalf("ifNull expects 2 args, got %d in %q", len(args), p.src)
			}
			if args[0] == nil {
				return args[1]
			}
			return args[0]
		case "if":
			if len(args) != 3 {
				p.t.Fatalf("if expects 3 args, got %d in %q", len(args), p.src)
			}
			if minuteExprTruthy(args[0]) {
				return args[1]
			}
			return args[2]
		case "multiIf":
			if len(args) < 3 || len(args)%2 == 0 {
				p.t.Fatalf("multiIf expects condition/value pairs plus default, got %d args in %q", len(args), p.src)
			}
			for i := 0; i+1 < len(args)-1; i += 2 {
				if minuteExprTruthy(args[i]) {
					return args[i+1]
				}
			}
			return args[len(args)-1]
		default:
			p.t.Fatalf("unsupported function %s in expression %q", ident, p.src)
		}
	}
	val, ok := env[ident]
	if !ok {
		p.t.Fatalf("unknown identifier %q in expression %q", ident, p.src)
	}
	return val
}

func minuteExprTruthy(v any) bool {
	switch x := v.(type) {
	case nil:
		// ClickHouse multiIf/if treat a NULL condition as not matched.
		return false
	case bool:
		return x
	case int64:
		return x != 0
	default:
		return false
	}
}

func TestBondThinV1InstrumentScaleConsistency(t *testing.T) {
	observed := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	days := testDays(20)
	const scaleReason = "excluded_instrument_scale"

	build := func(extraInstrument *bondInstrumentDailyRow) ([]bondResearchUniverseRow, map[string]bondResearchUniverseRow) {
		input := testUniverseBase([]string{boardTQCB}, 20)
		for i := 0; i < 10; i++ {
			sec := fmt.Sprintf("A%d", i)
			input.Instruments = append(input.Instruments, testInstrumentRow(boardTQCB, sec, "RUB", observed))
			input.Days = append(input.Days, testDaysForCandidate(days, boardTQCB, sec, float64((i+1)*100), 5, float64((i+1)*10), false)...)
		}
		if extraInstrument != nil {
			row := *extraInstrument
			input.Instruments = append(input.Instruments, row)
			input.Days = append(input.Days, testDaysForCandidate(days, boardTQCB, row.SecCode, 999999, 5, 9999, false)...)
		}
		res, err := BuildResearchUniverse(input)
		if err != nil {
			t.Fatal(err)
		}
		byKey := map[string]bondResearchUniverseRow{}
		for _, row := range res.Rows {
			byKey[row.Board+"|"+row.SecCode] = row
		}
		return res.Rows, byKey
	}

	// Mismatch: minstep*10^decimals != 1 (0.01 * 10^4 = 100) — explicit
	// instrument-scale exclusion, not selected, excluded from thresholds even
	// with extreme metrics.
	bad := testInstrumentRow(boardTQCB, "BADSCALE", "RUB", observed)
	bad.Minstep = floatPtr(0.01)
	bad.Decimals = testU8(4)
	_, byKey := build(&bad)
	if row := byKey["TQCB|BADSCALE"]; row.ExclusionReason != scaleReason || row.Selected || row.ThresholdPopulation != 10 ||
		row.TurnoverRubP60 == nil || *row.TurnoverRubP60 != 600 {
		t.Fatalf("mismatched minstep/decimals must be excluded_instrument_scale and out of threshold population: %+v", row)
	}
	if row := byKey["TQCB|A9"]; !row.Selected || row.ExclusionReason != "" || row.ThresholdPopulation != 10 {
		t.Fatalf("valid scale candidate must stay selected with population 10: %+v", row)
	}
	if row := byKey["TQCB|A5"]; row.TurnoverRubP60 == nil || *row.TurnoverRubP60 != 600 || row.SpreadBPP60 == nil || *row.SpreadBPP60 != 60 {
		t.Fatalf("mismatch candidate leaked into quantiles: %+v", row)
	}

	// Valid scale: 0.0001 * 10^4 == 1 passes (covered by A0..A9 above).
	if row := byKey["TQCB|A0"]; row.ExclusionReason == scaleReason {
		t.Fatalf("valid 0.0001/4 scale was rejected: %+v", row)
	}

	// Missing minstep or decimals: existing completeness rules unchanged
	// (no scale exclusion; candidate participates in threshold population).
	missing := testInstrumentRow(boardTQCB, "MISSINGSCALE", "RUB", observed)
	missing.Minstep = nil
	_, byMissing := build(&missing)
	if row := byMissing["TQCB|MISSINGSCALE"]; row.ExclusionReason == scaleReason || row.ThresholdPopulation != 11 {
		t.Fatalf("missing minstep must not trigger scale exclusion: %+v", row)
	}
	missingDecimals := testInstrumentRow(boardTQCB, "MISSINGDEC", "RUB", observed)
	missingDecimals.Decimals = nil
	_, byMissingDec := build(&missingDecimals)
	if row := byMissingDec["TQCB|MISSINGDEC"]; row.ExclusionReason == scaleReason || row.ThresholdPopulation != 11 {
		t.Fatalf("missing decimals must not trigger scale exclusion: %+v", row)
	}
}
