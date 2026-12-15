package bonds

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	rulesetBondThinV1 = "bond-thin-v1"

	bondResearchUniverseImporter = "bond_research_universe"
	bondResearchUniverseTable    = "bond_research_universe"
	bondResearchUniverseInsert   = "INSERT INTO " + bondResearchUniverseTable

	formationWindowTradingDays = 20
	minValidDays               = 10
	minCompleteCandidates      = 10
	liquidityMinTradeCount     = 5.0
	liquidityTurnoverQuantile  = 0.60
	thinSpreadQuantile         = 0.60
	thinTradeCountQuantile     = 0.50

	universeStatusWarmup                 = "warmup"
	universeStatusInsufficientCandidates = "insufficient_candidates"
	universeStatusFormed                 = "formed"

	exclusionWarmup                 = "warmup"
	exclusionInsufficientDays       = "excluded_insufficient_days"
	exclusionMissingFX              = "excluded_missing_fx"
	exclusionMissingSpread          = "excluded_missing_spread"
	exclusionInstrumentScale        = "excluded_instrument_scale"
	exclusionLiquidityGate          = "excluded_liquidity_gate"
	exclusionThinBookGate           = "excluded_thin_book_gate"
	exclusionInsufficientCandidates = "insufficient_candidates"

	researchExportSchemaVersion = 1
	researchExportVersion       = "bond-research-export-v1"
	researchSQLVersion          = "bond-research-sql-v1"

	researchMonthEnv   = "BOND_RESEARCH_MONTH"
	researchCutoffEnv  = "BOND_RESEARCH_CUTOFF"
	researchRulesetEnv = "BOND_RESEARCH_RULESET"
)

const bondResearchUniverseDdl = `CREATE TABLE IF NOT EXISTS %s (
    ruleset_version LowCardinality(String),
    universe_month Date,
    board LowCardinality(String),
    sec_code LowCardinality(String),
    universe_status LowCardinality(String),
    selected UInt8,
    exclusion_reason LowCardinality(String),
    formation_start_date Nullable(Date),
    formation_end_date Nullable(Date),
    required_formation_days UInt8,
    valid_days UInt8,
    instrument_status LowCardinality(String),
    currency LowCardinality(String),
    turnover_rub Nullable(Float64),
    trade_count Nullable(Float64),
    spread_bp Nullable(Float64),
    turnover_rub_p60 Nullable(Float64),
    spread_bp_p60 Nullable(Float64),
    trade_count_p50 Nullable(Float64),
    min_liquidity_trade_count UInt8,
    threshold_population UInt16,
    fx_rate Nullable(Float64),
    fx_published_at Nullable(DateTime64(3, 'UTC')),
    fx_source String,
    cutoff DateTime64(3, 'UTC'),
    first_evaluation_ts DateTime64(3, 'UTC'),
    input_hash String,
    created_at DateTime64(3, 'UTC'),
    updated_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (ruleset_version, universe_month, board, sec_code)`

type UniverseDayData struct {
	Date        time.Time
	Board       string
	SecCode     string
	TradeCount  uint32
	PriceQtySum float64
	// TapeCovered must come from independent tape-coverage evidence (or a
	// non-zero TradeCount); BookCovered from main-session orderbook snapshots.
	TapeCovered bool
	BookCovered bool
	SpreadsBP   []float64
}

type UniverseInput struct {
	RulesetVersion string
	UniverseMonth  time.Time
	Cutoff         time.Time
	CreatedAt      time.Time
	Calendar       []sessionCalendarRow
	Instruments    []bondInstrumentDailyRow
	FX             []bondFXSnapshotRow
	Days           []UniverseDayData
}

type bondResearchUniverseRow struct {
	RulesetVersion         string
	UniverseMonth          time.Time
	Board                  string
	SecCode                string
	UniverseStatus         string
	Selected               bool
	ExclusionReason        string
	FormationStartDate     time.Time
	FormationEndDate       time.Time
	RequiredFormationDays  uint8
	ValidDays              uint8
	InstrumentStatus       string
	Currency               string
	TurnoverRub            *float64
	TradeCount             *float64
	SpreadBP               *float64
	TurnoverRubP60         *float64
	SpreadBPP60            *float64
	TradeCountP50          *float64
	MinLiquidityTradeCount uint8
	ThresholdPopulation    uint16
	FXRate                 *float64
	FXPublishedAt          *time.Time
	FXSource               string
	Cutoff                 time.Time
	FirstEvaluationTS      time.Time
	InputHash              string
	CreatedAt              time.Time
	UpdatedAt              time.Time
}

type UniverseResult struct {
	Rows              []bondResearchUniverseRow
	InputHash         string
	FirstEvaluationTS time.Time
	Status            string
	BoardStatus       map[string]string
}

func nearestRankQuantile(values []float64, p float64) (float64, bool) {
	if len(values) == 0 {
		return 0, false
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	rank := int(math.Ceil(p*float64(len(sorted)) - 1e-12))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1], true
}

func exactMedian(values []float64) (float64, bool) {
	if len(values) == 0 {
		return 0, false
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2], true
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2, true
}

func firstEvaluationTS(month time.Time) time.Time {
	return time.Date(month.Year(), month.Month(), month.Day(), 0, 0, 0, 0, moscowLocation).UTC()
}

func BuildResearchUniverse(input UniverseInput) (UniverseResult, error) {
	res := UniverseResult{BoardStatus: map[string]string{}}
	if input.RulesetVersion == "" {
		input.RulesetVersion = rulesetBondThinV1
	}
	if input.RulesetVersion != rulesetBondThinV1 {
		return res, fmt.Errorf("research universe: unsupported ruleset_version %q", input.RulesetVersion)
	}
	if input.UniverseMonth.IsZero() || input.UniverseMonth.Day() != 1 {
		return res, fmt.Errorf("research universe: universe_month must be first day of month")
	}
	if input.Cutoff.IsZero() || input.CreatedAt.IsZero() {
		return res, fmt.Errorf("research universe: cutoff and created_at are required")
	}
	monthDate := dateOnly(input.UniverseMonth)
	firstEval := firstEvaluationTS(monthDate)
	if input.Cutoff.After(input.CreatedAt) {
		return res, fmt.Errorf("research universe: cutoff %s must not be after created_at %s", input.Cutoff.Format(time.RFC3339Nano), input.CreatedAt.Format(time.RFC3339Nano))
	}
	if !input.CreatedAt.Before(firstEval) {
		return res, fmt.Errorf("research universe: created_at %s must be before first_evaluation_ts %s (no backdated formation)", input.CreatedAt.Format(time.RFC3339Nano), firstEval.Format(time.RFC3339Nano))
	}
	input.Cutoff = input.Cutoff.UTC()
	input.CreatedAt = input.CreatedAt.UTC()
	res.FirstEvaluationTS = firstEval

	boardFormationDays := map[string][]time.Time{}
	formationSet := map[string]time.Time{}
	for _, board := range mainBondBoards {
		days, _ := formationWindowDays(input.Calendar, board, monthDate, input.Cutoff)
		boardFormationDays[board] = days
		for _, day := range days {
			formationSet[board+"|"+dateOnly(day).Format(dateLayout)] = dateOnly(day)
		}
	}
	res.InputHash = universeInputHash(input, monthDate, formationSet)

	dayIndex := map[string]UniverseDayData{}
	for _, item := range input.Days {
		key := strings.ToUpper(strings.TrimSpace(item.Board)) + "|" + strings.TrimSpace(item.SecCode) + "|" + dateOnly(item.Date).Format(dateLayout)
		dayIndex[key] = item
	}

	for _, board := range mainBondBoards {
		candidates := latestUniverseCandidates(input.Instruments, board, input.Cutoff)
		days := boardFormationDays[board]
		boardWarmup := len(days) < formationWindowTradingDays
		rows := make([]bondResearchUniverseRow, 0, len(candidates))
		for _, cand := range candidates {
			row := bondResearchUniverseRow{
				RulesetVersion: rulesetBondThinV1, UniverseMonth: monthDate,
				Board: board, SecCode: cand.SecCode,
				RequiredFormationDays:  formationWindowTradingDays,
				MinLiquidityTradeCount: uint8(liquidityMinTradeCount),
				InstrumentStatus:       cand.Status, Currency: transaqCurrency(cand.Currency),
				Cutoff: input.Cutoff, FirstEvaluationTS: firstEval,
				InputHash: res.InputHash, CreatedAt: input.CreatedAt, UpdatedAt: input.CreatedAt,
			}
			if len(days) > 0 {
				row.FormationStartDate = dateOnly(days[0])
				row.FormationEndDate = dateOnly(days[len(days)-1])
			}
			if boardWarmup {
				row.UniverseStatus = universeStatusWarmup
				row.ExclusionReason = exclusionWarmup
				rows = append(rows, row)
				continue
			}
			computeCandidateMetrics(&row, input, board, cand, days, dayIndex)
			rows = append(rows, row)
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].SecCode < rows[j].SecCode })
		if boardWarmup {
			res.BoardStatus[board] = universeStatusWarmup
			res.Rows = append(res.Rows, rows...)
			continue
		}
		boardStatus := evaluateUniverseBoard(board, rows)
		res.BoardStatus[board] = boardStatus
		for i := range rows {
			rows[i].UniverseStatus = boardStatus
		}
		res.Rows = append(res.Rows, rows...)
	}
	res.Status = universeStatusInsufficientCandidates
	for _, status := range res.BoardStatus {
		if status == universeStatusFormed {
			res.Status = universeStatusFormed
			break
		}
		if status == universeStatusWarmup {
			res.Status = universeStatusWarmup
		}
	}
	return res, nil
}

func latestUniverseCandidates(instruments []bondInstrumentDailyRow, board string, cutoff time.Time) []bondInstrumentDailyRow {
	latest := map[string]bondInstrumentDailyRow{}
	for _, row := range instruments {
		if strings.ToUpper(strings.TrimSpace(row.Board)) != board || row.ObservedAt.After(cutoff) {
			continue
		}
		code := strings.TrimSpace(row.SecCode)
		if code == "" {
			continue
		}
		prev, ok := latest[code]
		if !ok || instrumentVersionAfter(row, prev) {
			latest[code] = row
		}
	}
	out := make([]bondInstrumentDailyRow, 0, len(latest))
	for _, row := range latest {
		if row.Status != instrumentStatusActive {
			continue
		}
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SecCode < out[j].SecCode })
	return out
}

// instrumentScaleConsistent enforces spec 5.2: when both PIT minstep and
// decimals are present, minstep is exactly one unit of the last decimal digit
// (minstep * 10^decimals == 1) within a small float tolerance. Missing values
// stay governed by the existing completeness rules.
func instrumentScaleConsistent(minstep *float64, decimals *uint8) bool {
	if minstep == nil || decimals == nil {
		return true
	}
	return math.Abs(*minstep*math.Pow10(int(*decimals))-1) <= 1e-6
}

func computeCandidateMetrics(row *bondResearchUniverseRow, input UniverseInput, board string, cand bondInstrumentDailyRow,
	days []time.Time, dayIndex map[string]UniverseDayData) {
	missingFX := false
	scaleInvalid := false
	var fxLast *bondFXSnapshotRow
	var turnovers, trades, spreads []float64
	for _, day := range days {
		sel := selectSessionDay(input.Calendar, board, day, input.Cutoff)
		if !sel.HasMain || sel.MainEnd.After(input.Cutoff) {
			continue
		}
		dayStart := sel.MainStart
		dayLimit := dayStart
		if input.Cutoff.Before(dayLimit) {
			dayLimit = input.Cutoff
		}
		inst, ok := selectInstrumentVersion(input.Instruments, board, cand.SecCode, day, dayLimit)
		if !ok || inst.Lotsize == nil || inst.Facevalue == nil || *inst.Lotsize == 0 || *inst.Facevalue <= 0 {
			continue
		}
		if !instrumentScaleConsistent(inst.Minstep, inst.Decimals) {
			scaleInvalid = true
			continue
		}
		key := board + "|" + cand.SecCode + "|" + dateOnly(day).Format(dateLayout)
		dayData, ok := dayIndex[key]
		if !ok {
			continue
		}
		tapeCovered := dayData.TapeCovered || dayData.TradeCount > 0
		if !tapeCovered || !dayData.BookCovered {
			continue
		}
		currency := transaqCurrency(inst.Currency)
		fxRate := 1.0
		fxOK := true
		if currency != "RUB" {
			fxRow, found := selectFXRate(input.FX, currency, day, dayLimit)
			if !found {
				missingFX = true
				fxOK = false
			} else {
				fxRate = fxRow.Rate
				row.FXRate = optFloatPtr(fxRow.Rate)
				row.FXPublishedAt = timePtrUTC(fxRow.PublishedAt)
				row.FXSource = fxRow.Source
				copied := fxRow
				fxLast = &copied
			}
		}
		row.ValidDays++
		trades = append(trades, float64(dayData.TradeCount))
		if fxOK {
			turnover := dayData.PriceQtySum * (*inst.Facevalue) / 100.0 * float64(*inst.Lotsize) * fxRate
			turnovers = append(turnovers, turnover)
		}
		if len(dayData.SpreadsBP) > 0 {
			if med, ok := exactMedian(dayData.SpreadsBP); ok {
				spreads = append(spreads, med)
			}
		}
	}
	if scaleInvalid {
		row.ExclusionReason = exclusionInstrumentScale
		return
	}
	if row.ValidDays == 0 {
		row.ExclusionReason = exclusionInsufficientDays
		return
	}
	if tradesMed, ok := exactMedian(trades); ok {
		row.TradeCount = optFloatPtr(tradesMed)
	}
	if len(spreads) > 0 {
		if spreadMed, ok := exactMedian(spreads); ok {
			row.SpreadBP = optFloatPtr(spreadMed)
		}
	}
	if !missingFX {
		if turnoverMed, ok := exactMedian(turnovers); ok {
			row.TurnoverRub = optFloatPtr(turnoverMed)
		}
	}
	_ = fxLast
	if missingFX {
		row.ExclusionReason = exclusionMissingFX
		row.TurnoverRub = nil
		row.FXRate = nil
		row.FXPublishedAt = nil
		row.FXSource = ""
		return
	}
	if int(row.ValidDays) < minValidDays {
		row.ExclusionReason = exclusionInsufficientDays
		return
	}
	if row.SpreadBP == nil {
		row.ExclusionReason = exclusionMissingSpread
		return
	}
	row.ExclusionReason = ""
}

func evaluateUniverseBoard(board string, rows []bondResearchUniverseRow) string {
	pop := make([]int, 0, len(rows))
	for i := range rows {
		if rows[i].ExclusionReason == "" && rows[i].TurnoverRub != nil && rows[i].TradeCount != nil && rows[i].SpreadBP != nil {
			pop = append(pop, i)
		}
	}
	for i := range rows {
		rows[i].ThresholdPopulation = uint16(len(pop))
	}
	if len(pop) < minCompleteCandidates {
		for i := range rows {
			rows[i].Selected = false
			if rows[i].ExclusionReason == "" {
				rows[i].ExclusionReason = exclusionInsufficientCandidates
			}
			rows[i].TurnoverRubP60 = nil
			rows[i].SpreadBPP60 = nil
			rows[i].TradeCountP50 = nil
		}
		return universeStatusInsufficientCandidates
	}
	turnovers := make([]float64, 0, len(pop))
	spreads := make([]float64, 0, len(pop))
	trades := make([]float64, 0, len(pop))
	for _, idx := range pop {
		turnovers = append(turnovers, *rows[idx].TurnoverRub)
		spreads = append(spreads, *rows[idx].SpreadBP)
		trades = append(trades, *rows[idx].TradeCount)
	}
	t60, _ := nearestRankQuantile(turnovers, liquidityTurnoverQuantile)
	s60, _ := nearestRankQuantile(spreads, thinSpreadQuantile)
	tc50, _ := nearestRankQuantile(trades, thinTradeCountQuantile)
	for i := range rows {
		rows[i].TurnoverRubP60 = optFloatPtr(t60)
		rows[i].SpreadBPP60 = optFloatPtr(s60)
		rows[i].TradeCountP50 = optFloatPtr(tc50)
		rows[i].MinLiquidityTradeCount = uint8(liquidityMinTradeCount)
		if rows[i].ExclusionReason != "" {
			rows[i].Selected = false
			continue
		}
		liquidityPass := *rows[i].TurnoverRub >= t60 && *rows[i].TradeCount >= liquidityMinTradeCount
		thinPass := *rows[i].SpreadBP >= s60 && *rows[i].TradeCount <= tc50
		if liquidityPass && thinPass {
			rows[i].Selected = true
			rows[i].ExclusionReason = ""
		} else if !liquidityPass {
			rows[i].Selected = false
			rows[i].ExclusionReason = exclusionLiquidityGate
		} else {
			rows[i].Selected = false
			rows[i].ExclusionReason = exclusionThinBookGate
		}
	}
	return universeStatusFormed
}

func timePtrUTC(t time.Time) *time.Time {
	v := t.UTC()
	return &v
}

func universeInputHash(input UniverseInput, monthDate time.Time, formationSet map[string]time.Time) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "ruleset=%s\nmonth=%s\ncutoff=%s\n", input.RulesetVersion, monthDate.Format(dateLayout), input.Cutoff.UTC().Format(time.RFC3339Nano))
	cal := make([]sessionCalendarRow, 0, len(input.Calendar))
	for _, row := range input.Calendar {
		date := dateOnly(row.Date)
		if !row.ObservedAt.After(input.Cutoff) && !row.EffectiveFrom.After(date) && date.Before(monthDate) {
			cal = append(cal, row)
		}
	}
	sort.Slice(cal, func(i, j int) bool {
		a, b := cal[i], cal[j]
		if !a.Date.Equal(b.Date) {
			return a.Date.Before(b.Date)
		}
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		if a.Regime != b.Regime {
			return a.Regime < b.Regime
		}
		if !a.EffectiveFrom.Equal(b.EffectiveFrom) {
			return a.EffectiveFrom.Before(b.EffectiveFrom)
		}
		if a.SourceHash != b.SourceHash {
			return a.SourceHash < b.SourceHash
		}
		return a.ObservedAt.Before(b.ObservedAt)
	})
	for _, row := range cal {
		_, _ = fmt.Fprintf(h, "cal|%s|%s|%s|%s|%s|%s|%s|%s|%s\n", row.Date.Format(dateLayout), row.Board, row.Regime,
			row.StartAt.UTC().Format(time.RFC3339Nano), row.EndAt.UTC().Format(time.RFC3339Nano),
			row.ObservedAt.UTC().Format(time.RFC3339Nano), row.EffectiveFrom.Format(dateLayout), row.Source, row.SourceHash)
	}
	var inst []bondInstrumentDailyRow
	for _, row := range input.Instruments {
		if !row.ObservedAt.After(input.Cutoff) && dateOnly(row.Date).Before(monthDate) {
			inst = append(inst, row)
		}
	}
	sort.Slice(inst, func(i, j int) bool {
		a, b := inst[i], inst[j]
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		if a.SecCode != b.SecCode {
			return a.SecCode < b.SecCode
		}
		if !a.Date.Equal(b.Date) {
			return a.Date.Before(b.Date)
		}
		if !a.ObservedAt.Equal(b.ObservedAt) {
			return a.ObservedAt.Before(b.ObservedAt)
		}
		return a.SourceHash < b.SourceHash
	})
	for _, row := range inst {
		_, _ = fmt.Fprintf(h, "inst|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s\n", row.Date.Format(dateLayout), row.Board, row.SecCode,
			formatOptionalUint32(row.Lotsize), formatOptionalFloat(row.Facevalue), row.Currency,
			formatOptionalFloat(row.Minstep), formatOptionalUint8(row.Decimals), row.Status, row.Source,
			row.SourceHash, row.ObservedAt.UTC().Format(time.RFC3339Nano))
	}
	var fx []bondFXSnapshotRow
	for _, row := range input.FX {
		if !row.ObservedAt.After(input.Cutoff) && !row.PublishedAt.After(input.Cutoff) && dateOnly(row.EffectiveFrom).Before(monthDate) {
			fx = append(fx, row)
		}
	}
	sort.Slice(fx, func(i, j int) bool {
		a, b := fx[i], fx[j]
		if a.Currency != b.Currency {
			return a.Currency < b.Currency
		}
		if !a.EffectiveFrom.Equal(b.EffectiveFrom) {
			return a.EffectiveFrom.Before(b.EffectiveFrom)
		}
		if !a.PublishedAt.Equal(b.PublishedAt) {
			return a.PublishedAt.Before(b.PublishedAt)
		}
		return a.SourceHash < b.SourceHash
	})
	for _, row := range fx {
		_, _ = fmt.Fprintf(h, "fx|%s|%d|%s|%s|%s|%s|%s|%s\n", row.Currency, row.Nominal, formatFloat(row.Rate),
			row.EffectiveFrom.Format(dateLayout), row.ObservedAt.UTC().Format(time.RFC3339Nano),
			row.PublishedAt.UTC().Format(time.RFC3339Nano), row.Source, row.SourceHash)
	}
	var days []UniverseDayData
	for _, item := range input.Days {
		key := strings.ToUpper(strings.TrimSpace(item.Board)) + "|" + strings.TrimSpace(item.SecCode) + "|" + dateOnly(item.Date).Format(dateLayout)
		if _, ok := formationSet[key]; !ok {
			continue
		}
		days = append(days, item)
	}
	sort.Slice(days, func(i, j int) bool {
		a, b := days[i], days[j]
		if !a.Date.Equal(b.Date) {
			return a.Date.Before(b.Date)
		}
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		return a.SecCode < b.SecCode
	})
	for _, item := range days {
		spreads := append([]float64(nil), item.SpreadsBP...)
		sort.Float64s(spreads)
		var sb strings.Builder
		for _, sp := range spreads {
			sb.WriteString(formatFloat(sp))
			sb.WriteByte(',')
		}
		_, _ = fmt.Fprintf(h, "day|%s|%s|%s|%d|%s|%t|%t|%s\n", dateOnly(item.Date).Format(dateLayout), item.Board, item.SecCode,
			item.TradeCount, formatFloat(item.PriceQtySum), item.TapeCovered, item.BookCovered, sb.String())
	}
	return hex.EncodeToString(h.Sum(nil))
}

func optFloatPtr(v float64) *float64 { return &v }

func formatFloat(v float64) string {
	if v == 0 {
		return "0"
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// --- importer ---

type bondResearchUniverse struct {
	now func() time.Time
}

func (s *bondResearchUniverse) Name() string { return bondResearchUniverseImporter }

func (s *bondResearchUniverse) nowTime() time.Time {
	if s != nil && s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func (s *bondResearchUniverse) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondResearchUniverseDdl, bondResearchUniverseTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondResearchUniverseTable, err)
	}
	monthRaw := strings.TrimSpace(os.Getenv(researchMonthEnv))
	if monthRaw == "" {
		log.Warnf("%s: %s не задан — формирование юниверса пропущено (warmup)", bondResearchUniverseTable, researchMonthEnv)
		return 0, s.publish(ctx, conn)
	}
	monthParsed, err := time.Parse("2006-01", monthRaw)
	if err != nil {
		return 0, fmt.Errorf("%s: %s=%q: %w", bondResearchUniverseTable, researchMonthEnv, monthRaw, err)
	}
	monthDate := dateOnly(monthParsed)
	cutoffRaw := strings.TrimSpace(os.Getenv(researchCutoffEnv))
	if cutoffRaw == "" {
		return 0, fmt.Errorf("%s: %s обязателен (explicit as-of/cutoff; volatile now() запрещён)", bondResearchUniverseTable, researchCutoffEnv)
	}
	cutoff, err := time.Parse(time.RFC3339Nano, cutoffRaw)
	if err != nil {
		return 0, fmt.Errorf("%s: %s=%q: %w", bondResearchUniverseTable, researchCutoffEnv, cutoffRaw, err)
	}
	ruleset := strings.TrimSpace(os.Getenv(researchRulesetEnv))
	if ruleset == "" {
		ruleset = rulesetBondThinV1
	}
	now := s.nowTime()
	input, err := loadResearchUniverseInput(ctx, conn, ruleset, monthDate, cutoff, now)
	if err != nil {
		return 0, err
	}
	result, err := BuildResearchUniverse(input)
	if err != nil {
		return 0, err
	}
	var existing, immutable uint64
	var existingHash string
	if err = conn.QueryRow(ctx,
		"SELECT count(), any(input_hash), countIf(universe_status != '"+universeStatusWarmup+"') FROM "+bondResearchUniverseTable+" FINAL WHERE ruleset_version = ? AND universe_month = ?",
		ruleset, monthDate).Scan(&existing, &existingHash, &immutable); err != nil {
		return 0, fmt.Errorf("%s: check existing cohort: %w", bondResearchUniverseTable, err)
	}
	if existing > 0 {
		if immutable == 0 {
			if existingHash == result.InputHash {
				log.Infof("%s: warmup rows for %s/%s already observed (input_hash=%s) — no-op, created_at preserved",
					bondResearchUniverseTable, ruleset, monthDate.Format("2006-01"), existingHash)
				return 0, s.publish(ctx, conn)
			}
			log.Infof("%s: replacing warmup rows for %s/%s (old input_hash=%s, new input_hash=%s)",
				bondResearchUniverseTable, ruleset, monthDate.Format("2006-01"), existingHash, result.InputHash)
		} else {
			if existingHash != result.InputHash {
				return 0, fmt.Errorf("%s: cohort %s/%s is already finalized (formed or insufficient_candidates) with input_hash=%s, refusing different input_hash=%s (immutable membership)",
					bondResearchUniverseTable, ruleset, monthDate.Format("2006-01"), existingHash, result.InputHash)
			}
			log.Infof("%s: cohort %s/%s is already finalized (formed or insufficient_candidates, input_hash=%s) — no-op, created_at preserved",
				bondResearchUniverseTable, ruleset, monthDate.Format("2006-01"), existingHash)
			return 0, s.publish(ctx, conn)
		}
	}
	if len(result.Rows) > 0 {
		batch, batchErr := conn.PrepareBatch(ctx, bondResearchUniverseInsert)
		if batchErr != nil {
			return 0, fmt.Errorf("%s: prepare batch: %w", bondResearchUniverseTable, batchErr)
		}
		for _, row := range result.Rows {
			if err = appendUniverseRow(batch, row); err != nil {
				_ = batch.Abort()
				return 0, fmt.Errorf("%s: append %s/%s: %w", bondResearchUniverseTable, row.Board, row.SecCode, err)
			}
			count++
		}
		if err = batch.Send(); err != nil {
			return 0, fmt.Errorf("%s: send batch: %w", bondResearchUniverseTable, err)
		}
	}
	log.Infof("%s: rows=%d, ruleset=%s, month=%s, status=%s, input_hash=%s",
		bondResearchUniverseTable, count, ruleset, monthDate.Format("2006-01"), result.Status, result.InputHash)
	return count, s.publish(ctx, conn)
}

func appendUniverseRow(batch driver.Batch, row bondResearchUniverseRow) error {
	selected := uint8(0)
	if row.Selected {
		selected = 1
	}
	return batch.Append(
		row.RulesetVersion, row.UniverseMonth, row.Board, row.SecCode,
		row.UniverseStatus, selected, row.ExclusionReason,
		nullableTime(row.FormationStartDate), nullableTime(row.FormationEndDate),
		row.RequiredFormationDays, row.ValidDays, row.InstrumentStatus, row.Currency,
		nullableFloatPtr(row.TurnoverRub), nullableFloatPtr(row.TradeCount), nullableFloatPtr(row.SpreadBP),
		nullableFloatPtr(row.TurnoverRubP60), nullableFloatPtr(row.SpreadBPP60), nullableFloatPtr(row.TradeCountP50),
		row.MinLiquidityTradeCount, row.ThresholdPopulation,
		nullableFloatPtr(row.FXRate), nullableTimePtr(row.FXPublishedAt), row.FXSource,
		row.Cutoff, row.FirstEvaluationTS, row.InputHash, row.CreatedAt, row.UpdatedAt,
	)
}

func nullableTimePtr(value *time.Time) any {
	if value == nil {
		return nil
	}
	return value.UTC()
}

func (s *bondResearchUniverse) publish(ctx context.Context, conn driver.Conn) error {
	if err := util.UpsertSeriesCatalog(ctx, conn, bondResearchSeriesMeta()); err != nil {
		return fmt.Errorf("%s: series catalog: %w", bondResearchUniverseTable, err)
	}
	for _, view := range []util.View{vTransaqOrderbookMain, vBondOrderbookMinute, vBondResearchUniverse} {
		created, err := util.CreateView(ctx, conn, view)
		if err != nil {
			return fmt.Errorf("%s: view %s: %w", bondResearchUniverseTable, view.Name, err)
		}
		if !created {
			log.Warnf("%s: view %s пропущена — нет исходной таблицы", bondResearchUniverseTable, view.Name)
		}
	}
	return nil
}

func loadResearchUniverseInput(ctx context.Context, conn driver.Conn, ruleset string, month, cutoff, created time.Time) (UniverseInput, error) {
	input := UniverseInput{RulesetVersion: ruleset, UniverseMonth: month, Cutoff: cutoff.UTC(), CreatedAt: created.UTC()}
	if ok, err := transaqTableExists(ctx, conn, bondSessionCalendarTable); err != nil {
		return input, err
	} else if ok {
		rows, err := conn.Query(ctx, "SELECT date, board, regime, start_at, end_at, observed_at, effective_from, source, source_hash FROM "+bondSessionCalendarTable+" FINAL")
		if err != nil {
			return input, fmt.Errorf("%s: read session calendar: %w", bondResearchUniverseTable, err)
		}
		for rows.Next() {
			var r sessionCalendarRow
			if err = rows.Scan(&r.Date, &r.Board, &r.Regime, &r.StartAt, &r.EndAt, &r.ObservedAt, &r.EffectiveFrom, &r.Source, &r.SourceHash); err != nil {
				_ = rows.Close()
				return input, fmt.Errorf("%s: scan session calendar: %w", bondResearchUniverseTable, err)
			}
			input.Calendar = append(input.Calendar, r)
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			return input, fmt.Errorf("%s: session calendar rows: %w", bondResearchUniverseTable, err)
		}
		if err = rows.Close(); err != nil {
			return input, fmt.Errorf("%s: close session calendar: %w", bondResearchUniverseTable, err)
		}
	}
	if ok, err := transaqTableExists(ctx, conn, bondInstrumentDailyTable); err != nil {
		return input, err
	} else if ok {
		rows, err := conn.Query(ctx, "SELECT date, board, sec_code, lotsize, facevalue, currency, minstep, decimals, status, source, source_hash, observed_at FROM "+bondInstrumentDailyTable+" FINAL WHERE observed_at <= ?", cutoff.UTC())
		if err != nil {
			return input, fmt.Errorf("%s: read instrument daily: %w", bondResearchUniverseTable, err)
		}
		for rows.Next() {
			var r bondInstrumentDailyRow
			var lotsize *uint32
			var facevalue, minstep *float64
			var decimals *uint8
			if err = rows.Scan(&r.Date, &r.Board, &r.SecCode, &lotsize, &facevalue, &r.Currency, &minstep, &decimals, &r.Status, &r.Source, &r.SourceHash, &r.ObservedAt); err != nil {
				_ = rows.Close()
				return input, fmt.Errorf("%s: scan instrument daily: %w", bondResearchUniverseTable, err)
			}
			r.Lotsize, r.Facevalue, r.Minstep, r.Decimals = lotsize, facevalue, minstep, decimals
			input.Instruments = append(input.Instruments, r)
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			return input, fmt.Errorf("%s: instrument daily rows: %w", bondResearchUniverseTable, err)
		}
		if err = rows.Close(); err != nil {
			return input, fmt.Errorf("%s: close instrument daily: %w", bondResearchUniverseTable, err)
		}
	}
	if ok, err := transaqTableExists(ctx, conn, bondFXSnapshotTable); err != nil {
		return input, err
	} else if ok {
		rows, err := conn.Query(ctx, "SELECT currency, nominal, rate, effective_from, observed_at, published_at, source, source_hash FROM "+bondFXSnapshotTable+" FINAL WHERE published_at <= ?", cutoff.UTC())
		if err != nil {
			return input, fmt.Errorf("%s: read FX snapshot: %w", bondResearchUniverseTable, err)
		}
		for rows.Next() {
			var r bondFXSnapshotRow
			if err = rows.Scan(&r.Currency, &r.Nominal, &r.Rate, &r.EffectiveFrom, &r.ObservedAt, &r.PublishedAt, &r.Source, &r.SourceHash); err != nil {
				_ = rows.Close()
				return input, fmt.Errorf("%s: scan FX snapshot: %w", bondResearchUniverseTable, err)
			}
			input.FX = append(input.FX, r)
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			return input, fmt.Errorf("%s: FX snapshot rows: %w", bondResearchUniverseTable, err)
		}
		if err = rows.Close(); err != nil {
			return input, fmt.Errorf("%s: close FX snapshot: %w", bondResearchUniverseTable, err)
		}
	}
	daySet := map[string]time.Time{}
	var minDay, maxDay time.Time
	for _, board := range mainBondBoards {
		days, ok := formationWindowDays(input.Calendar, board, month, input.Cutoff)
		if !ok {
			continue
		}
		for _, day := range days {
			key := board + "|" + dateOnly(day).Format(dateLayout)
			daySet[key] = dateOnly(day)
			if minDay.IsZero() || day.Before(minDay) {
				minDay = dateOnly(day)
			}
			if maxDay.IsZero() || day.After(maxDay) {
				maxDay = dateOnly(day)
			}
		}
	}
	if len(daySet) == 0 {
		return input, nil
	}
	dayData := map[string]*UniverseDayData{}
	getDay := func(board, sec string, day time.Time) *UniverseDayData {
		key := board + "|" + sec + "|" + dateOnly(day).Format(dateLayout)
		if v, ok := dayData[key]; ok {
			return v
		}
		v := &UniverseDayData{Date: dateOnly(day), Board: board, SecCode: sec}
		dayData[key] = v
		return v
	}
	if ok, err := transaqTableExists(ctx, conn, "transaq_trades"); err != nil {
		return input, err
	} else if ok {
		q := buildUniverseTradesQuery(input.Cutoff, minDay, maxDay)
		rows, err := conn.Query(ctx, q)
		if err != nil {
			return input, fmt.Errorf("%s: read regular trades: %w", bondResearchUniverseTable, err)
		}
		for rows.Next() {
			var board, sec string
			var day time.Time
			var count uint32
			var priceQty float64
			if err = rows.Scan(&board, &sec, &day, &count, &priceQty); err != nil {
				_ = rows.Close()
				return input, fmt.Errorf("%s: scan regular trades: %w", bondResearchUniverseTable, err)
			}
			if _, needed := daySet[board+"|"+dateOnly(day).Format(dateLayout)]; !needed {
				continue
			}
			d := getDay(board, sec, day)
			d.TradeCount = count
			d.PriceQtySum = priceQty
			if count > 0 {
				d.TapeCovered = true
			}
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			return input, fmt.Errorf("%s: regular trade rows: %w", bondResearchUniverseTable, err)
		}
		if err = rows.Close(); err != nil {
			return input, fmt.Errorf("%s: close regular trades: %w", bondResearchUniverseTable, err)
		}
	}
	if ok, err := transaqTableExists(ctx, conn, "transaq_orderbook_snapshots"); err != nil {
		return input, err
	} else if ok {
		q := buildUniverseSpreadsQuery(input.Cutoff, minDay, maxDay)
		rows, err := conn.Query(ctx, q)
		if err != nil {
			return input, fmt.Errorf("%s: read orderbook spreads: %w", bondResearchUniverseTable, err)
		}
		for rows.Next() {
			var board, sec string
			var day time.Time
			var snapshots uint32
			var spread *float64
			if err = rows.Scan(&board, &sec, &day, &snapshots, &spread); err != nil {
				_ = rows.Close()
				return input, fmt.Errorf("%s: scan orderbook spreads: %w", bondResearchUniverseTable, err)
			}
			if _, needed := daySet[board+"|"+dateOnly(day).Format(dateLayout)]; !needed {
				continue
			}
			d := getDay(board, sec, day)
			if snapshots > 0 {
				// L2/main snapshots prove only book-stream coverage; they are not
				// independent evidence of trade-tape coverage. A zero-trade day
				// without explicit TapeCovered stays missing, never 0.
				d.BookCovered = true
			}
			if spread != nil {
				d.SpreadsBP = append(d.SpreadsBP, *spread)
			}
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			return input, fmt.Errorf("%s: orderbook spread rows: %w", bondResearchUniverseTable, err)
		}
		if err = rows.Close(); err != nil {
			return input, fmt.Errorf("%s: close orderbook spreads: %w", bondResearchUniverseTable, err)
		}
	}
	for _, d := range dayData {
		input.Days = append(input.Days, *d)
	}
	return input, nil
}

func calendarMainCTE(cutoffLiteral string) string {
	cutoff := ""
	if cutoffLiteral != "" {
		cutoff = "\n      AND observed_at <= " + cutoffLiteral
	}
	return `calendar_versions AS (
    SELECT date, board, regime, start_at, end_at,
           dense_rank() OVER (PARTITION BY date, board ORDER BY effective_from DESC, observed_at DESC, source_hash DESC, source DESC) AS version_rank
    FROM bond_session_calendar FINAL
    WHERE effective_from <= date` + cutoff + `
),
calendar_main AS (
    SELECT date, board, start_at, end_at
    FROM calendar_versions
    WHERE version_rank = 1 AND regime = 'main'
)`
}

func buildUniverseTradesQuery(cutoff, from, to time.Time) string {
	cutoffLit := clickHouseDateTime64Literal(cutoff)
	return "WITH " + calendarMainCTE(cutoffLit) + `
SELECT t.board, t.sec_code,
       toDate(t.time, 'Europe/Moscow') AS day,
       toUInt32(count()) AS trade_count,
       toFloat64(sum(toFloat64(t.price) * toFloat64(t.quantity))) AS price_qty_sum
FROM transaq_trades AS t FINAL
INNER JOIN calendar_main AS c
   ON t.board = c.board
  AND toDate(t.time, 'Europe/Moscow') = c.date
  AND toDateTime64(t.time, 3, 'UTC') >= c.start_at
  AND toDateTime64(t.time, 3, 'UTC') < c.end_at
WHERE t.board IN ('TQCB', 'TQOB', 'TQOY')
  AND t.period = 'N'
  AND t.price > 0
  AND t.quantity > 0
  AND toDateTime64(t.time, 3, 'UTC') <= ` + cutoffLit + `
  AND toDate(t.time, 'Europe/Moscow') >= ` + clickHouseDateLiteral(from) + `
  AND toDate(t.time, 'Europe/Moscow') <= ` + clickHouseDateLiteral(to) + `
GROUP BY t.board, t.sec_code, day`
}

func buildUniverseSpreadsQuery(cutoff, from, to time.Time) string {
	cutoffLit := clickHouseDateTime64Literal(cutoff)
	return "WITH " + calendarMainCTE(cutoffLit) + `,
snaps AS (
    SELECT s.board, s.sec_code,
           toDate(toTimeZone(s.observed_at, 'Europe/Moscow')) AS day,
           if(length(s.bid_px) > 0 AND length(s.ask_px) > 0 AND s.bid_px[1] > 0 AND s.ask_px[1] > 0 AND s.bid_px[1] < s.ask_px[1],
              (s.ask_px[1] - s.bid_px[1]) / ((s.bid_px[1] + s.ask_px[1]) / 2) * 10000, NULL) AS spread_bp
    FROM transaq_orderbook_snapshots AS s FINAL
    INNER JOIN calendar_main AS c
       ON s.board = c.board
      AND toDate(toTimeZone(s.observed_at, 'Europe/Moscow')) = c.date
      AND s.observed_at >= c.start_at
      AND s.observed_at < c.end_at
    WHERE s.board IN ('TQCB', 'TQOB', 'TQOY')
      AND s.schema_version = 1
      AND s.quality = 'ok'
      AND s.observed_at <= ` + cutoffLit + `
      AND toDate(toTimeZone(s.observed_at, 'Europe/Moscow')) >= ` + clickHouseDateLiteral(from) + `
      AND toDate(toTimeZone(s.observed_at, 'Europe/Moscow')) <= ` + clickHouseDateLiteral(to) + `
)
SELECT board, sec_code, day, snapshot_count,
       if(length(spreads) = 0, NULL,
          if(length(spreads) % 2 = 1, spreads[(length(spreads) + 1) / 2],
             (spreads[length(spreads) / 2] + spreads[length(spreads) / 2 + 1]) / 2)) AS day_spread_bp
FROM (
    SELECT board, sec_code, day,
           toUInt32(count()) AS snapshot_count,
           arraySort(groupArrayIf(spread_bp, spread_bp IS NOT NULL)) AS spreads
    FROM snaps
    GROUP BY board, sec_code, day
)`
}

func clickHouseDateTime64Literal(t time.Time) string {
	return "toDateTime64('" + t.UTC().Format("2006-01-02 15:04:05.000") + "', 3, 'UTC')"
}

func clickHouseDateLiteral(t time.Time) string {
	return "toDate('" + dateOnly(t).Format(dateLayout) + "')"
}

func bondResearchSeriesMeta() []util.SeriesMeta {
	const universeOrigin = "bonds/research_universe.go bond_research_universe: bond-thin-v1 formation over PIT calendar/instruments/FX and main-session trades/snapshots"
	const minuteOrigin = "bonds/research_universe.go v_bond_orderbook_minute: transaq_orderbook_snapshots + transaq_orderbook_events + bond_session_calendar"
	const fxOrigin = "CBR XML_daily prospective snapshot (published_at = first observed_at)"
	return []util.SeriesMeta{
		{Source: bondResearchUniverseTable, Series: "turnover_rub", Title: "Медианный дневной оборот RUB", Unit: "руб.", Frequency: "M", Origin: universeOrigin,
			Description: "Медиана дневного оборота в RUB за formation window (20 основных полнолотовых дней) по унаследованной конвенции bonds/liquidity.go: quantity regular trades трактуется как лоты (price·quantity·facevalue/100·lotsize·FX), это не доказательство единиц L2; NULL — недостаточно валидных дней, missing FX/spread. Порог — p60 отдельно по доске."},
		{Source: bondResearchUniverseTable, Series: "trade_count", Title: "Медианное число регулярных сделок", Unit: "сделок", Frequency: "M", Origin: universeOrigin,
			Description: "Медиана дневного числа сделок основного режима; 0 с доказанным покрытием ленты входит как 0, молчащая лента без покрытия — missing."},
		{Source: bondResearchUniverseTable, Series: "spread_bp", Title: "Медианный спред облигации", Unit: "б.п.", Frequency: "M", Origin: universeOrigin,
			Description: "Медиана по дням дневной медианы (ask-bid)/mid*10000 по валидным двусторонним снимкам основного режима; NULL — не было снимков, не ноль."},
		{Source: "bond_orderbook_minute", Series: "last_valid_mid", Title: "Последний валидный mid минуты", Unit: "% номинала", Frequency: "minute", Origin: minuteOrigin,
			Description: "Mid последнего валидного основного полнолотового снимка минуты в исходных единицах цены; NULL — валидного снимка нет."},
		{Source: "bond_orderbook_minute", Series: "spread_bp", Title: "Спред лучшего снимка минуты", Unit: "б.п.", Frequency: "minute", Origin: minuteOrigin,
			Description: "(ask-bid)/mid*10000 последнего валидного снимка минуты; NULL — нет двусторонней котировки."},
		{Source: "bond_orderbook_minute", Series: "bid_depth_qty", Title: "Глубина bid минуты", Unit: "сырые единицы qty", Frequency: "minute", Origin: minuteOrigin,
			Description: "Сумма сырых bid_qty последнего валидного снимка без нормализации по лоту/номиналу; NULL — нет валидного снимка."},
		{Source: "bond_orderbook_minute", Series: "ask_depth_qty", Title: "Глубина ask минуты", Unit: "сырые единицы qty", Frequency: "minute", Origin: minuteOrigin,
			Description: "Сумма сырых ask_qty последнего валидного снимка без нормализации по лоту/номиналу; NULL — нет валидного снимка."},
		{Source: bondFXSnapshotTable, Series: "fx_rate", Title: "Курс CBR для PIT", Unit: "RUB за единицу валюты", Frequency: "D", Origin: fxOrigin,
			Description: "Курс из prospective CBR XML_daily: rate в RUB за единицу валюты, effective_from из ValCurs@Date; published_at = первое observed_at. Используется только при published_at <= начало торгового дня."},
	}
}

// --- views ---

var vTransaqOrderbookMain = util.View{
	Name:   "v_transaq_orderbook_main",
	Tables: []string{"transaq_orderbook_snapshots", bondSessionCalendarTable},
	Select: "WITH " + calendarMainCTE("") + `
SELECT s.observed_at, s.session_id, s.source_seq, s.board, s.sec_code, s.secid, s.source,
       if(length(s.bid_px) > 0, toNullable(s.bid_px[1]), CAST(NULL AS Nullable(Float64))) AS bid,
       if(length(s.ask_px) > 0, toNullable(s.ask_px[1]), CAST(NULL AS Nullable(Float64))) AS ask,
       if(length(s.bid_px) > 0 AND length(s.ask_px) > 0 AND s.bid_px[1] > 0 AND s.ask_px[1] > 0 AND s.bid_px[1] < s.ask_px[1],
          (s.bid_px[1] + s.ask_px[1]) / 2, CAST(NULL AS Nullable(Float64))) AS mid,
       if(length(s.bid_px) > 0 AND length(s.ask_px) > 0 AND s.bid_px[1] > 0 AND s.ask_px[1] > 0 AND s.bid_px[1] < s.ask_px[1],
          (s.ask_px[1] - s.bid_px[1]) / ((s.bid_px[1] + s.ask_px[1]) / 2) * 10000, CAST(NULL AS Nullable(Float64))) AS spread_bp,
       if(length(s.bid_qty) > 0, toNullable(arraySum(s.bid_qty)), CAST(NULL AS Nullable(Int64))) AS bid_depth_qty,
       if(length(s.ask_qty) > 0, toNullable(arraySum(s.ask_qty)), CAST(NULL AS Nullable(Int64))) AS ask_depth_qty,
       s.quality, s.reason
FROM transaq_orderbook_snapshots AS s FINAL
INNER JOIN calendar_main AS c
   ON s.board = c.board
  AND toDate(toTimeZone(s.observed_at, 'Europe/Moscow')) = c.date
  AND s.observed_at >= c.start_at
  AND s.observed_at < c.end_at
WHERE s.board IN ('TQCB', 'TQOB', 'TQOY')
  AND s.schema_version = 1
  AND s.quality = 'ok'
  AND length(s.bid_px) > 0 AND length(s.ask_px) > 0
  AND length(s.bid_px) = length(s.bid_qty) AND length(s.ask_px) = length(s.ask_qty)
  AND s.bid_px[1] > 0 AND s.ask_px[1] > 0 AND s.bid_px[1] < s.ask_px[1]`,
	Comment: "Валидные основные полнолотовые снимки стакана облигаций MOEX (TQCB/TQOB/TQOY) " +
		"из transaq_orderbook_snapshots: только regime='main' по PIT-календарю bond_session_calendar " +
		"в интервале start_at..end_at; аукционы O/C, вечерняя сессия, odd-lot и unknown исключены, " +
		"сокращённый день следует точным интервалам версии календаря. bid/ask/mid/spread_bp и " +
		"глубина — в сырых единицах снимка, без нормализации по лоту/номиналу и без пересчёта в RUB; " +
		"отсутствующие значения NULL, а не ноль. Пустой/односторонний/пересечённый стакан не " +
		"входит (quality='ok', ask>bid). Это аналитика, не рекомендация.",
	Columns: map[string]string{
		"observed_at":   "UTC-время первого наблюдения снимка экспортёром (DateTime64(3), не биржевое время)",
		"session_id":    "UUID подключения экспортёра (session_id)",
		"source_seq":    "seq последнего применённого события книги",
		"board":         "Режим торгов MOEX: TQCB, TQOB или TQOY (основные полнолотовые доски)",
		"sec_code":      "Код бумаги Transaq; identity инструмента — (board, sec_code)",
		"secid":         "Диагностический secid Transaq; не identity",
		"source":        "Источник котировки R_QUOTES",
		"bid":           "Лучший bid (bid_px[1]) в сырых единицах цены, % номинала; NULL — отсутствует",
		"ask":           "Лучший ask (ask_px[1]) в сырых единицах цены; NULL — отсутствует",
		"mid":           "(bid+ask)/2 в сырых единицах; NULL — нет двустороннего валидного снимка",
		"spread_bp":     "(ask−bid)/mid×10000, б.п.; NULL — нет двустороннего валидного снимка",
		"bid_depth_qty": "Сумма сырых bid_qty по уровням (Int64); без пересчёта в лоты/бумаги/RUB; NULL — нет уровней",
		"ask_depth_qty": "Сумма сырых ask_qty по уровням (Int64); без пересчёта в лоты/бумаги/RUB; NULL — нет уровней",
		"quality":       "Качество снимка экспортёра; в витрине только ok",
		"reason":        "Причина качества снимка экспортёра (для main обычно пустая)",
	},
}

func buildBondOrderbookMinuteSelect(cutoffLiteral string) string {
	snapCutoff := ""
	eventCutoff := ""
	if cutoffLiteral != "" {
		snapCutoff = "\n      AND s.observed_at <= " + cutoffLiteral
		eventCutoff = "\n      AND e.observed_at <= " + cutoffLiteral
	}
	return "WITH " + calendarMainCTE(cutoffLiteral) + `,
snaps AS (
    SELECT toStartOfMinute(s.observed_at) AS minute, s.board, s.sec_code,
           s.observed_at, s.source_seq,
           if(length(s.bid_px) > 0, toNullable(s.bid_px[1]), CAST(NULL AS Nullable(Float64))) AS bid,
           if(length(s.ask_px) > 0, toNullable(s.ask_px[1]), CAST(NULL AS Nullable(Float64))) AS ask,
           if(length(s.bid_px) > 0 AND length(s.ask_px) > 0 AND s.bid_px[1] > 0 AND s.ask_px[1] > 0 AND s.bid_px[1] < s.ask_px[1],
              (s.bid_px[1] + s.ask_px[1]) / 2, CAST(NULL AS Nullable(Float64))) AS mid,
           if(length(s.bid_px) > 0 AND length(s.ask_px) > 0 AND s.bid_px[1] > 0 AND s.ask_px[1] > 0 AND s.bid_px[1] < s.ask_px[1],
              (s.ask_px[1] - s.bid_px[1]) / ((s.bid_px[1] + s.ask_px[1]) / 2) * 10000, CAST(NULL AS Nullable(Float64))) AS spread_bp,
           if(length(s.bid_qty) > 0, toNullable(arraySum(s.bid_qty)), CAST(NULL AS Nullable(Int64))) AS bid_depth_qty,
           if(length(s.ask_qty) > 0, toNullable(arraySum(s.ask_qty)), CAST(NULL AS Nullable(Int64))) AS ask_depth_qty,
           (s.quality = 'ok' AND length(s.bid_px) > 0 AND length(s.ask_px) > 0 AND s.bid_px[1] > 0 AND s.ask_px[1] > 0 AND s.bid_px[1] < s.ask_px[1]) AS is_valid
    FROM transaq_orderbook_snapshots AS s FINAL
    INNER JOIN calendar_main AS c
       ON s.board = c.board
      AND toDate(toTimeZone(s.observed_at, 'Europe/Moscow')) = c.date
      AND s.observed_at >= c.start_at
      AND s.observed_at < c.end_at
    WHERE s.board IN ('TQCB', 'TQOB', 'TQOY')
      AND s.schema_version = 1` + snapCutoff + `
),
snap_minutes AS (
    SELECT minute, board, sec_code,
           toUInt32(count()) AS snapshot_count,
           argMaxIf(mid, tuple(observed_at, source_seq), mid IS NOT NULL) AS last_mid,
           argMaxIf(mid, tuple(observed_at, source_seq), is_valid) AS last_valid_mid,
           maxIf(observed_at, is_valid) AS last_valid_at,
           argMaxIf(bid, tuple(observed_at, source_seq), is_valid) AS bid,
           argMaxIf(ask, tuple(observed_at, source_seq), is_valid) AS ask,
           argMaxIf(spread_bp, tuple(observed_at, source_seq), is_valid) AS spread_bp,
           argMaxIf(bid_depth_qty, tuple(observed_at, source_seq), is_valid) AS bid_depth_qty,
           argMaxIf(ask_depth_qty, tuple(observed_at, source_seq), is_valid) AS ask_depth_qty,
           toUInt32(countIf(is_valid)) AS valid_snapshot_count
    FROM snaps
    GROUP BY minute, board, sec_code
),
gaps AS (
    SELECT toStartOfMinute(e.observed_at) AS minute, e.board, e.sec_code,
           toUInt32(count()) AS gap_count
    FROM transaq_orderbook_events AS e FINAL
    INNER JOIN calendar_main AS c
       ON e.board = c.board
      AND toDate(toTimeZone(e.observed_at, 'Europe/Moscow')) = c.date
      AND e.observed_at >= c.start_at
      AND e.observed_at < c.end_at
    WHERE e.board IN ('TQCB', 'TQOB', 'TQOY')
      AND e.schema_version = 1
      AND e.kind = 'gap'` + eventCutoff + `
    GROUP BY minute, board, sec_code
),
keys AS (
    SELECT minute, board, sec_code FROM snap_minutes
    UNION DISTINCT
    SELECT minute, board, sec_code FROM gaps
)
SELECT k.minute, k.board, k.sec_code,
       if(ifNull(sm.snapshot_count, 0) > 0, sm.last_mid, CAST(NULL AS Nullable(Float64))) AS last_mid,
       if(ifNull(sm.valid_snapshot_count, 0) > 0, sm.last_valid_mid, CAST(NULL AS Nullable(Float64))) AS last_valid_mid,
       if(ifNull(sm.valid_snapshot_count, 0) > 0, sm.last_valid_at, CAST(NULL AS Nullable(DateTime64(3, 'UTC')))) AS last_valid_at,
       if(ifNull(sm.valid_snapshot_count, 0) > 0, sm.bid, CAST(NULL AS Nullable(Float64))) AS bid,
       if(ifNull(sm.valid_snapshot_count, 0) > 0, sm.ask, CAST(NULL AS Nullable(Float64))) AS ask,
       if(ifNull(sm.valid_snapshot_count, 0) > 0, sm.spread_bp, CAST(NULL AS Nullable(Float64))) AS spread_bp,
       if(ifNull(sm.valid_snapshot_count, 0) > 0, sm.bid_depth_qty, CAST(NULL AS Nullable(Int64))) AS bid_depth_qty,
       if(ifNull(sm.valid_snapshot_count, 0) > 0, sm.ask_depth_qty, CAST(NULL AS Nullable(Int64))) AS ask_depth_qty,
       ifNull(sm.valid_snapshot_count, 0) AS valid_snapshot_count,
       ifNull(g.gap_count, 0) AS gap_count,
       multiIf(ifNull(g.gap_count, 0) > 0, 'gap', ifNull(sm.valid_snapshot_count, 0) > 0, 'ok', 'invalid') AS quality
FROM keys AS k
LEFT JOIN snap_minutes AS sm ON k.minute = sm.minute AND k.board = sm.board AND k.sec_code = sm.sec_code
LEFT JOIN gaps AS g ON k.minute = g.minute AND k.board = g.board AND k.sec_code = g.sec_code
ORDER BY k.minute, k.board, k.sec_code`
}

var vBondOrderbookMinute = util.View{
	Name:   "v_bond_orderbook_minute",
	Tables: []string{"transaq_orderbook_snapshots", "transaq_orderbook_events", bondSessionCalendarTable},
	Select: buildBondOrderbookMinuteSelect(""),
	Comment: "Компактный минутный ряд стакана облигаций MOEX: одна строка на (minute, board, sec_code) " +
		"только по основному режиму (regime='main' по PIT-календарю; O/C, вечерняя сессия, odd-lot и unknown " +
		"исключены). last_mid/last_valid_mid/bid/ask/spread_bp и глубина — из снимков в сырых единицах " +
		"без нормализации по лоту/номиналу/RUB; last_valid_at — UTC-время последнего валидного снимка минуты " +
		"(DateTime64(3,'UTC')); отсутствующие значения NULL. valid_snapshot_count — число валидных снимков, " +
		"gap_count — число gap-событий основного режима в минуте (по transaq_orderbook_events). quality: " +
		"gap — есть gap; ok — есть валидные снимки без gap; invalid — только невалидные снимки. " +
		"Это аналитика, не рекомендация.",
	Columns: map[string]string{
		"minute":               "Минута UTC (toStartOfMinute observed_at)",
		"board":                "Режим торгов MOEX: TQCB, TQOB или TQOY",
		"sec_code":             "Код бумаги Transaq; ключ (board, sec_code)",
		"last_mid":             "Mid последнего снимка минуты с двусторонней котировкой (последний доступный mid); NULL — нет",
		"last_valid_mid":       "Mid последнего валидного (quality='ok', ask>bid) основного снимка минуты; NULL — нет валидного",
		"last_valid_at":        "UTC-время последнего валидного снимка минуты (DateTime64(3,'UTC')); NULL — валидных снимков нет",
		"bid":                  "Лучший bid последнего валидного снимка минуты в сырых единицах; NULL — нет",
		"ask":                  "Лучший ask последнего валидного снимка минуты в сырых единицах; NULL — нет",
		"spread_bp":            "Спред последнего валидного снимка минуты, б.п.; NULL — нет валидного",
		"bid_depth_qty":        "Сумма сырых bid_qty последнего валидного снимка (Int64), без нормализации; NULL — нет",
		"ask_depth_qty":        "Сумма сырых ask_qty последнего валидного снимка (Int64), без нормализации; NULL — нет",
		"valid_snapshot_count": "Число валидных основных снимков минуты",
		"gap_count":            "Число gap-событий основного режима минуты (transaq_orderbook_events kind='gap')",
		"quality":              "gap — есть gap в минуте; ok — есть валидные снимки без gap; invalid — только невалидные снимки",
	},
}

var vBondResearchUniverse = util.View{
	Name:   "v_bond_research_universe",
	Tables: []string{bondResearchUniverseTable},
	Select: `SELECT ruleset_version, universe_month, board, sec_code, universe_status, selected, exclusion_reason,
       formation_start_date, formation_end_date, required_formation_days, valid_days,
       instrument_status, currency, turnover_rub, trade_count, spread_bp,
       turnover_rub_p60, spread_bp_p60, trade_count_p50, min_liquidity_trade_count, threshold_population,
       fx_rate, fx_published_at, fx_source, cutoff, first_evaluation_ts, input_hash, created_at, updated_at
FROM bond_research_universe FINAL
WHERE board IN ('TQCB', 'TQOB', 'TQOY')`,
	Comment: "Месячный ex-ante-юниверс bond-thin-v1: все кандидаты TQCB/TQOB/TQOY с метриками " +
		"formation window, порогами (nearest-rank p60/p50 отдельно по доске), selected и причиной " +
		"исключения. Состав фиксируется один раз до первого дня месяца (created_at < first_evaluation_ts) " +
		"и не заменяется при делистинге; при <10 полных кандидатах или <20 основных днях — " +
		"insufficient_candidates/warmup без fallback и synthetic backfill. turnover_rub — в рублях " +
		"с PIT FX published_at<=начало дня; quantity regular trades трактуется как лоты по унаследованной " +
		"конвенции bonds/liquidity.go (price·quantity·facevalue/100·lotsize·FX) — это не доказательство " +
		"единиц L2; NULL не равен нулю. Трактовка per-day absence: отдельной записи (день, член когорты, " +
		"причина) нет — статус бумаги хранится в PIT bond_instrument_daily.status, а отсутствие валидных " +
		"наблюдений выводится из покрытия v_bond_orderbook_minute/transaq_trades_regular и exclusion_reason " +
		"отчёта. Это аудит отбора, не рекомендация.",
	Columns: map[string]string{
		"ruleset_version":           "Версия правила отбора; bond-thin-v1",
		"universe_month":            "Месяц когорты (первый день месяца, дата без времени)",
		"board":                     "Режим торгов MOEX: TQCB, TQOB или TQOY (распределения и пороги раздельны)",
		"sec_code":                  "Код бумаги Transaq",
		"universe_status":           "formed — пороги применены; insufficient_candidates — <10 полных кандидатов; warmup — <20 подтверждённых основных дней",
		"selected":                  "1 — прошёл liquidity и thin-book gates; 0 — нет",
		"exclusion_reason":          "Причина исключения: excluded_missing_fx, excluded_missing_spread, excluded_instrument_scale, excluded_insufficient_days, excluded_liquidity_gate, excluded_thin_book_gate, insufficient_candidates, warmup; пусто у выбранного",
		"formation_start_date":      "Первый день formation window (последние 20 основных дней до месяца); NULL — дней нет",
		"formation_end_date":        "Последний день formation window; NULL — дней нет",
		"required_formation_days":   "Требуемое число подтверждённых основных дней (20)",
		"valid_days":                "Число валидных дней кандидата (календарь main, PIT инструмент, покрытие потоков)",
		"instrument_status":         "PIT-статус инструмента на cutoff (active/matured/unknown)",
		"currency":                  "Валюта номинала из PIT-справочника (RUB или иностранная)",
		"turnover_rub":              "Медиана дневного оборота в RUB за formation window по унаследованной конвенции bonds/liquidity.go (quantity=лоты: price·quantity·facevalue/100·lotsize·FX; не доказательство единиц L2); NULL — нет допустимого FX/дней, не ноль",
		"trade_count":               "Медиана дневного числа регулярных сделок; 0 с доказанным покрытием входит как 0",
		"spread_bp":                 "Медиана дневных медиан спреда (б.п.) по валидным двусторонним снимкам; NULL — снимков не было",
		"turnover_rub_p60":          "Порог turnover_rub: nearest-rank p60 по полным кандидатам доски (ceil(0.6*N)); NULL — insufficient_candidates/warmup",
		"spread_bp_p60":             "Порог spread_bp: nearest-rank p60 по полным кандидатам доски; NULL — insufficient_candidates/warmup",
		"trade_count_p50":           "Порог trade_count: nearest-rank p50 (медиана); thin-book требует trade_count <= порога",
		"min_liquidity_trade_count": "Минимальная медиана trade_count для liquidity gate (5)",
		"threshold_population":      "Число полных кандидатов доски, по которым считались квантили",
		"fx_rate":                   "PIT FX-курс RUB за единицу валюты для последнего использованного дня; NULL для RUB/missing FX",
		"fx_published_at":           "published_at (первое observed_at) использованной FX-версии; NULL — RUB/missing FX",
		"fx_source":                 "URL источника FX (CBR XML_daily) или пусто для RUB/missing FX",
		"cutoff":                    "Явный PIT cutoff формирования (UTC); версии справочников с observed_at/published_at > cutoff не читаются",
		"first_evaluation_ts":       "Начало первого календарного дня месяца (00:00 МСК); created_at обязан быть раньше",
		"input_hash":                "Детерминированный хеш versioned входа (ruleset, month, cutoff, PIT-справочники и formation-дни)",
		"created_at":                "Фактическое UTC-время первого формирования; не переписывается повтором",
		"updated_at":                "Версия ReplacingMergeTree; равна created_at при первом формировании и не меняется на no-op",
	},
}

// --- deterministic offline research export ---

type bondOrderbookMinuteExportRow struct {
	Minute             time.Time
	Board              string
	SecCode            string
	LastMid            *float64
	LastValidMid       *float64
	LastValidAt        *time.Time
	Bid                *float64
	Ask                *float64
	SpreadBP           *float64
	BidDepthQty        *int64
	AskDepthQty        *int64
	ValidSnapshotCount uint32
	GapCount           uint32
	Quality            string
}

type bondRegularTradeExportRow struct {
	Time     time.Time
	SecCode  string
	Board    string
	TradeNo  int64
	Price    float64
	Quantity int64
	BuySell  string
	Period   string
}

type ResearchExportData struct {
	Cutoff           time.Time
	RulesetVersion   string
	OrderbookMinutes []bondOrderbookMinuteExportRow
	RegularTrades    []bondRegularTradeExportRow
	Universe         []bondResearchUniverseRow
	SessionCalendar  []sessionCalendarRow
	InstrumentDaily  []bondInstrumentDailyRow
	FXSnapshots      []bondFXSnapshotRow
}

type ResearchExportManifestFile struct {
	Name   string `json:"name"`
	Rows   int64  `json:"rows"`
	SHA256 string `json:"sha256"`
}

type ResearchExportManifest struct {
	SchemaVersion  int                          `json:"schema_version"`
	ExportVersion  string                       `json:"export_version"`
	RulesetVersion string                       `json:"ruleset_version"`
	SQLVersion     string                       `json:"sql_version"`
	Cutoff         string                       `json:"cutoff"`
	Files          []ResearchExportManifestFile `json:"files"`
}

type researchExportQuery struct {
	Name string
	SQL  string
}

func researchExportQueries(cutoff time.Time, rulesetVersion string) []researchExportQuery {
	cutoffLit := clickHouseDateTime64Literal(cutoff)
	if strings.TrimSpace(rulesetVersion) == "" {
		rulesetVersion = rulesetBondThinV1
	}
	rulesetLit := strings.ReplaceAll(rulesetVersion, "'", "''")
	trades := "WITH " + calendarMainCTE(cutoffLit) + `
SELECT toDateTime64(t.time, 3, 'UTC') AS time, t.sec_code, t.board,
       toInt64(t.trade_no) AS trade_no, toFloat64(t.price) AS price,
       toInt64(t.quantity) AS quantity, toString(t.buy_sell) AS buy_sell, toString(t.period) AS period
FROM transaq_trades AS t FINAL
INNER JOIN calendar_main AS c
   ON t.board = c.board
  AND toDate(t.time, 'Europe/Moscow') = c.date
  AND toDateTime64(t.time, 3, 'UTC') >= c.start_at
  AND toDateTime64(t.time, 3, 'UTC') < c.end_at
WHERE t.board IN ('TQCB', 'TQOB', 'TQOY')
  AND t.period = 'N'
  AND t.price > 0
  AND t.quantity > 0
  AND toDateTime64(t.time, 3, 'UTC') <= ` + cutoffLit + `
ORDER BY t.board, t.sec_code, time, trade_no, buy_sell`
	universe := `SELECT ruleset_version, universe_month, board, sec_code, universe_status, selected, exclusion_reason,
       formation_start_date, formation_end_date, required_formation_days, valid_days,
       instrument_status, currency, turnover_rub, trade_count, spread_bp,
       turnover_rub_p60, spread_bp_p60, trade_count_p50, min_liquidity_trade_count, threshold_population,
       fx_rate, fx_published_at, fx_source, cutoff, first_evaluation_ts, input_hash, created_at, updated_at
FROM bond_research_universe FINAL
WHERE ruleset_version = '` + rulesetLit + `'
  AND created_at <= ` + cutoffLit + `
  AND cutoff <= ` + cutoffLit + `
ORDER BY ruleset_version, universe_month, board, sec_code`
	calendar := `SELECT date, board, regime, start_at, end_at, observed_at, effective_from, source, source_hash
FROM bond_session_calendar FINAL
WHERE observed_at <= ` + cutoffLit + `
ORDER BY date, board, regime, effective_from, source_hash, observed_at`
	instruments := `SELECT date, board, sec_code, lotsize, facevalue, currency, minstep, decimals, status, source, source_hash, observed_at
FROM bond_instrument_daily FINAL
WHERE observed_at <= ` + cutoffLit + `
ORDER BY date, board, sec_code, observed_at, source_hash`
	fx := `SELECT currency, nominal, rate, effective_from, observed_at, published_at, source, source_hash
FROM bond_fx_snapshot FINAL
WHERE published_at <= ` + cutoffLit + ` AND observed_at <= ` + cutoffLit + `
ORDER BY currency, effective_from, published_at, observed_at, source_hash`
	return []researchExportQuery{
		{Name: "bond_orderbook_minute", SQL: buildBondOrderbookMinuteSelect(cutoffLit)},
		{Name: "transaq_trades_regular", SQL: trades},
		{Name: "bond_research_universe", SQL: universe},
		{Name: "bond_session_calendar", SQL: calendar},
		{Name: "bond_instrument_daily", SQL: instruments},
		{Name: "bond_fx_snapshot", SQL: fx},
	}
}

func WriteResearchExport(dir string, data ResearchExportData) (ResearchExportManifest, error) {
	if data.Cutoff.IsZero() {
		return ResearchExportManifest{}, errors.New("research export: explicit cutoff is required (volatile now() is forbidden)")
	}
	ruleset := strings.TrimSpace(data.RulesetVersion)
	if ruleset == "" {
		ruleset = rulesetBondThinV1
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return ResearchExportManifest{}, fmt.Errorf("research export: mkdir %s: %w", dir, err)
	}
	type exportFile struct {
		name string
		rows [][]string
		cols []string
	}
	files := make([]exportFile, 0, 6)

	minutes := append([]bondOrderbookMinuteExportRow(nil), data.OrderbookMinutes...)
	sort.Slice(minutes, func(i, j int) bool {
		a, b := minutes[i], minutes[j]
		if !a.Minute.Equal(b.Minute) {
			return a.Minute.Before(b.Minute)
		}
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		return a.SecCode < b.SecCode
	})
	minuteRows := make([][]string, 0, len(minutes))
	for _, r := range minutes {
		minuteRows = append(minuteRows, []string{
			formatTimestampUTC(r.Minute), r.Board, r.SecCode,
			formatFloatPtr(r.LastMid), formatFloatPtr(r.LastValidMid), formatTimePtr(r.LastValidAt),
			formatFloatPtr(r.Bid), formatFloatPtr(r.Ask), formatFloatPtr(r.SpreadBP),
			formatInt64Ptr(r.BidDepthQty), formatInt64Ptr(r.AskDepthQty),
			strconv.FormatUint(uint64(r.ValidSnapshotCount), 10),
			strconv.FormatUint(uint64(r.GapCount), 10), r.Quality,
		})
	}
	files = append(files, exportFile{
		name: "bond_orderbook_minute.csv",
		cols: []string{"minute", "board", "sec_code", "last_mid", "last_valid_mid", "last_valid_at", "bid", "ask", "spread_bp", "bid_depth_qty", "ask_depth_qty", "valid_snapshot_count", "gap_count", "quality"},
		rows: minuteRows,
	})

	trades := append([]bondRegularTradeExportRow(nil), data.RegularTrades...)
	sort.Slice(trades, func(i, j int) bool {
		a, b := trades[i], trades[j]
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		if a.SecCode != b.SecCode {
			return a.SecCode < b.SecCode
		}
		if !a.Time.Equal(b.Time) {
			return a.Time.Before(b.Time)
		}
		if a.TradeNo != b.TradeNo {
			return a.TradeNo < b.TradeNo
		}
		return a.BuySell < b.BuySell
	})
	tradeRows := make([][]string, 0, len(trades))
	for _, r := range trades {
		tradeRows = append(tradeRows, []string{
			formatTimestampUTC(r.Time), r.SecCode, r.Board, strconv.FormatInt(r.TradeNo, 10),
			formatFloat(r.Price), strconv.FormatInt(r.Quantity, 10), r.BuySell, r.Period,
		})
	}
	files = append(files, exportFile{
		name: "transaq_trades_regular.csv",
		cols: []string{"time", "sec_code", "board", "trade_no", "price", "quantity", "buy_sell", "period"},
		rows: tradeRows,
	})

	universe := append([]bondResearchUniverseRow(nil), data.Universe...)
	sort.Slice(universe, func(i, j int) bool {
		a, b := universe[i], universe[j]
		if a.RulesetVersion != b.RulesetVersion {
			return a.RulesetVersion < b.RulesetVersion
		}
		if !a.UniverseMonth.Equal(b.UniverseMonth) {
			return a.UniverseMonth.Before(b.UniverseMonth)
		}
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		return a.SecCode < b.SecCode
	})
	universeRows := make([][]string, 0, len(universe))
	for _, r := range universe {
		universeRows = append(universeRows, []string{
			r.RulesetVersion, formatDate(r.UniverseMonth), r.Board, r.SecCode, r.UniverseStatus,
			formatBool01(r.Selected), r.ExclusionReason,
			formatOptionalDate(r.FormationStartDate), formatOptionalDate(r.FormationEndDate),
			strconv.FormatUint(uint64(r.RequiredFormationDays), 10), strconv.FormatUint(uint64(r.ValidDays), 10),
			r.InstrumentStatus, r.Currency,
			formatFloatPtr(r.TurnoverRub), formatFloatPtr(r.TradeCount), formatFloatPtr(r.SpreadBP),
			formatFloatPtr(r.TurnoverRubP60), formatFloatPtr(r.SpreadBPP60), formatFloatPtr(r.TradeCountP50),
			strconv.FormatUint(uint64(r.MinLiquidityTradeCount), 10), strconv.FormatUint(uint64(r.ThresholdPopulation), 10),
			formatFloatPtr(r.FXRate), formatTimePtr(r.FXPublishedAt), r.FXSource,
			formatTimestampUTC(r.Cutoff), formatTimestampUTC(r.FirstEvaluationTS), r.InputHash,
			formatTimestampUTC(r.CreatedAt), formatTimestampUTC(r.UpdatedAt),
		})
	}
	files = append(files, exportFile{
		name: "bond_research_universe.csv",
		cols: []string{"ruleset_version", "universe_month", "board", "sec_code", "universe_status", "selected", "exclusion_reason",
			"formation_start_date", "formation_end_date", "required_formation_days", "valid_days", "instrument_status", "currency",
			"turnover_rub", "trade_count", "spread_bp", "turnover_rub_p60", "spread_bp_p60", "trade_count_p50",
			"min_liquidity_trade_count", "threshold_population", "fx_rate", "fx_published_at", "fx_source",
			"cutoff", "first_evaluation_ts", "input_hash", "created_at", "updated_at"},
		rows: universeRows,
	})

	calendar := append([]sessionCalendarRow(nil), data.SessionCalendar...)
	sort.Slice(calendar, func(i, j int) bool {
		a, b := calendar[i], calendar[j]
		if !a.Date.Equal(b.Date) {
			return a.Date.Before(b.Date)
		}
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		if a.Regime != b.Regime {
			return a.Regime < b.Regime
		}
		if !a.EffectiveFrom.Equal(b.EffectiveFrom) {
			return a.EffectiveFrom.Before(b.EffectiveFrom)
		}
		if a.SourceHash != b.SourceHash {
			return a.SourceHash < b.SourceHash
		}
		return a.ObservedAt.Before(b.ObservedAt)
	})
	calendarRows := make([][]string, 0, len(calendar))
	for _, r := range calendar {
		calendarRows = append(calendarRows, []string{
			formatDate(r.Date), r.Board, r.Regime, formatTimestampUTC(r.StartAt), formatTimestampUTC(r.EndAt),
			formatTimestampUTC(r.ObservedAt), formatDate(r.EffectiveFrom), r.Source, r.SourceHash,
		})
	}
	files = append(files, exportFile{
		name: "bond_session_calendar.csv",
		cols: []string{"date", "board", "regime", "start_at", "end_at", "observed_at", "effective_from", "source", "source_hash"},
		rows: calendarRows,
	})

	instruments := append([]bondInstrumentDailyRow(nil), data.InstrumentDaily...)
	sort.Slice(instruments, func(i, j int) bool {
		a, b := instruments[i], instruments[j]
		if !a.Date.Equal(b.Date) {
			return a.Date.Before(b.Date)
		}
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		if a.SecCode != b.SecCode {
			return a.SecCode < b.SecCode
		}
		if !a.ObservedAt.Equal(b.ObservedAt) {
			return a.ObservedAt.Before(b.ObservedAt)
		}
		return a.SourceHash < b.SourceHash
	})
	instrumentRows := make([][]string, 0, len(instruments))
	for _, r := range instruments {
		instrumentRows = append(instrumentRows, []string{
			formatDate(r.Date), r.Board, r.SecCode, formatUint32Ptr(r.Lotsize), formatFloatPtr(r.Facevalue),
			r.Currency, formatFloatPtr(r.Minstep), formatUint8Ptr(r.Decimals), r.Status, r.Source,
			r.SourceHash, formatTimestampUTC(r.ObservedAt),
		})
	}
	files = append(files, exportFile{
		name: "bond_instrument_daily.csv",
		cols: []string{"date", "board", "sec_code", "lotsize", "facevalue", "currency", "minstep", "decimals", "status", "source", "source_hash", "observed_at"},
		rows: instrumentRows,
	})

	fxRows := append([]bondFXSnapshotRow(nil), data.FXSnapshots...)
	sort.Slice(fxRows, func(i, j int) bool {
		a, b := fxRows[i], fxRows[j]
		if a.Currency != b.Currency {
			return a.Currency < b.Currency
		}
		if !a.EffectiveFrom.Equal(b.EffectiveFrom) {
			return a.EffectiveFrom.Before(b.EffectiveFrom)
		}
		if !a.PublishedAt.Equal(b.PublishedAt) {
			return a.PublishedAt.Before(b.PublishedAt)
		}
		if !a.ObservedAt.Equal(b.ObservedAt) {
			return a.ObservedAt.Before(b.ObservedAt)
		}
		return a.SourceHash < b.SourceHash
	})
	fxCSV := make([][]string, 0, len(fxRows))
	for _, r := range fxRows {
		fxCSV = append(fxCSV, []string{
			r.Currency, strconv.FormatUint(uint64(r.Nominal), 10), formatFloat(r.Rate),
			formatDate(r.EffectiveFrom), formatTimestampUTC(r.ObservedAt), formatTimestampUTC(r.PublishedAt),
			r.Source, r.SourceHash,
		})
	}
	files = append(files, exportFile{
		name: "bond_fx_snapshot.csv",
		cols: []string{"currency", "nominal", "rate", "effective_from", "observed_at", "published_at", "source", "source_hash"},
		rows: fxCSV,
	})

	manifest := ResearchExportManifest{
		SchemaVersion:  researchExportSchemaVersion,
		ExportVersion:  researchExportVersion,
		RulesetVersion: ruleset,
		SQLVersion:     researchSQLVersion,
		Cutoff:         formatTimestampUTC(data.Cutoff),
		Files:          make([]ResearchExportManifestFile, 0, len(files)),
	}
	for _, file := range files {
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		if err := w.Write(file.cols); err != nil {
			return ResearchExportManifest{}, fmt.Errorf("research export: %s header: %w", file.name, err)
		}
		for _, row := range file.rows {
			if err := w.Write(row); err != nil {
				return ResearchExportManifest{}, fmt.Errorf("research export: %s row: %w", file.name, err)
			}
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return ResearchExportManifest{}, fmt.Errorf("research export: %s: %w", file.name, err)
		}
		body := buf.Bytes()
		sum := sha256.Sum256(body)
		if err := os.WriteFile(filepath.Join(dir, file.name), body, 0o644); err != nil {
			return ResearchExportManifest{}, fmt.Errorf("research export: write %s: %w", file.name, err)
		}
		manifest.Files = append(manifest.Files, ResearchExportManifestFile{
			Name: file.name, Rows: int64(len(file.rows)), SHA256: hex.EncodeToString(sum[:]),
		})
	}
	manifestBody, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return ResearchExportManifest{}, fmt.Errorf("research export: manifest: %w", err)
	}
	manifestBody = append(manifestBody, '\n')
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), manifestBody, 0o644); err != nil {
		return ResearchExportManifest{}, fmt.Errorf("research export: write manifest.json: %w", err)
	}
	return manifest, nil
}

func formatTimestampUTC(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

func formatDate(t time.Time) string {
	return dateOnly(t).Format(dateLayout)
}

func formatOptionalDate(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return formatDate(t)
}

func formatFloatPtr(v *float64) string {
	if v == nil {
		return ""
	}
	return formatFloat(*v)
}

func formatTimePtr(v *time.Time) string {
	if v == nil {
		return ""
	}
	return formatTimestampUTC(*v)
}

func formatInt64Ptr(v *int64) string {
	if v == nil {
		return ""
	}
	return strconv.FormatInt(*v, 10)
}

func formatUint32Ptr(v *uint32) string {
	if v == nil {
		return ""
	}
	return strconv.FormatUint(uint64(*v), 10)
}

func formatUint8Ptr(v *uint8) string {
	if v == nil {
		return ""
	}
	return strconv.FormatUint(uint64(*v), 10)
}

func formatBool01(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

func ExportResearchSnapshot(ctx context.Context, conn driver.Conn, dir string, cutoff time.Time, rulesetVersion string) (ResearchExportManifest, error) {
	if cutoff.IsZero() {
		return ResearchExportManifest{}, errors.New("research export: explicit cutoff is required")
	}
	queries := researchExportQueries(cutoff, rulesetVersion)
	data := ResearchExportData{Cutoff: cutoff.UTC(), RulesetVersion: rulesetVersion}
	for _, q := range queries {
		rows, err := conn.Query(ctx, q.SQL)
		if err != nil {
			return ResearchExportManifest{}, fmt.Errorf("research export: query %s: %w", q.Name, err)
		}
		switch q.Name {
		case "bond_orderbook_minute":
			for rows.Next() {
				var r bondOrderbookMinuteExportRow
				if err = rows.Scan(&r.Minute, &r.Board, &r.SecCode, &r.LastMid, &r.LastValidMid, &r.LastValidAt,
					&r.Bid, &r.Ask, &r.SpreadBP, &r.BidDepthQty, &r.AskDepthQty,
					&r.ValidSnapshotCount, &r.GapCount, &r.Quality); err != nil {
					_ = rows.Close()
					return ResearchExportManifest{}, fmt.Errorf("research export: scan %s: %w", q.Name, err)
				}
				data.OrderbookMinutes = append(data.OrderbookMinutes, r)
			}
		case "transaq_trades_regular":
			for rows.Next() {
				var r bondRegularTradeExportRow
				if err = rows.Scan(&r.Time, &r.SecCode, &r.Board, &r.TradeNo, &r.Price, &r.Quantity, &r.BuySell, &r.Period); err != nil {
					_ = rows.Close()
					return ResearchExportManifest{}, fmt.Errorf("research export: scan %s: %w", q.Name, err)
				}
				data.RegularTrades = append(data.RegularTrades, r)
			}
		case "bond_research_universe":
			for rows.Next() {
				var r bondResearchUniverseRow
				var selected uint8
				var start, end *time.Time
				if err = rows.Scan(&r.RulesetVersion, &r.UniverseMonth, &r.Board, &r.SecCode, &r.UniverseStatus,
					&selected, &r.ExclusionReason, &start, &end, &r.RequiredFormationDays, &r.ValidDays,
					&r.InstrumentStatus, &r.Currency, &r.TurnoverRub, &r.TradeCount, &r.SpreadBP,
					&r.TurnoverRubP60, &r.SpreadBPP60, &r.TradeCountP50, &r.MinLiquidityTradeCount, &r.ThresholdPopulation,
					&r.FXRate, &r.FXPublishedAt, &r.FXSource, &r.Cutoff, &r.FirstEvaluationTS, &r.InputHash,
					&r.CreatedAt, &r.UpdatedAt); err != nil {
					_ = rows.Close()
					return ResearchExportManifest{}, fmt.Errorf("research export: scan %s: %w", q.Name, err)
				}
				r.Selected = selected != 0
				if start != nil {
					r.FormationStartDate = dateOnly(*start)
				}
				if end != nil {
					r.FormationEndDate = dateOnly(*end)
				}
				data.Universe = append(data.Universe, r)
			}
		case "bond_session_calendar":
			for rows.Next() {
				var r sessionCalendarRow
				if err = rows.Scan(&r.Date, &r.Board, &r.Regime, &r.StartAt, &r.EndAt, &r.ObservedAt, &r.EffectiveFrom, &r.Source, &r.SourceHash); err != nil {
					_ = rows.Close()
					return ResearchExportManifest{}, fmt.Errorf("research export: scan %s: %w", q.Name, err)
				}
				data.SessionCalendar = append(data.SessionCalendar, r)
			}
		case "bond_instrument_daily":
			for rows.Next() {
				var r bondInstrumentDailyRow
				if err = rows.Scan(&r.Date, &r.Board, &r.SecCode, &r.Lotsize, &r.Facevalue, &r.Currency, &r.Minstep, &r.Decimals, &r.Status, &r.Source, &r.SourceHash, &r.ObservedAt); err != nil {
					_ = rows.Close()
					return ResearchExportManifest{}, fmt.Errorf("research export: scan %s: %w", q.Name, err)
				}
				data.InstrumentDaily = append(data.InstrumentDaily, r)
			}
		case "bond_fx_snapshot":
			for rows.Next() {
				var r bondFXSnapshotRow
				if err = rows.Scan(&r.Currency, &r.Nominal, &r.Rate, &r.EffectiveFrom, &r.ObservedAt, &r.PublishedAt, &r.Source, &r.SourceHash); err != nil {
					_ = rows.Close()
					return ResearchExportManifest{}, fmt.Errorf("research export: scan %s: %w", q.Name, err)
				}
				data.FXSnapshots = append(data.FXSnapshots, r)
			}
		}
		if err = rows.Err(); err != nil {
			_ = rows.Close()
			return ResearchExportManifest{}, fmt.Errorf("research export: rows %s: %w", q.Name, err)
		}
		if err = rows.Close(); err != nil {
			return ResearchExportManifest{}, fmt.Errorf("research export: close %s: %w", q.Name, err)
		}
	}
	return WriteResearchExport(dir, data)
}
