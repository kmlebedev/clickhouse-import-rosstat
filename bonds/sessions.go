package bonds

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	log "github.com/sirupsen/logrus"
)

const (
	bondSessionCalendarImporter = "bond_session_calendar"
	bondSessionCalendarTable    = "bond_session_calendar"
	bondSessionCalendarInsert   = "INSERT INTO " + bondSessionCalendarTable
	bondSessionCalendarFileEnv  = "BOND_SESSION_CALENDAR_FILE"

	sessionManifestSchemaVersion = 1

	sessionRegimeMain           = "main"
	sessionRegimeOpeningAuction = "opening_auction"
	sessionRegimeClosingAuction = "closing_auction"
	sessionRegimeEvening        = "evening"
	sessionRegimeOddLot         = "odd_lot"
	sessionRegimeUnknown        = "unknown"

	boardTQOY = "TQOY"
)

var mainBondBoards = []string{boardTQCB, boardTQOB, boardTQOY}

const bondSessionCalendarDdl = `CREATE TABLE IF NOT EXISTS %s (
    date Date,
    board LowCardinality(String),
    regime LowCardinality(String),
    start_at DateTime64(3, 'UTC'),
    end_at DateTime64(3, 'UTC'),
    observed_at DateTime64(3, 'UTC'),
    effective_from Date,
    source String,
    source_hash String
) ENGINE = ReplacingMergeTree(observed_at)
ORDER BY (date, board, regime, effective_from, source_hash, observed_at)`

type sessionCalendarManifest struct {
	SchemaVersion int                    `json:"schema_version"`
	Source        string                 `json:"source"`
	SourceHash    string                 `json:"source_hash"`
	EffectiveFrom string                 `json:"effective_from"`
	Intervals     []sessionIntervalInput `json:"intervals"`
}

type sessionIntervalInput struct {
	Date    string `json:"date"`
	Board   string `json:"board"`
	Regime  string `json:"regime"`
	StartAt string `json:"start_at"`
	EndAt   string `json:"end_at"`
}

type sessionCalendarRow struct {
	Date          time.Time
	Board         string
	Regime        string
	StartAt       time.Time
	EndAt         time.Time
	ObservedAt    time.Time
	EffectiveFrom time.Time
	Source        string
	SourceHash    string
}

type sessionDaySelection struct {
	Date                 time.Time
	Board                string
	HasMain              bool
	MainStart            time.Time
	MainEnd              time.Time
	Regimes              map[string]sessionCalendarRow
	ExplicitUnknown      bool
	VersionObservedAt    time.Time
	VersionEffectiveFrom time.Time
	VersionSource        string
	VersionSourceHash    string
}

type bondSessionCalendar struct {
	now func() time.Time
}

func (s *bondSessionCalendar) Name() string { return bondSessionCalendarImporter }

func (s *bondSessionCalendar) nowTime() time.Time {
	if s != nil && s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func (s *bondSessionCalendar) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondSessionCalendarDdl, bondSessionCalendarTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondSessionCalendarTable, err)
	}
	file := strings.TrimSpace(os.Getenv(bondSessionCalendarFileEnv))
	if file == "" {
		log.Warnf("%s: %s не задан — версия календаря не импортируется (warmup, без synthetic backfill)", bondSessionCalendarTable, bondSessionCalendarFileEnv)
		return 0, nil
	}
	body, err := os.ReadFile(file)
	if err != nil {
		return 0, fmt.Errorf("%s: read %s: %w", bondSessionCalendarTable, file, err)
	}
	observedAt := s.nowTime()
	rows, err := parseSessionCalendarManifest(body, observedAt)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", bondSessionCalendarTable, err)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	exists, err := sessionCalendarVersionState(ctx, conn, rows[0].SourceHash, rows[0].EffectiveFrom, rows)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", bondSessionCalendarTable, err)
	}
	if exists {
		log.Infof("%s: версия source_hash=%s effective_from=%s уже наблюдена с тем же содержимым — no-op (observed_at не сдвигается)",
			bondSessionCalendarTable, rows[0].SourceHash, rows[0].EffectiveFrom.Format(dateLayout))
		return 0, nil
	}
	batch, err := conn.PrepareBatch(ctx, bondSessionCalendarInsert)
	if err != nil {
		return 0, fmt.Errorf("%s: prepare batch: %w", bondSessionCalendarTable, err)
	}
	for _, row := range rows {
		if err = batch.Append(
			row.Date,
			row.Board,
			row.Regime,
			row.StartAt,
			row.EndAt,
			row.ObservedAt,
			row.EffectiveFrom,
			row.Source,
			row.SourceHash,
		); err != nil {
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: append %s/%s/%s: %w", bondSessionCalendarTable, row.Date.Format(dateLayout), row.Board, row.Regime, err)
		}
		count++
	}
	if err = batch.Send(); err != nil {
		return 0, fmt.Errorf("%s: send batch: %w", bondSessionCalendarTable, err)
	}
	log.Infof("%s: rows=%d, effective_from=%s, observed_at=%s, source_hash=%s",
		bondSessionCalendarTable, count, rows[0].EffectiveFrom.Format(dateLayout),
		observedAt.Format(time.RFC3339Nano), rows[0].SourceHash)
	return count, nil
}

func sessionCalendarVersionState(ctx context.Context, conn driver.Conn, sourceHash string, effectiveFrom time.Time, newRows []sessionCalendarRow) (bool, error) {
	rows, err := conn.Query(ctx,
		"SELECT DISTINCT date, board, regime, start_at, end_at FROM "+bondSessionCalendarTable+
			" FINAL WHERE source_hash = ? AND effective_from = ?",
		sourceHash, dateOnly(effectiveFrom))
	if err != nil {
		return false, fmt.Errorf("check version: %w", err)
	}
	var existing []sessionCalendarRow
	for rows.Next() {
		var row sessionCalendarRow
		if err = rows.Scan(&row.Date, &row.Board, &row.Regime, &row.StartAt, &row.EndAt); err != nil {
			_ = rows.Close()
			return false, fmt.Errorf("scan existing version: %w", err)
		}
		existing = append(existing, row)
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		return false, fmt.Errorf("existing version rows: %w", err)
	}
	if err = rows.Close(); err != nil {
		return false, fmt.Errorf("close existing version: %w", err)
	}
	if len(existing) == 0 {
		return false, nil
	}
	if sessionCalendarContentHash(existing) != sessionCalendarContentHash(newRows) {
		return true, fmt.Errorf("source_hash=%s effective_from=%s already observed with different interval content (existing %s, new %s); refusing silent no-op",
			sourceHash, dateOnly(effectiveFrom).Format(dateLayout),
			sessionCalendarContentHash(existing), sessionCalendarContentHash(newRows))
	}
	return true, nil
}

func sessionCalendarContentHash(rows []sessionCalendarRow) string {
	normalized := append([]sessionCalendarRow(nil), rows...)
	sort.Slice(normalized, func(i, j int) bool {
		a, b := normalized[i], normalized[j]
		if !a.Date.Equal(b.Date) {
			return a.Date.Before(b.Date)
		}
		if a.Board != b.Board {
			return a.Board < b.Board
		}
		if a.Regime != b.Regime {
			return a.Regime < b.Regime
		}
		if !a.StartAt.Equal(b.StartAt) {
			return a.StartAt.Before(b.StartAt)
		}
		return a.EndAt.Before(b.EndAt)
	})
	h := sha256.New()
	for _, row := range normalized {
		_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%s\n",
			dateOnly(row.Date).Format(dateLayout), row.Board, row.Regime,
			row.StartAt.UTC().Format(time.RFC3339Nano), row.EndAt.UTC().Format(time.RFC3339Nano))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func parseSessionCalendarManifest(body []byte, observedAt time.Time) ([]sessionCalendarRow, error) {
	if observedAt.IsZero() {
		return nil, fmt.Errorf("session calendar: zero observed_at")
	}
	var manifest sessionCalendarManifest
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&manifest); err != nil {
		return nil, fmt.Errorf("session calendar manifest: %w", err)
	}
	var tail any
	if err := dec.Decode(&tail); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("session calendar manifest: unexpected trailing JSON")
		}
		return nil, fmt.Errorf("session calendar manifest: %w", err)
	}
	if manifest.SchemaVersion != sessionManifestSchemaVersion {
		return nil, fmt.Errorf("session calendar manifest: unsupported schema_version %d", manifest.SchemaVersion)
	}
	if err := validateOfficialMOEXSource(manifest.Source); err != nil {
		return nil, fmt.Errorf("session calendar manifest: %w", err)
	}
	hash := strings.ToLower(strings.TrimSpace(manifest.SourceHash))
	decoded, err := hex.DecodeString(hash)
	if err != nil || len(decoded) != sha256.Size || len(hash) != sha256.Size*2 {
		return nil, fmt.Errorf("session calendar manifest: source_hash must be SHA-256 hex, got %q", manifest.SourceHash)
	}
	effectiveFrom, err := time.Parse(dateLayout, strings.TrimSpace(manifest.EffectiveFrom))
	if err != nil {
		return nil, fmt.Errorf("session calendar manifest: effective_from: %w", err)
	}
	effectiveFrom = dateOnly(effectiveFrom)
	if len(manifest.Intervals) == 0 {
		return nil, fmt.Errorf("session calendar manifest: empty intervals")
	}
	observedAt = observedAt.UTC()
	seen := make(map[string]bool, len(manifest.Intervals))
	rows := make([]sessionCalendarRow, 0, len(manifest.Intervals))
	for i, in := range manifest.Intervals {
		date, err := time.Parse(dateLayout, strings.TrimSpace(in.Date))
		if err != nil {
			return nil, fmt.Errorf("session calendar interval %d: date: %w", i, err)
		}
		date = dateOnly(date)
		if date.Before(effectiveFrom) {
			return nil, fmt.Errorf("session calendar interval %d: date %s is before effective_from %s", i, in.Date, manifest.EffectiveFrom)
		}
		board := strings.ToUpper(strings.TrimSpace(in.Board))
		if board == "" {
			return nil, fmt.Errorf("session calendar interval %d: empty board", i)
		}
		regime := strings.ToLower(strings.TrimSpace(in.Regime))
		if !validSessionRegime(regime) {
			return nil, fmt.Errorf("session calendar interval %d: unsupported regime %q", i, in.Regime)
		}
		startAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(in.StartAt))
		if err != nil {
			return nil, fmt.Errorf("session calendar interval %d: start_at: %w", i, err)
		}
		endAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(in.EndAt))
		if err != nil {
			return nil, fmt.Errorf("session calendar interval %d: end_at: %w", i, err)
		}
		startAt, endAt = startAt.UTC(), endAt.UTC()
		if !endAt.After(startAt) {
			return nil, fmt.Errorf("session calendar interval %d: end_at %s is not after start_at %s", i, in.EndAt, in.StartAt)
		}
		if !dateOnly(startAt.In(moscowLocation)).Equal(date) {
			return nil, fmt.Errorf("session calendar interval %d: start_at MSK date does not match date %s", i, in.Date)
		}
		key := date.Format(dateLayout) + "|" + board + "|" + regime
		if seen[key] {
			return nil, fmt.Errorf("session calendar manifest: duplicate interval %s", key)
		}
		seen[key] = true
		rows = append(rows, sessionCalendarRow{
			Date: date, Board: board, Regime: regime,
			StartAt: startAt, EndAt: endAt, ObservedAt: observedAt,
			EffectiveFrom: effectiveFrom, Source: manifest.Source, SourceHash: hash,
		})
	}
	return rows, nil
}

func validSessionRegime(regime string) bool {
	switch regime {
	case sessionRegimeMain, sessionRegimeOpeningAuction, sessionRegimeClosingAuction,
		sessionRegimeEvening, sessionRegimeOddLot, sessionRegimeUnknown:
		return true
	default:
		return false
	}
}

func validateOfficialMOEXSource(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("source must be an official https MOEX URL, got %q", raw)
	}
	host := strings.ToLower(u.Hostname())
	if host != "moex.com" && !strings.HasSuffix(host, ".moex.com") {
		return fmt.Errorf("source must point to moex.com, got %q", raw)
	}
	return nil
}

func selectSessionDay(rows []sessionCalendarRow, board string, day time.Time, cutoff time.Time) sessionDaySelection {
	dayDate := dateOnly(day)
	sel := sessionDaySelection{
		Date: dayDate, Board: board, Regimes: map[string]sessionCalendarRow{},
		ExplicitUnknown: true,
	}
	eligible := make([]sessionCalendarRow, 0, 8)
	for _, row := range rows {
		if row.Board != board {
			continue
		}
		rowDate := dateOnly(row.Date)
		if !rowDate.Equal(dayDate) {
			continue
		}
		if row.ObservedAt.After(cutoff) || row.EffectiveFrom.After(dayDate) {
			continue
		}
		eligible = append(eligible, row)
	}
	if len(eligible) == 0 {
		return sel
	}
	// Выбираем последнюю применимую версию для (date, board): effective_from,
	// затем observed_at, затем source_hash. Старые версии остаются в таблице,
	// но не могут переопределить более новую для этой же даты.
	best := eligible[0]
	for _, row := range eligible[1:] {
		if sessionVersionAfter(row, best) {
			best = row
		}
	}
	sel.VersionObservedAt = best.ObservedAt
	sel.VersionEffectiveFrom = best.EffectiveFrom
	sel.VersionSource = best.Source
	sel.VersionSourceHash = best.SourceHash
	for _, row := range eligible {
		if !sameSessionVersion(row, best) {
			continue
		}
		sel.Regimes[row.Regime] = row
		if row.Regime == sessionRegimeMain && row.EndAt.After(row.StartAt) {
			sel.HasMain = true
			sel.MainStart = row.StartAt
			sel.MainEnd = row.EndAt
		}
	}
	sel.ExplicitUnknown = !sel.HasMain
	return sel
}

func sessionVersionAfter(a, b sessionCalendarRow) bool {
	if !a.EffectiveFrom.Equal(b.EffectiveFrom) {
		return a.EffectiveFrom.After(b.EffectiveFrom)
	}
	if !a.ObservedAt.Equal(b.ObservedAt) {
		return a.ObservedAt.After(b.ObservedAt)
	}
	if a.SourceHash != b.SourceHash {
		return a.SourceHash > b.SourceHash
	}
	return a.Source > b.Source
}

func sameSessionVersion(a, b sessionCalendarRow) bool {
	return a.EffectiveFrom.Equal(b.EffectiveFrom) && a.ObservedAt.Equal(b.ObservedAt) &&
		a.SourceHash == b.SourceHash && a.Source == b.Source
}

func confirmedMainDays(rows []sessionCalendarRow, board string, beforeDate time.Time, cutoff time.Time) []time.Time {
	before := dateOnly(beforeDate)
	seenDates := map[string]time.Time{}
	for _, row := range rows {
		if row.Board != board {
			continue
		}
		rowDate := dateOnly(row.Date)
		if !rowDate.Before(before) {
			continue
		}
		seenDates[rowDate.Format(dateLayout)] = rowDate
	}
	dates := make([]time.Time, 0, len(seenDates))
	for _, day := range seenDates {
		sel := selectSessionDay(rows, board, day, cutoff)
		if !sel.HasMain || sel.MainEnd.After(cutoff) {
			continue
		}
		dates = append(dates, day)
	}
	sort.Slice(dates, func(i, j int) bool { return dates[i].Before(dates[j]) })
	return dates
}

func formationWindowDays(rows []sessionCalendarRow, board string, monthStartDate time.Time, cutoff time.Time) ([]time.Time, bool) {
	days := confirmedMainDays(rows, board, monthStartDate, cutoff)
	if len(days) > formationWindowTradingDays {
		days = days[len(days)-formationWindowTradingDays:]
	}
	return days, len(days) == formationWindowTradingDays
}
