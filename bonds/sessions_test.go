package bonds

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

func TestBondSessionCalendarDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"date Date",
		"board LowCardinality(String)",
		"regime LowCardinality(String)",
		"start_at DateTime64(3, 'UTC')",
		"end_at DateTime64(3, 'UTC')",
		"observed_at DateTime64(3, 'UTC')",
		"effective_from Date",
		"source String",
		"source_hash String",
		"ReplacingMergeTree(observed_at)",
		"ORDER BY (date, board, regime, effective_from, source_hash, observed_at)",
	} {
		if !strings.Contains(bondSessionCalendarDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, bondSessionCalendarDdl)
		}
	}
	if strings.Contains(strings.ToUpper(bondSessionCalendarDdl), "TTL") {
		t.Fatal("session calendar must not have TTL")
	}
}

func TestParseSessionCalendarManifest(t *testing.T) {
	observed := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)
	body := `{
  "schema_version": 1,
  "source": "https://fs.moex.com/files/12345",
  "source_hash": "` + strings.Repeat("a", 64) + `",
  "effective_from": "2026-12-01",
  "intervals": [
    {"date":"2026-12-01","board":"TQCB","regime":"main","start_at":"2026-12-01T07:00:00Z","end_at":"2026-12-01T15:50:00Z"},
    {"date":"2026-12-01","board":"TQCB","regime":"opening_auction","start_at":"2026-12-01T06:50:00Z","end_at":"2026-12-01T07:00:00Z"},
    {"date":"2026-12-01","board":"TQCB","regime":"closing_auction","start_at":"2026-12-01T15:50:00Z","end_at":"2026-12-01T16:00:00Z"},
    {"date":"2026-12-01","board":"TQCB","regime":"evening","start_at":"2026-12-01T16:05:00Z","end_at":"2026-12-01T20:50:00Z"},
    {"date":"2026-12-01","board":"TQOD","regime":"odd_lot","start_at":"2026-12-01T07:00:00Z","end_at":"2026-12-01T15:50:00Z"},
    {"date":"2026-12-15","board":"TQCB","regime":"main","start_at":"2026-12-15T07:00:00Z","end_at":"2026-12-15T12:00:00Z"}
  ]
}`
	rows, err := parseSessionCalendarManifest([]byte(body), observed)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 6 {
		t.Fatalf("rows = %d, want 6", len(rows))
	}
	main := rows[0]
	if !main.Date.Equal(date(2026, time.December, 1)) || main.Board != boardTQCB || main.Regime != sessionRegimeMain {
		t.Fatalf("main row = %+v", main)
	}
	if !main.StartAt.Equal(time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)) ||
		!main.EndAt.Equal(time.Date(2026, 12, 1, 15, 50, 0, 0, time.UTC)) {
		t.Fatalf("main interval = %s..%s", main.StartAt, main.EndAt)
	}
	if !main.ObservedAt.Equal(observed) || !main.EffectiveFrom.Equal(date(2026, time.December, 1)) {
		t.Fatalf("provenance = observed %s effective %s", main.ObservedAt, main.EffectiveFrom)
	}
	if main.Source != "https://fs.moex.com/files/12345" || main.SourceHash != strings.Repeat("a", 64) {
		t.Fatalf("source provenance = %q %q", main.Source, main.SourceHash)
	}
	if rows[4].Board != "TQOD" || rows[4].Regime != sessionRegimeOddLot {
		t.Fatalf("odd-lot row = %+v", rows[4])
	}
	if shortened := rows[5]; !shortened.EndAt.Equal(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("shortened day interval was not preserved: %+v", shortened)
	}
}

func TestParseSessionCalendarManifestRejectsInvalidInput(t *testing.T) {
	valid := func() map[string]any {
		return map[string]any{
			"schema_version": 1,
			"source":         "https://fs.moex.com/files/12345",
			"source_hash":    strings.Repeat("b", 64),
			"effective_from": "2026-12-01",
			"intervals": []map[string]string{
				{
					"date": "2026-12-01", "board": "TQCB", "regime": "main",
					"start_at": "2026-12-01T07:00:00Z", "end_at": "2026-12-01T15:50:00Z",
				},
			},
		}
	}
	// json.Marshal в тесте не нужен: пишем через encoding/json в каждом кейсе.
	tests := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"non-moex-source", func(m map[string]any) { m["source"] = "https://example.com/calendar.json" }},
		{"http-not-https", func(m map[string]any) { m["source"] = "http://fs.moex.com/files/12345" }},
		{"bad-hash", func(m map[string]any) { m["source_hash"] = "not-a-sha256" }},
		{"bad-schema", func(m map[string]any) { m["schema_version"] = 2 }},
		{"unknown-shortened-flag", func(m map[string]any) { m["shortened"] = true }},
		{"bad-regime", func(m map[string]any) {
			m["intervals"] = []map[string]string{{
				"date": "2026-12-01", "board": "TQCB", "regime": "overnight",
				"start_at": "2026-12-01T07:00:00Z", "end_at": "2026-12-01T15:50:00Z",
			}}
		}},
		{"end-before-start", func(m map[string]any) {
			m["intervals"] = []map[string]string{{
				"date": "2026-12-01", "board": "TQCB", "regime": "main",
				"start_at": "2026-12-01T15:50:00Z", "end_at": "2026-12-01T07:00:00Z",
			}}
		}},
		{"interval-date-mismatch", func(m map[string]any) {
			m["intervals"] = []map[string]string{{
				"date": "2026-12-02", "board": "TQCB", "regime": "main",
				"start_at": "2026-12-01T07:00:00Z", "end_at": "2026-12-01T15:50:00Z",
			}}
		}},
		{"date-before-effective", func(m map[string]any) {
			m["effective_from"] = "2026-12-02"
		}},
		{"empty-intervals", func(m map[string]any) { m["intervals"] = []map[string]string{} }},
		{"duplicate-regime", func(m map[string]any) {
			row := map[string]string{
				"date": "2026-12-01", "board": "TQCB", "regime": "main",
				"start_at": "2026-12-01T07:00:00Z", "end_at": "2026-12-01T15:50:00Z",
			}
			m["intervals"] = []map[string]string{row, row}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := valid()
			tc.mutate(m)
			body := mustJSON(t, m)
			if rows, err := parseSessionCalendarManifest(body, time.Now().UTC()); err == nil {
				t.Fatalf("expected error, got %d rows", len(rows))
			}
		})
	}
}

func TestSessionCalendarPITCutoffAndRegimes(t *testing.T) {
	day := date(2026, time.December, 1)
	cutoffEarly := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	cutoffLate := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	v1 := sessionCalendarRow{
		Date: day, Board: boardTQCB, Regime: sessionRegimeMain,
		StartAt:    time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC),
		EndAt:      time.Date(2026, 12, 1, 15, 50, 0, 0, time.UTC),
		ObservedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), EffectiveFrom: date(2026, time.November, 1),
		Source: "https://fs.moex.com/files/1", SourceHash: strings.Repeat("1", 64),
	}
	v2 := sessionCalendarRow{
		Date: day, Board: boardTQCB, Regime: sessionRegimeMain,
		StartAt:    time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC),
		EndAt:      time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
		ObservedAt: time.Date(2026, 12, 1, 18, 0, 0, 0, time.UTC), EffectiveFrom: date(2026, time.November, 1),
		Source: "https://fs.moex.com/files/2", SourceHash: strings.Repeat("2", 64),
	}
	// Версия с effective_from позже дня не применима, даже если наблюдалась раньше.
	future := v2
	future.ObservedAt = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	future.EffectiveFrom = date(2026, time.December, 2)

	rows := []sessionCalendarRow{v1, v2, future}
	got := selectSessionDay(rows, boardTQCB, day, cutoffEarly)
	if !got.HasMain || !got.MainEnd.Equal(v1.EndAt) || got.VersionSourceHash != v1.SourceHash {
		t.Fatalf("cutoff before v2 observation must pick v1, got %+v", got)
	}
	got = selectSessionDay(rows, boardTQCB, day, cutoffLate)
	if !got.HasMain || !got.MainEnd.Equal(v2.EndAt) || got.VersionSourceHash != v2.SourceHash {
		t.Fatalf("latest observed applicable version v2 expected, got %+v", got)
	}
	// future effective_from исключён даже если наблюдался раньше
	if got := selectSessionDay([]sessionCalendarRow{v1, future}, boardTQCB, day, cutoffLate); !got.HasMain || got.MainEnd.Equal(future.EndAt) {
		t.Fatalf("future effective_from must not apply to earlier date, got %+v", got)
	}

	// Аукционы, вечерняя сессия, odd-lot и unknown не являются основной сессией.
	other := []sessionCalendarRow{
		{Date: day, Board: boardTQCB, Regime: sessionRegimeOpeningAuction, StartAt: v1.StartAt.Add(-10 * time.Minute), EndAt: v1.StartAt, ObservedAt: v1.ObservedAt, EffectiveFrom: v1.EffectiveFrom, Source: v1.Source, SourceHash: v1.SourceHash},
		{Date: day, Board: boardTQOB, Regime: sessionRegimeEvening, StartAt: v1.EndAt.Add(15 * time.Minute), EndAt: v1.EndAt.Add(5 * time.Hour), ObservedAt: v1.ObservedAt, EffectiveFrom: v1.EffectiveFrom, Source: v1.Source, SourceHash: v1.SourceHash},
		{Date: day, Board: boardTQOY, Regime: sessionRegimeUnknown, StartAt: v1.StartAt, EndAt: v1.EndAt, ObservedAt: v1.ObservedAt, EffectiveFrom: v1.EffectiveFrom, Source: v1.Source, SourceHash: v1.SourceHash},
		{Date: day, Board: "TQOD", Regime: sessionRegimeOddLot, StartAt: v1.StartAt, EndAt: v1.EndAt, ObservedAt: v1.ObservedAt, EffectiveFrom: v1.EffectiveFrom, Source: v1.Source, SourceHash: v1.SourceHash},
	}
	for _, board := range mainBondBoards {
		sel := selectSessionDay(other, board, day, cutoffLate)
		if sel.HasMain {
			t.Fatalf("board %s must not get a main session from auction/evening/unknown/odd-lot rows", board)
		}
	}
	if sel := selectSessionDay(other, "TQOD", day, cutoffLate); sel.HasMain {
		t.Fatal("odd-lot board must never be promoted to a main board")
	}
	if sel := selectSessionDay(other, boardTQCB, date(2026, time.December, 2), cutoffLate); sel.HasMain || !sel.ExplicitUnknown {
		t.Fatalf("missing day must be unknown/excluded, got %+v", sel)
	}
}

func TestSessionCalendarConfirmedMainDaysExcludeOtherModes(t *testing.T) {
	obs := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	eff := date(2026, time.November, 1)
	var rows []sessionCalendarRow
	for d := 1; d <= 21; d++ {
		day := date(2026, time.December, d)
		rows = append(rows, sessionCalendarRow{
			Date: day, Board: boardTQCB, Regime: sessionRegimeMain,
			StartAt:    time.Date(2026, 12, d, 7, 0, 0, 0, time.UTC),
			EndAt:      time.Date(2026, 12, d, 15, 50, 0, 0, time.UTC),
			ObservedAt: obs, EffectiveFrom: eff, Source: "https://fs.moex.com/files/1", SourceHash: strings.Repeat("1", 64),
		})
	}
	// Дополнительные режимы в те же даты не должны считаться основными днями.
	rows = append(rows,
		sessionCalendarRow{Date: date(2026, time.December, 22), Board: boardTQCB, Regime: sessionRegimeEvening, StartAt: time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC), EndAt: time.Date(2026, 12, 22, 20, 0, 0, 0, time.UTC), ObservedAt: obs, EffectiveFrom: eff, Source: "https://fs.moex.com/files/1", SourceHash: strings.Repeat("1", 64)},
		sessionCalendarRow{Date: date(2026, time.December, 23), Board: boardTQCB, Regime: sessionRegimeUnknown, StartAt: time.Date(2026, 12, 23, 7, 0, 0, 0, time.UTC), EndAt: time.Date(2026, 12, 23, 15, 50, 0, 0, time.UTC), ObservedAt: obs, EffectiveFrom: eff, Source: "https://fs.moex.com/files/1", SourceHash: strings.Repeat("1", 64)},
	)
	days, ok := formationWindowDays(rows, boardTQCB, date(2027, time.January, 1), time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC))
	if !ok || len(days) != formationWindowTradingDays {
		t.Fatalf("formation days = %d ok=%v, want %d", len(days), ok, formationWindowTradingDays)
	}
	if !days[0].Equal(date(2026, time.December, 2)) || !days[len(days)-1].Equal(date(2026, time.December, 21)) {
		t.Fatalf("window bounds = %s..%s, must exclude 21st oldest day", days[0], days[len(days)-1])
	}
	for _, d := range days {
		if d.Equal(date(2026, time.December, 22)) || d.Equal(date(2026, time.December, 23)) {
			t.Fatalf("non-main day %s leaked into formation window", d)
		}
	}
}

func TestBondSessionCalendarImporterNoOpPreservesFirstObservation(t *testing.T) {
	body := validSessionManifestBody(t, "2026-12-01", []map[string]string{{
		"date": "2026-12-01", "board": "TQCB", "regime": "main",
		"start_at": "2026-12-01T07:00:00Z", "end_at": "2026-12-01T15:50:00Z",
	}})
	file := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(file, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(bondSessionCalendarFileEnv, file)

	fixed := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	stored := [][]any{{
		date(2026, time.December, 1), boardTQCB, sessionRegimeMain,
		time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 15, 50, 0, 0, time.UTC),
	}}
	sessionQuery := func(query string, args ...any) (driver.Rows, error) {
		if strings.Contains(query, "FROM "+bondSessionCalendarTable) {
			return &bondTestRows{rows: stored}, nil
		}
		return nil, fmt.Errorf("unexpected Query: %s", query)
	}
	conn := &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			if strings.Contains(query, "SELECT count() FROM "+bondSessionCalendarTable) {
				return &bondTestRow{values: []any{uint64(1)}}
			}
			return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
		},
		queryFn: sessionQuery,
	}
	imp := &bondSessionCalendar{now: func() time.Time { return fixed }}
	got, err := imp.Import(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if got != 0 || len(conn.prepareQueries) != 0 {
		t.Fatalf("no-op expected: rows=%d prepares=%d", got, len(conn.prepareQueries))
	}

	// Новая версия пишется с фактическим observed_at и source/hash.
	conn2 := &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			if strings.Contains(query, "SELECT count() FROM "+bondSessionCalendarTable) {
				return &bondTestRow{values: []any{uint64(0)}}
			}
			return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
		},
		queryFn: func(query string, args ...any) (driver.Rows, error) {
			if strings.Contains(query, "FROM "+bondSessionCalendarTable) {
				return &bondTestRows{}, nil
			}
			return nil, fmt.Errorf("unexpected Query: %s", query)
		},
		batch: &bondTestBatch{},
	}
	imp2 := &bondSessionCalendar{now: func() time.Time { return fixed }}
	got, err = imp2.Import(context.Background(), conn2)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1 || len(conn2.batch.rows) != 1 {
		t.Fatalf("insert rows = %d batch = %d, want 1", got, len(conn2.batch.rows))
	}
	row := conn2.batch.rows[0]
	if len(row) != 9 {
		t.Fatalf("appended columns = %d, want 9", len(row))
	}
	if obs, ok := row[5].(time.Time); !ok || !obs.Equal(fixed) {
		t.Fatalf("observed_at = %#v, want %s", row[5], fixed)
	}
	if row[7] != "https://fs.moex.com/files/12345" || row[8] != strings.Repeat("a", 64) {
		t.Fatalf("source/source_hash = %#v/%#v", row[7], row[8])
	}
}

func TestBondSessionCalendarRejectsChangedIntervalsWithSameSourceHash(t *testing.T) {
	intervals := []map[string]string{
		{"date": "2026-12-01", "board": "TQCB", "regime": "main", "start_at": "2026-12-01T07:00:00Z", "end_at": "2026-12-01T15:50:00Z"},
		{"date": "2026-12-02", "board": "TQCB", "regime": "main", "start_at": "2026-12-02T07:00:00Z", "end_at": "2026-12-02T15:50:00Z"},
	}
	body := validSessionManifestBody(t, "2026-12-01", intervals)
	file := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(file, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(bondSessionCalendarFileEnv, file)

	stored := [][]any{
		{date(2026, time.December, 1), boardTQCB, sessionRegimeMain,
			time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 15, 50, 0, 0, time.UTC)},
		{date(2026, time.December, 2), boardTQCB, sessionRegimeMain,
			time.Date(2026, 12, 2, 7, 0, 0, 0, time.UTC), time.Date(2026, 12, 2, 15, 50, 0, 0, time.UTC)},
	}
	storedConn := func() *bondTestConn {
		return &bondTestConn{
			queryRowFn: func(query string, args ...any) driver.Row {
				if strings.Contains(query, "SELECT count() FROM "+bondSessionCalendarTable) {
					return &bondTestRow{values: []any{uint64(len(stored))}}
				}
				return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
			},
			queryFn: func(query string, args ...any) (driver.Rows, error) {
				if strings.Contains(query, "FROM "+bondSessionCalendarTable) {
					return &bondTestRows{rows: stored}, nil
				}
				return nil, fmt.Errorf("unexpected Query: %s", query)
			},
		}
	}

	// Same source_hash + effective_from, но изменённый интервал: не silent no-op, явная ошибка.
	changed := []map[string]string{
		{"date": "2026-12-01", "board": "TQCB", "regime": "main", "start_at": "2026-12-01T07:00:00Z", "end_at": "2026-12-01T15:50:00Z"},
		{"date": "2026-12-02", "board": "TQCB", "regime": "main", "start_at": "2026-12-02T07:00:00Z", "end_at": "2026-12-02T12:00:00Z"},
	}
	if err := os.WriteFile(file, []byte(validSessionManifestBody(t, "2026-12-01", changed)), 0o644); err != nil {
		t.Fatal(err)
	}
	conn := storedConn()
	imp := &bondSessionCalendar{now: func() time.Time { return time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC) }}
	got, err := imp.Import(context.Background(), conn)
	if err == nil {
		t.Fatalf("changed intervals with same source_hash/effective_from must fail, got no-op rows=%d", got)
	}
	if !strings.Contains(err.Error(), "different interval content") && !strings.Contains(err.Error(), "source_hash") {
		t.Fatalf("error must explain interval content conflict, got: %v", err)
	}
	if got != 0 || len(conn.prepareQueries) != 0 {
		t.Fatalf("conflict must not write: rows=%d prepares=%d", got, len(conn.prepareQueries))
	}

	// Тот же набор интервалов в другом порядке манифеста — идентичный content, no-op.
	reordered := []map[string]string{intervals[1], intervals[0]}
	if err := os.WriteFile(file, []byte(validSessionManifestBody(t, "2026-12-01", reordered)), 0o644); err != nil {
		t.Fatal(err)
	}
	conn2 := storedConn()
	got, err = imp.Import(context.Background(), conn2)
	if err != nil {
		t.Fatalf("identical reordered content must be no-op: %v", err)
	}
	if got != 0 || len(conn2.prepareQueries) != 0 {
		t.Fatalf("identical content must not write: rows=%d prepares=%d", got, len(conn2.prepareQueries))
	}
}

func TestBondSessionCalendarRegisteredOnce(t *testing.T) {
	if got := (&bondSessionCalendar{}).Name(); got != bondSessionCalendarImporter {
		t.Fatalf("Name() = %q", got)
	}
	var found int
	for _, stat := range bondImporters {
		if stat.Name() == bondSessionCalendarImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("%s in registry %d times, want 1", bondSessionCalendarImporter, found)
	}
}

func validSessionManifestBody(t *testing.T, effective string, intervals []map[string]string) string {
	t.Helper()
	m := map[string]any{
		"schema_version": 1,
		"source":         "https://fs.moex.com/files/12345",
		"source_hash":    strings.Repeat("a", 64),
		"effective_from": effective,
		"intervals":      intervals,
	}
	return string(mustJSON(t, m))
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// --- минимальный фейковый driver.Conn для офлайн-проверки импортёров ---

type bondTestConn struct {
	driver.Conn
	execQueries    []string
	prepareQueries []string
	batch          *bondTestBatch
	queryRowFn     func(query string, args ...any) driver.Row
	queryFn        func(query string, args ...any) (driver.Rows, error)
}

func (c *bondTestConn) Exec(_ context.Context, query string, _ ...any) error {
	c.execQueries = append(c.execQueries, query)
	return nil
}

func (c *bondTestConn) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.prepareQueries = append(c.prepareQueries, query)
	if c.batch == nil {
		c.batch = &bondTestBatch{}
	}
	return c.batch, nil
}

func (c *bondTestConn) QueryRow(_ context.Context, query string, args ...any) driver.Row {
	if c.queryRowFn == nil {
		return &bondTestRow{err: errors.New("unexpected QueryRow: " + query)}
	}
	return c.queryRowFn(query, args...)
}

func (c *bondTestConn) Query(_ context.Context, query string, args ...any) (driver.Rows, error) {
	if c.queryFn == nil {
		return nil, errors.New("unexpected Query: " + query)
	}
	return c.queryFn(query, args...)
}

type bondTestRow struct {
	values []any
	err    error
}

func (r *bondTestRow) Err() error { return r.err }

func (r *bondTestRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.values) {
		return fmt.Errorf("scan: got %d dest, have %d values", len(dest), len(r.values))
	}
	for i := range dest {
		if err := bondTestAssign(dest[i], r.values[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *bondTestRow) ScanStruct(any) error { return errors.New("ScanStruct not supported") }

type bondTestRows struct {
	driver.Rows
	rows [][]any
	idx  int
}

func (r *bondTestRows) Next() bool {
	if r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}

func (r *bondTestRows) Scan(dest ...any) error {
	row := r.rows[r.idx-1]
	if len(dest) != len(row) {
		return fmt.Errorf("scan: got %d dest, have %d values", len(dest), len(row))
	}
	for i := range dest {
		if err := bondTestAssign(dest[i], row[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *bondTestRows) Err() error   { return nil }
func (r *bondTestRows) Close() error { return nil }

type bondTestBatch struct {
	driver.Batch
	rows    [][]any
	appendE []error
	sent    bool
	aborted bool
}

func (b *bondTestBatch) Append(values ...any) error {
	if len(b.appendE) > 0 {
		err := b.appendE[0]
		b.appendE = b.appendE[1:]
		return err
	}
	b.rows = append(b.rows, append([]any(nil), values...))
	return nil
}

func (b *bondTestBatch) Send() error {
	b.sent = true
	return nil
}

func (b *bondTestBatch) Abort() error {
	b.aborted = true
	return nil
}

func (b *bondTestBatch) Rows() int { return len(b.rows) }

func bondTestAssign(dest, value any) error {
	switch d := dest.(type) {
	case *uint64:
		switch v := value.(type) {
		case uint64:
			*d = v
		case int64:
			*d = uint64(v)
		default:
			return fmt.Errorf("assign uint64 from %T", value)
		}
	case *uint32:
		v, ok := value.(uint32)
		if !ok {
			return fmt.Errorf("assign uint32 from %T", value)
		}
		*d = v
	case *uint8:
		v, ok := value.(uint8)
		if !ok {
			return fmt.Errorf("assign uint8 from %T", value)
		}
		*d = v
	case *float64:
		v, ok := value.(float64)
		if !ok {
			return fmt.Errorf("assign float64 from %T", value)
		}
		*d = v
	case **uint32:
		if value == nil {
			*d = nil
			return nil
		}
		v, ok := value.(uint32)
		if !ok {
			return fmt.Errorf("assign *uint32 from %T", value)
		}
		cp := v
		*d = &cp
	case **uint8:
		if value == nil {
			*d = nil
			return nil
		}
		v, ok := value.(uint8)
		if !ok {
			return fmt.Errorf("assign *uint8 from %T", value)
		}
		cp := v
		*d = &cp
	case **float64:
		if value == nil {
			*d = nil
			return nil
		}
		v, ok := value.(float64)
		if !ok {
			return fmt.Errorf("assign *float64 from %T", value)
		}
		cp := v
		*d = &cp
	case *bool:
		v, ok := value.(bool)
		if !ok {
			return fmt.Errorf("assign bool from %T", value)
		}
		*d = v
	case *string:
		v, ok := value.(string)
		if !ok {
			return fmt.Errorf("assign string from %T", value)
		}
		*d = v
	case *time.Time:
		v, ok := value.(time.Time)
		if !ok {
			return fmt.Errorf("assign time from %T", value)
		}
		*d = v
	case *any:
		*d = value
	default:
		return fmt.Errorf("scan: unsupported destination %T", dest)
	}
	return nil
}

func TestBondSessionCalendarShortenedDayPITYVersion(t *testing.T) {
	shortenedDay := date(2026, time.December, 15)
	normalStart := time.Date(2026, 12, 15, 7, 0, 0, 0, time.UTC)
	normalEnd := time.Date(2026, 12, 15, 15, 50, 0, 0, time.UTC)
	shortEnd := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	normal := sessionCalendarRow{
		Date: shortenedDay, Board: boardTQCB, Regime: sessionRegimeMain,
		StartAt: normalStart, EndAt: normalEnd,
		ObservedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), EffectiveFrom: date(2026, time.November, 1),
		Source: "https://fs.moex.com/files/normal", SourceHash: strings.Repeat("n", 64),
	}
	shortened := sessionCalendarRow{
		Date: shortenedDay, Board: boardTQCB, Regime: sessionRegimeMain,
		StartAt: normalStart, EndAt: shortEnd,
		ObservedAt: time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC), EffectiveFrom: date(2026, time.December, 15),
		Source: "https://fs.moex.com/files/short", SourceHash: strings.Repeat("s", 64),
	}
	rows := []sessionCalendarRow{normal, shortened}
	beforeObservation := time.Date(2026, 12, 14, 23, 59, 0, 0, time.UTC)
	afterObservation := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// Strict PIT version: before the shortened version observation the earlier
	// version applies; after it the shortened interval applies exactly.
	before := selectSessionDay(rows, boardTQCB, shortenedDay, beforeObservation)
	if !before.HasMain || !before.MainEnd.Equal(normalEnd) || before.VersionSourceHash != normal.SourceHash {
		t.Fatalf("before shortened version observation must use earlier version: %+v", before)
	}
	sel := selectSessionDay(rows, boardTQCB, shortenedDay, afterObservation)
	if !sel.HasMain || !sel.MainStart.Equal(normalStart) || !sel.MainEnd.Equal(shortEnd) ||
		sel.MainEnd.Equal(normalEnd) || sel.VersionSourceHash != shortened.SourceHash {
		t.Fatalf("shortened main interval must follow exact version (no normal-hours substitution): %+v", sel)
	}

	// The shortened day is accepted as a confirmed main day strictly by its
	// version and keeps the formation window at 20 days.
	var calendar []sessionCalendarRow
	for d := 1; d <= 20; d++ {
		day := date(2026, time.December, d)
		if day.Equal(shortenedDay) {
			calendar = append(calendar, normal, shortened)
			continue
		}
		calendar = append(calendar, sessionCalendarRow{
			Date: day, Board: boardTQCB, Regime: sessionRegimeMain,
			StartAt:    time.Date(2026, 12, d, 7, 0, 0, 0, time.UTC),
			EndAt:      time.Date(2026, 12, d, 15, 50, 0, 0, time.UTC),
			ObservedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), EffectiveFrom: date(2026, time.November, 1),
			Source: "https://fs.moex.com/files/normal", SourceHash: strings.Repeat("n", 64),
		})
	}
	cutoff := time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC)
	days, ok := formationWindowDays(calendar, boardTQCB, date(2027, time.January, 1), cutoff)
	if !ok || len(days) != formationWindowTradingDays {
		t.Fatalf("shortened main day must count in formation window: len=%d ok=%v", len(days), ok)
	}
	found := false
	for _, day := range days {
		if day.Equal(shortenedDay) {
			found = true
		}
	}
	if !found {
		t.Fatalf("shortened day missing from formation window: %v", days)
	}
	daySel := selectSessionDay(calendar, boardTQCB, shortenedDay, cutoff)
	if !daySel.HasMain || !daySel.MainEnd.Equal(shortEnd) {
		t.Fatalf("formation selection must use shortened interval: %+v", daySel)
	}

	// Minute view and export queries exclude observations outside the exact
	// main interval (e.g. a 14:00 trade on a 12:00 shortened day).
	minuteSQL := buildBondOrderbookMinuteSelect("")
	for _, want := range []string{
		"s.observed_at >= c.start_at",
		"s.observed_at < c.end_at",
		"e.observed_at >= c.start_at",
		"e.observed_at < c.end_at",
	} {
		if !strings.Contains(minuteSQL, want) {
			t.Fatalf("minute view must bound observations by exact version interval, missing %q", want)
		}
	}
	var tradesSQL string
	for _, q := range researchExportQueries(cutoff, rulesetBondThinV1) {
		if q.Name == "transaq_trades_regular" {
			tradesSQL = q.SQL
		}
	}
	for _, want := range []string{
		"toDateTime64(t.time, 3, 'UTC') >= c.start_at",
		"toDateTime64(t.time, 3, 'UTC') < c.end_at",
	} {
		if !strings.Contains(tradesSQL, want) {
			t.Fatalf("trades export must exclude times outside shortened main interval, missing %q", want)
		}
	}
}
