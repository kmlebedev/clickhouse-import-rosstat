package bonds

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"golang.org/x/text/encoding/charmap"
)

func TestBondInstrumentDailyDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"date Date",
		"board LowCardinality(String)",
		"sec_code LowCardinality(String)",
		"lotsize Nullable(UInt32)",
		"facevalue Nullable(Float64)",
		"currency LowCardinality(String)",
		"minstep Nullable(Float64)",
		"decimals Nullable(UInt8)",
		"status LowCardinality(String)",
		"source String",
		"source_hash String",
		"observed_at DateTime64(3, 'UTC')",
		"ReplacingMergeTree(observed_at)",
		"ORDER BY (date, board, sec_code, observed_at, source_hash)",
	} {
		if !strings.Contains(bondInstrumentDailyDdl, want) {
			t.Fatalf("instrument DDL does not contain %q:\n%s", want, bondInstrumentDailyDdl)
		}
	}
	if strings.Contains(strings.ToUpper(bondInstrumentDailyDdl), "TTL") {
		t.Fatal("instrument daily must not have TTL")
	}
}

func TestBondInstrumentDailyBuildAndPITLookup(t *testing.T) {
	snapDate := date(2026, time.December, 1)
	observed := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	decimals := uint8(0) // ноль — валидное значение, не NULL
	missingDecimals := (*uint8)(nil)
	lot10 := uint32(10)
	face1000 := float64(1000)
	step := 0.01
	catalog := []instrumentCatalogRow{
		{Board: boardTQCB, SecCode: "BB", Lotsize: nil, Facevalue: nil, Currency: "usd", Minstep: nil, Decimals: nil, Status: instrumentStatusActive},
		{Board: boardTQCB, SecCode: "AA", Lotsize: &lot10, Facevalue: &face1000, Currency: "RUB", Minstep: &step, Decimals: &decimals, Status: instrumentStatusActive},
	}
	rows := buildInstrumentDailyRows(snapDate, observed, catalog)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	if rows[0].SecCode != "AA" || rows[1].SecCode != "BB" {
		t.Fatalf("rows not sorted by sec_code: %+v", rows)
	}
	aa, bb := rows[0], rows[1]
	if aa.Lotsize == nil || *aa.Lotsize != 10 || aa.Facevalue == nil || *aa.Facevalue != 1000 || aa.Decimals == nil || *aa.Decimals != 0 {
		t.Fatalf("AA nullable fields lost: %+v", aa)
	}
	if !aa.Date.Equal(snapDate) || !aa.ObservedAt.Equal(observed) {
		t.Fatalf("AA date/observed = %s/%s", aa.Date, aa.ObservedAt)
	}
	if aa.Source != instrumentSourceTransaq || len(aa.SourceHash) != 64 || aa.Currency != "RUB" {
		t.Fatalf("AA provenance = source %q hash %q currency %q", aa.Source, aa.SourceHash, aa.Currency)
	}
	if bb.Lotsize != nil || bb.Facevalue != nil || bb.Minstep != nil || bb.Decimals != nil {
		t.Fatalf("missing values must be NULL, not zero: %+v", bb)
	}
	if bb.Currency != "USD" {
		t.Fatalf("currency normalized = %q, want USD", bb.Currency)
	}

	// Хеш детерминирован и не зависит от порядка входа.
	rev := append([]instrumentCatalogRow(nil), catalog...)
	rev[0], rev[1] = rev[1], rev[0]
	rowsRev := buildInstrumentDailyRows(snapDate, observed, rev)
	if rowsRev[0].SourceHash != aa.SourceHash {
		t.Fatalf("source hash depends on input order: %s vs %s", aa.SourceHash, rowsRev[0].SourceHash)
	}
	changedCatalog := append([]instrumentCatalogRow(nil), catalog...)
	newLot := uint32(1)
	changedCatalog[1].Lotsize = &newLot
	changed := buildInstrumentDailyRows(snapDate, observed, changedCatalog)
	if changed[0].SourceHash == aa.SourceHash {
		t.Fatal("source hash must change when catalog fields change")
	}
	_ = missingDecimals

	// PIT: версия, опубликованная до наблюдения, используется; более поздняя
	// текущая версия не применяется задним числом.
	dayStart := time.Date(2026, 12, 10, 7, 0, 0, 0, time.UTC)
	lotV1 := uint32(10)
	faceV1 := 1000.0
	v1 := bondInstrumentDailyRow{
		Date: date(2026, time.December, 1), Board: boardTQCB, SecCode: "AA",
		Lotsize: &lotV1, Facevalue: &faceV1, Currency: "RUB", Decimals: &decimals,
		Status: instrumentStatusActive, Source: instrumentSourceTransaq, SourceHash: strings.Repeat("1", 64),
		ObservedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
	}
	lotV2 := uint32(1)
	faceV2 := 500.0
	v2 := bondInstrumentDailyRow{
		Date: date(2026, time.December, 10), Board: boardTQCB, SecCode: "AA",
		Lotsize: &lotV2, Facevalue: &faceV2, Currency: "RUB", Decimals: &decimals,
		Status: instrumentStatusActive, Source: instrumentSourceTransaq, SourceHash: strings.Repeat("2", 64),
		ObservedAt: time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC),
	}
	got, ok := selectInstrumentVersion([]bondInstrumentDailyRow{v1, v2}, boardTQCB, "AA", date(2026, time.December, 10), dayStart)
	if !ok || got.SourceHash != v1.SourceHash {
		t.Fatalf("PIT before v2 publication = %+v ok=%v, want v1", got, ok)
	}
	got, ok = selectInstrumentVersion([]bondInstrumentDailyRow{v1, v2}, boardTQCB, "AA", date(2026, time.December, 10), time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC))
	if !ok || got.SourceHash != v2.SourceHash {
		t.Fatalf("after v2 publication = %+v ok=%v, want v2", got, ok)
	}
	if _, ok = selectInstrumentVersion([]bondInstrumentDailyRow{v1}, boardTQCB, "MISSING", date(2026, time.December, 10), dayStart); ok {
		t.Fatal("missing instrument must not resolve")
	}
}

func TestBondInstrumentDailyImporterPreservesObservation(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 20, 17, 0, 0, time.UTC)
	lot := uint32(10)
	face := 1000.0
	dec := uint8(4)
	step := 0.01
	catalog := []instrumentCatalogRow{{
		Board: boardTQCB, SecCode: "AA", Lotsize: &lot, Facevalue: &face,
		Currency: "RUB", Minstep: &step, Decimals: &dec, Status: instrumentStatusActive,
	}}
	rows := buildInstrumentDailyRows(date(2026, time.December, 15), fixed, catalog)
	hash := rows[0].SourceHash

	instrumentRows := func(query string) (driver.Rows, error) {
		switch {
		case strings.Contains(query, "transaq_securities_info"):
			return &bondTestRows{rows: [][]any{{
				"AA", face, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
			}}}, nil
		case strings.Contains(query, "transaq_securities"):
			return &bondTestRows{rows: [][]any{{
				"AA", boardTQCB, lot, dec, step, "RUB",
			}}}, nil
		default:
			return nil, fmt.Errorf("unexpected Query: %s", query)
		}
	}
	connNoop := &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			switch {
			case strings.Contains(query, "system.tables"):
				return &bondTestRow{values: []any{uint64(1)}}
			case strings.Contains(query, "source_hash"):
				return &bondTestRow{values: []any{uint64(1)}}
			default:
				return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
			}
		},
		queryFn: func(query string, args ...any) (driver.Rows, error) { return instrumentRows(query) },
	}
	imp := &bondInstrumentDaily{now: func() time.Time { return fixed }}
	got, err := imp.Import(context.Background(), connNoop)
	if err != nil {
		t.Fatal(err)
	}
	if got != 0 || len(connNoop.prepareQueries) != 0 {
		t.Fatalf("unchanged source hash must be no-op: rows=%d prepares=%d", got, len(connNoop.prepareQueries))
	}

	connNew := &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			switch {
			case strings.Contains(query, "system.tables"):
				return &bondTestRow{values: []any{uint64(1)}}
			case strings.Contains(query, "source_hash"):
				return &bondTestRow{values: []any{uint64(0)}}
			default:
				return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
			}
		},
		batch:   &bondTestBatch{},
		queryFn: func(query string, args ...any) (driver.Rows, error) { return instrumentRows(query) },
	}
	imp2 := &bondInstrumentDaily{now: func() time.Time { return fixed }}
	got, err = imp2.Import(context.Background(), connNew)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1 || len(connNew.batch.rows) != 1 {
		t.Fatalf("insert rows = %d batch = %d, want 1", got, len(connNew.batch.rows))
	}
	row := connNew.batch.rows[0]
	if len(row) != 12 {
		t.Fatalf("appended columns = %d, want 12", len(row))
	}
	if obs, ok := row[11].(time.Time); !ok || !obs.Equal(fixed) {
		t.Fatalf("observed_at = %#v, want %s", row[11], fixed)
	}
	if row[10] != hash {
		t.Fatalf("source_hash = %#v, want %s", row[10], hash)
	}
}

func TestBondInstrumentDailyRegisteredOnce(t *testing.T) {
	if got := (&bondInstrumentDaily{}).Name(); got != bondInstrumentDailyImporter {
		t.Fatalf("Name() = %q", got)
	}
	var found int
	for _, stat := range bondImporters {
		if stat.Name() == bondInstrumentDailyImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("%s in registry %d times, want 1", bondInstrumentDailyImporter, found)
	}
}

func TestParseBondFXXMLAndPublishedAt(t *testing.T) {
	xmlText := `<?xml version="1.0" encoding="windows-1251"?>
<ValCurs Date="15.12.2026" name="Foreign Currency Market">
<Valute ID="R01235"><NumCode>840</NumCode><CharCode>USD</CharCode><Nominal>1</Nominal><Name>Доллар США</Name><Value>78,1234</Value></Valute>
<Valute ID="R01375"><NumCode>156</NumCode><CharCode>CNY</CharCode><Nominal>10</Nominal><Name>Китайский юань</Name><Value>110,5000</Value></Valute>
</ValCurs>`
	body, err := charmap.Windows1251.NewEncoder().Bytes([]byte(xmlText))
	if err != nil {
		t.Fatal(err)
	}
	observed := time.Date(2026, 12, 15, 20, 17, 0, 0, time.UTC)
	source := "https://www.cbr.ru/scripts/XML_daily.asp"
	rows, hash, err := parseBondFXXML(body, source, observed)
	if err != nil {
		t.Fatal(err)
	}
	wantHash := sha256.Sum256(body)
	if hash != hex.EncodeToString(wantHash[:]) {
		t.Fatalf("source hash = %s, want %s", hash, hex.EncodeToString(wantHash[:]))
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	if rows[0].Currency != "CNY" || rows[0].Nominal != 10 || !almostEqual(rows[0].Rate, 11.05, 1e-9) {
		t.Fatalf("CNY row = %+v (rate in RUB per unit expected)", rows[0])
	}
	if rows[1].Currency != "USD" || rows[1].Nominal != 1 || !almostEqual(rows[1].Rate, 78.1234, 1e-9) {
		t.Fatalf("USD row = %+v", rows[1])
	}
	for _, row := range rows {
		if !row.EffectiveFrom.Equal(date(2026, time.December, 15)) {
			t.Fatalf("effective_from = %s", row.EffectiveFrom)
		}
		if !row.ObservedAt.Equal(observed) || !row.PublishedAt.Equal(observed) {
			t.Fatalf("published_at must equal first observed_at: %s/%s", row.ObservedAt, row.PublishedAt)
		}
		if row.Source != source || row.SourceHash != hash {
			t.Fatalf("provenance = %q %q", row.Source, row.SourceHash)
		}
	}

	for name, bodyText := range map[string]string{
		"html-root":   `<html><body>blocked</body></html>`,
		"empty":       `<ValCurs Date="15.12.2026"></ValCurs>`,
		"bad-date":    `<ValCurs Date="2026-12-15"><Valute><CharCode>USD</CharCode><Nominal>1</Nominal><Value>1</Value></Valute></ValCurs>`,
		"zero-nom":    `<ValCurs Date="15.12.2026"><Valute><CharCode>USD</CharCode><Nominal>0</Nominal><Value>1</Value></Valute></ValCurs>`,
		"bad-value":   `<ValCurs Date="15.12.2026"><Valute><CharCode>USD</CharCode><Nominal>1</Nominal><Value>bad</Value></Valute></ValCurs>`,
		"empty-char":  `<ValCurs Date="15.12.2026"><Valute><CharCode></CharCode><Nominal>1</Nominal><Value>1</Value></Valute></ValCurs>`,
		"dup-char":    `<ValCurs Date="15.12.2026"><Valute><CharCode>USD</CharCode><Nominal>1</Nominal><Value>1</Value></Valute><Valute><CharCode>USD</CharCode><Nominal>1</Nominal><Value>2</Value></Valute></ValCurs>`,
		"nonpositive": `<ValCurs Date="15.12.2026"><Valute><CharCode>USD</CharCode><Nominal>1</Nominal><Value>-1</Value></Valute></ValCurs>`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := parseBondFXXML([]byte(bodyText), source, observed); err == nil {
				t.Fatal("expected parse error")
			}
		})
	}
}

func TestSelectFXRatePublishedAtLookAhead(t *testing.T) {
	day := date(2026, time.December, 10)
	dayStart := time.Date(2026, 12, 10, 7, 0, 0, 0, time.UTC)
	old := bondFXSnapshotRow{
		Currency: "USD", Nominal: 1, Rate: 80, EffectiveFrom: date(2026, time.December, 1),
		ObservedAt:  time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC),
		PublishedAt: time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC),
		Source:      "https://www.cbr.ru/scripts/XML_daily.asp", SourceHash: strings.Repeat("1", 64),
	}
	newAfterStart := bondFXSnapshotRow{
		Currency: "USD", Nominal: 1, Rate: 100, EffectiveFrom: date(2026, time.December, 10),
		ObservedAt:  time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC),
		PublishedAt: time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC),
		Source:      "https://www.cbr.ru/scripts/XML_daily.asp", SourceHash: strings.Repeat("2", 64),
	}
	futureEffective := bondFXSnapshotRow{
		Currency: "USD", Nominal: 1, Rate: 90, EffectiveFrom: date(2026, time.December, 11),
		ObservedAt:  time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC),
		PublishedAt: time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC),
		Source:      "https://www.cbr.ru/scripts/XML_daily.asp", SourceHash: strings.Repeat("3", 64),
	}
	got, ok := selectFXRate([]bondFXSnapshotRow{old, newAfterStart, futureEffective}, "USD", day, dayStart)
	if !ok || !almostEqual(got.Rate, 80, 1e-9) || got.SourceHash != old.SourceHash {
		t.Fatalf("published after trading day start must be unusable; got %+v ok=%v", got, ok)
	}
	nextStart := time.Date(2026, 12, 11, 7, 0, 0, 0, time.UTC)
	got, ok = selectFXRate([]bondFXSnapshotRow{old, newAfterStart, futureEffective}, "USD", date(2026, time.December, 11), nextStart)
	if !ok || !almostEqual(got.Rate, 90, 1e-9) {
		t.Fatalf("next day should use latest eligible effective rate 90, got %+v ok=%v", got, ok)
	}
	// Нет ни одной версии, опубликованной до начала дня — missing, не fallback по effective_from.
	if _, ok := selectFXRate([]bondFXSnapshotRow{newAfterStart}, "USD", day, dayStart); ok {
		t.Fatal("missing eligible FX must not fall back to effective date")
	}
	if _, ok := selectFXRate([]bondFXSnapshotRow{old}, "EUR", day, dayStart); ok {
		t.Fatal("missing currency must not resolve")
	}
}

func TestBondFXSnapshotImporterNoOpAndFetch(t *testing.T) {
	xmlText := `<?xml version="1.0" encoding="windows-1251"?>
<ValCurs Date="15.12.2026"><Valute><CharCode>USD</CharCode><Nominal>1</Nominal><Value>78,1234</Value></Valute></ValCurs>`
	body, err := charmap.Windows1251.NewEncoder().Bytes([]byte(xmlText))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}))
	defer server.Close()
	oldURL := bondFXSourceURL
	bondFXSourceURL = server.URL
	defer func() { bondFXSourceURL = oldURL }()

	fixed := time.Date(2026, 12, 15, 20, 17, 0, 0, time.UTC)

	// Новый hash: пишем observed_at=published_at, source/hash.
	connNew := &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			if strings.Contains(query, "source_hash") {
				return &bondTestRow{values: []any{uint64(0)}}
			}
			return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
		},
		batch: &bondTestBatch{},
	}
	imp := &bondFXSnapshot{now: func() time.Time { return fixed }}
	got, err := imp.Import(context.Background(), connNew)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1 || len(connNew.batch.rows) != 1 {
		t.Fatalf("insert rows = %d batch = %d, want 1", got, len(connNew.batch.rows))
	}
	row := connNew.batch.rows[0]
	if len(row) != 8 {
		t.Fatalf("appended columns = %d, want 8", len(row))
	}
	if pub, ok := row[5].(time.Time); !ok || !pub.Equal(fixed) {
		t.Fatalf("published_at = %#v, want %s", row[5], fixed)
	}
	wantHash := sha256.Sum256(body)
	if row[7] != hex.EncodeToString(wantHash[:]) {
		t.Fatalf("source_hash = %#v", row[7])
	}

	// Тот же hash: no-op, первое observation не сдвигается.
	connNoop := &bondTestConn{
		queryRowFn: func(query string, args ...any) driver.Row {
			if strings.Contains(query, "source_hash") {
				return &bondTestRow{values: []any{uint64(1)}}
			}
			return &bondTestRow{err: fmt.Errorf("unexpected QueryRow: %s", query)}
		},
	}
	imp2 := &bondFXSnapshot{now: func() time.Time { return fixed.Add(time.Hour) }}
	got, err = imp2.Import(context.Background(), connNoop)
	if err != nil {
		t.Fatal(err)
	}
	if got != 0 || len(connNoop.prepareQueries) != 0 {
		t.Fatalf("unchanged FX hash must be no-op: rows=%d prepares=%d", got, len(connNoop.prepareQueries))
	}
}

func TestBondFXSnapshotRegisteredOnce(t *testing.T) {
	if got := (&bondFXSnapshot{}).Name(); got != bondFXSnapshotImporter {
		t.Fatalf("Name() = %q", got)
	}
	var found int
	for _, stat := range bondImporters {
		if stat.Name() == bondFXSnapshotImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("%s in registry %d times, want 1", bondFXSnapshotImporter, found)
	}
}
