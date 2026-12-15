package bonds

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	bondInstrumentDailyImporter = "bond_instrument_daily"
	bondInstrumentDailyTable    = "bond_instrument_daily"
	bondInstrumentDailyInsert   = "INSERT INTO " + bondInstrumentDailyTable

	instrumentStatusActive  = "active"
	instrumentStatusMatured = "matured"
	instrumentStatusUnknown = "unknown"
	instrumentSourceTransaq = "transaq_catalog"

	bondFXSnapshotImporter = "bond_fx_snapshot"
	bondFXSnapshotTable    = "bond_fx_snapshot"
	bondFXSnapshotInsert   = "INSERT INTO " + bondFXSnapshotTable
	bondFXSourceDefaultURL = "https://www.cbr.ru/scripts/XML_daily.asp"
)

var bondFXSourceURL = bondFXSourceDefaultURL

const bondInstrumentDailyDdl = `CREATE TABLE IF NOT EXISTS %s (
    date Date,
    board LowCardinality(String),
    sec_code LowCardinality(String),
    lotsize Nullable(UInt32),
    facevalue Nullable(Float64),
    currency LowCardinality(String),
    minstep Nullable(Float64),
    decimals Nullable(UInt8),
    status LowCardinality(String),
    source String,
    source_hash String,
    observed_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(observed_at)
ORDER BY (date, board, sec_code, observed_at, source_hash)`

const bondFXSnapshotDdl = `CREATE TABLE IF NOT EXISTS %s (
    currency LowCardinality(String),
    nominal UInt32,
    rate Float64,
    effective_from Date,
    observed_at DateTime64(3, 'UTC'),
    published_at DateTime64(3, 'UTC'),
    source String,
    source_hash String
) ENGINE = ReplacingMergeTree(published_at)
ORDER BY (currency, effective_from, source_hash, observed_at)`

const (
	readInstrumentDailyUniverseQuery = `SELECT seccode, board,
       max(lotsize) AS lotsize,
       max(decimals) AS decimals,
       max(toFloat64(minstep)) AS minstep,
       anyIf(currency, currency != '') AS currency
FROM transaq_securities FINAL
WHERE board IN ('TQCB', 'TQOB', 'TQOY') AND sectype = 'BOND'
GROUP BY seccode, board`

	readInstrumentDailyFacesQuery = `SELECT sec_code,
       max(toFloat64(facevalue)) AS facevalue,
       max(mat_date) AS mat_date
FROM transaq_securities_info FINAL
GROUP BY sec_code`
)

type bondInstrumentDailyRow struct {
	Date       time.Time
	Board      string
	SecCode    string
	Lotsize    *uint32
	Facevalue  *float64
	Currency   string
	Minstep    *float64
	Decimals   *uint8
	Status     string
	Source     string
	SourceHash string
	ObservedAt time.Time
}

type instrumentCatalogRow struct {
	Board     string
	SecCode   string
	Lotsize   *uint32
	Facevalue *float64
	Currency  string
	Minstep   *float64
	Decimals  *uint8
	Status    string
}

type bondInstrumentDaily struct {
	now func() time.Time
}

func (s *bondInstrumentDaily) Name() string { return bondInstrumentDailyImporter }

func (s *bondInstrumentDaily) nowTime() time.Time {
	if s != nil && s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func (s *bondInstrumentDaily) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondInstrumentDailyDdl, bondInstrumentDailyTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondInstrumentDailyTable, err)
	}
	now := s.nowTime()
	snapDate := dateOnly(now.In(moscowLocation))
	exists, err := transaqTableExists(ctx, conn, "transaq_securities")
	if err != nil {
		return 0, err
	}
	if !exists {
		log.Warnf("%s: transaq_securities нет — снимок справочника не создаётся", bondInstrumentDailyTable)
		return 0, nil
	}
	catalog, err := readInstrumentCatalog(ctx, conn, snapDate)
	if err != nil {
		return 0, err
	}
	if len(catalog) == 0 {
		log.Warnf("%s: в transaq_securities нет активных облигаций TQCB/TQOB/TQOY — no-op", bondInstrumentDailyTable)
		return 0, nil
	}
	rows := buildInstrumentDailyRows(snapDate, now, catalog)
	if len(rows) == 0 {
		return 0, nil
	}
	sourceHash := rows[0].SourceHash
	known, err := instrumentVersionExists(ctx, conn, sourceHash, snapDate)
	if err != nil {
		return 0, err
	}
	if known {
		log.Infof("%s: source_hash=%s date=%s уже наблюдён — no-op (observed_at не сдвигается)",
			bondInstrumentDailyTable, sourceHash, snapDate.Format(dateLayout))
		return 0, nil
	}
	batch, err := conn.PrepareBatch(ctx, bondInstrumentDailyInsert)
	if err != nil {
		return 0, fmt.Errorf("%s: prepare batch: %w", bondInstrumentDailyTable, err)
	}
	for _, row := range rows {
		if err = batch.Append(
			row.Date,
			row.Board,
			row.SecCode,
			nullableUint32Ptr(row.Lotsize),
			nullableFloatPtr(row.Facevalue),
			row.Currency,
			nullableFloatPtr(row.Minstep),
			nullableUint8Ptr(row.Decimals),
			row.Status,
			row.Source,
			row.SourceHash,
			row.ObservedAt,
		); err != nil {
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: append %s/%s: %w", bondInstrumentDailyTable, row.Board, row.SecCode, err)
		}
		count++
	}
	if err = batch.Send(); err != nil {
		return 0, fmt.Errorf("%s: send batch: %w", bondInstrumentDailyTable, err)
	}
	log.Infof("%s: rows=%d, source_hash=%s, observed_at=%s", bondInstrumentDailyTable, count, sourceHash, now.Format(time.RFC3339Nano))
	return count, nil
}

func readInstrumentCatalog(ctx context.Context, conn driver.Conn, snapDate time.Time) ([]instrumentCatalogRow, error) {
	rows, err := conn.Query(ctx, readInstrumentDailyUniverseQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_securities: %w", bondInstrumentDailyTable, err)
	}
	defer func() { _ = rows.Close() }()
	type universeEntry struct {
		board    string
		lotsize  uint32
		decimals uint8
		minstep  float64
		currency string
	}
	universe := map[string]universeEntry{}
	for rows.Next() {
		var seccode, board, currency string
		var lotsize uint32
		var decimals uint8
		var minstep float64
		if err = rows.Scan(&seccode, &board, &lotsize, &decimals, &minstep, &currency); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_securities: %w", bondInstrumentDailyTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" {
			continue
		}
		universe[board+"|"+code] = universeEntry{board: board, lotsize: lotsize, decimals: decimals, minstep: minstep, currency: currency}
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_securities rows: %w", bondInstrumentDailyTable, err)
	}
	faces := map[string]float64{}
	matDates := map[string]time.Time{}
	facesExist, err := transaqTableExists(ctx, conn, "transaq_securities_info")
	if err != nil {
		return nil, err
	}
	if facesExist {
		faceRows, err := conn.Query(ctx, readInstrumentDailyFacesQuery)
		if err != nil {
			return nil, fmt.Errorf("%s: read transaq_securities_info: %w", bondInstrumentDailyTable, err)
		}
		defer func() { _ = faceRows.Close() }()
		for faceRows.Next() {
			var seccode string
			var face float64
			var mat time.Time
			if err = faceRows.Scan(&seccode, &face, &mat); err != nil {
				return nil, fmt.Errorf("%s: scan transaq_securities_info: %w", bondInstrumentDailyTable, err)
			}
			code := cleanFixedString(seccode)
			if code == "" {
				continue
			}
			if face > 0 {
				faces[code] = face
			}
			if !mat.IsZero() {
				matDates[code] = mat
			}
		}
		if err = faceRows.Err(); err != nil {
			return nil, fmt.Errorf("%s: transaq_securities_info rows: %w", bondInstrumentDailyTable, err)
		}
	}
	keys := make([]string, 0, len(universe))
	for key := range universe {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	catalog := make([]instrumentCatalogRow, 0, len(keys))
	for _, key := range keys {
		entry := universe[key]
		code := key[strings.IndexByte(key, '|')+1:]
		row := instrumentCatalogRow{
			Board: entry.board, SecCode: code, Currency: entry.currency,
			Status: instrumentStatusActive,
		}
		if entry.lotsize > 0 {
			row.Lotsize = &entry.lotsize
		}
		if entry.minstep > 0 {
			row.Minstep = &entry.minstep
		}
		dec := entry.decimals
		row.Decimals = &dec
		if face, ok := faces[code]; ok {
			row.Facevalue = &face
		}
		if mat, hasMat := matDates[code]; hasMat && !mat.IsZero() && dateOnly(mat).Before(dateOnly(snapDate)) {
			row.Status = instrumentStatusMatured
		}
		catalog = append(catalog, row)
	}
	return catalog, nil
}

func buildInstrumentDailyRows(snapDate, observedAt time.Time, catalog []instrumentCatalogRow) []bondInstrumentDailyRow {
	rows := make([]bondInstrumentDailyRow, 0, len(catalog))
	for _, item := range catalog {
		board := strings.ToUpper(strings.TrimSpace(item.Board))
		code := strings.TrimSpace(item.SecCode)
		if board == "" || code == "" {
			continue
		}
		status := strings.ToLower(strings.TrimSpace(item.Status))
		if status == "" {
			status = instrumentStatusUnknown
		}
		row := bondInstrumentDailyRow{
			Date:       dateOnly(snapDate),
			Board:      board,
			SecCode:    code,
			Currency:   transaqCurrency(item.Currency),
			Status:     status,
			Source:     instrumentSourceTransaq,
			ObservedAt: observedAt.UTC(),
		}
		if item.Lotsize != nil && *item.Lotsize > 0 {
			v := *item.Lotsize
			row.Lotsize = &v
		}
		if item.Facevalue != nil && *item.Facevalue > 0 {
			v := *item.Facevalue
			row.Facevalue = &v
		}
		if item.Minstep != nil && *item.Minstep > 0 {
			v := *item.Minstep
			row.Minstep = &v
		}
		if item.Decimals != nil {
			v := *item.Decimals
			row.Decimals = &v
		}
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Board != rows[j].Board {
			return rows[i].Board < rows[j].Board
		}
		return rows[i].SecCode < rows[j].SecCode
	})
	hash := instrumentSnapshotHash(rows)
	for i := range rows {
		rows[i].SourceHash = hash
	}
	return rows
}

func instrumentSnapshotHash(rows []bondInstrumentDailyRow) string {
	h := sha256.New()
	for _, row := range rows {
		_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%s|%s|%s|%s|%s\n",
			row.Board, row.SecCode, formatOptionalUint32(row.Lotsize), formatOptionalFloat(row.Facevalue),
			row.Currency, formatOptionalFloat(row.Minstep), formatOptionalUint8(row.Decimals),
			row.Status, row.Source)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func formatOptionalUint32(v *uint32) string {
	if v == nil {
		return "null"
	}
	return strconv.FormatUint(uint64(*v), 10)
}

func formatOptionalUint8(v *uint8) string {
	if v == nil {
		return "null"
	}
	return strconv.FormatUint(uint64(*v), 10)
}

func formatOptionalFloat(v *float64) string {
	if v == nil {
		return "null"
	}
	return strconv.FormatFloat(*v, 'g', -1, 64)
}

func instrumentVersionExists(ctx context.Context, conn driver.Conn, sourceHash string, snapDate time.Time) (bool, error) {
	var count uint64
	if err := conn.QueryRow(ctx,
		"SELECT count() FROM "+bondInstrumentDailyTable+" FINAL WHERE source_hash = ? AND date = ?",
		sourceHash, dateOnly(snapDate)).Scan(&count); err != nil {
		return false, fmt.Errorf("%s: check source_hash/date: %w", bondInstrumentDailyTable, err)
	}
	return count > 0, nil
}

func selectInstrumentVersion(rows []bondInstrumentDailyRow, board, secCode string, day, cutoff time.Time) (bondInstrumentDailyRow, bool) {
	dayDate := dateOnly(day)
	var best bondInstrumentDailyRow
	found := false
	for _, row := range rows {
		if row.Board != board || row.SecCode != secCode {
			continue
		}
		if dateOnly(row.Date).After(dayDate) || row.ObservedAt.After(cutoff) {
			continue
		}
		if !found || instrumentVersionAfter(row, best) {
			best = row
			found = true
		}
	}
	return best, found
}

func instrumentVersionAfter(a, b bondInstrumentDailyRow) bool {
	if !a.ObservedAt.Equal(b.ObservedAt) {
		return a.ObservedAt.After(b.ObservedAt)
	}
	if !a.Date.Equal(b.Date) {
		return a.Date.After(b.Date)
	}
	return a.SourceHash > b.SourceHash
}

func nullableUint8Ptr(value *uint8) any {
	if value == nil {
		return nil
	}
	return *value
}

// --- FX snapshot (prospective CBR XML_daily) ---

type bondFXSnapshotRow struct {
	Currency      string
	Nominal       uint32
	Rate          float64
	EffectiveFrom time.Time
	ObservedAt    time.Time
	PublishedAt   time.Time
	Source        string
	SourceHash    string
}

type bondCBRValCurs struct {
	XMLName xml.Name `xml:"ValCurs"`
	Date    string   `xml:"Date,attr"`
	Valutes []struct {
		CharCode string `xml:"CharCode"`
		Nominal  string `xml:"Nominal"`
		Value    string `xml:"Value"`
	} `xml:"Valute"`
}

type bondFXSnapshot struct {
	now func() time.Time
}

func (s *bondFXSnapshot) Name() string { return bondFXSnapshotImporter }

func (s *bondFXSnapshot) nowTime() time.Time {
	if s != nil && s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func parseBondFXXML(body []byte, source string, observedAt time.Time) ([]bondFXSnapshotRow, string, error) {
	if observedAt.IsZero() {
		return nil, "", fmt.Errorf("%s: zero observed_at", bondFXSnapshotTable)
	}
	if len(body) == 0 {
		return nil, "", fmt.Errorf("%s: empty XML", bondFXSnapshotTable)
	}
	hashSum := sha256.Sum256(body)
	hash := hex.EncodeToString(hashSum[:])
	var doc bondCBRValCurs
	if err := util.ParseXML(body, &doc); err != nil {
		return nil, "", fmt.Errorf("%s: parse XML_daily: %w", bondFXSnapshotTable, err)
	}
	effective, err := time.Parse("02.01.2006", strings.TrimSpace(doc.Date))
	if err != nil {
		return nil, "", fmt.Errorf("%s: ValCurs Date: %w", bondFXSnapshotTable, err)
	}
	if len(doc.Valutes) == 0 {
		return nil, "", fmt.Errorf("%s: ValCurs has no Valute rows", bondFXSnapshotTable)
	}
	observedAt = observedAt.UTC()
	seen := map[string]bool{}
	rows := make([]bondFXSnapshotRow, 0, len(doc.Valutes))
	for i, item := range doc.Valutes {
		currency := strings.ToUpper(strings.TrimSpace(item.CharCode))
		if currency == "" || len(currency) != 3 {
			return nil, "", fmt.Errorf("%s: Valute %d invalid CharCode %q", bondFXSnapshotTable, i, item.CharCode)
		}
		if seen[currency] {
			return nil, "", fmt.Errorf("%s: duplicate currency %s", bondFXSnapshotTable, currency)
		}
		seen[currency] = true
		nominal, err := strconv.ParseUint(strings.TrimSpace(item.Nominal), 10, 32)
		if err != nil || nominal == 0 {
			return nil, "", fmt.Errorf("%s: %s invalid Nominal %q", bondFXSnapshotTable, currency, item.Nominal)
		}
		raw := strings.TrimSpace(item.Value)
		raw = strings.ReplaceAll(raw, " ", "")
		raw = strings.ReplaceAll(raw, "\u00a0", "")
		raw = strings.ReplaceAll(raw, ",", ".")
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
			return nil, "", fmt.Errorf("%s: %s invalid Value %q", bondFXSnapshotTable, currency, item.Value)
		}
		rate := value / float64(nominal)
		rows = append(rows, bondFXSnapshotRow{
			Currency: currency, Nominal: uint32(nominal), Rate: rate,
			EffectiveFrom: dateOnly(effective), ObservedAt: observedAt,
			PublishedAt: observedAt, Source: source, SourceHash: hash,
		})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Currency < rows[j].Currency })
	return rows, hash, nil
}

func (s *bondFXSnapshot) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondFXSnapshotDdl, bondFXSnapshotTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondFXSnapshotTable, err)
	}
	observedAt := s.nowTime()
	body, err := util.GetFileBytesChecked(bondFXSourceURL)
	if err != nil {
		return 0, fmt.Errorf("%s: fetch CBR XML_daily: %w", bondFXSnapshotTable, err)
	}
	rows, hash, err := parseBondFXXML(body, bondFXSourceURL, observedAt)
	if err != nil {
		return 0, err
	}
	var known uint64
	if err = conn.QueryRow(ctx,
		"SELECT count() FROM "+bondFXSnapshotTable+" FINAL WHERE source_hash = ?", hash).Scan(&known); err != nil {
		return 0, fmt.Errorf("%s: check source_hash: %w", bondFXSnapshotTable, err)
	}
	if known > 0 {
		log.Infof("%s: source_hash=%s уже наблюдён — no-op (первое observed_at/published_at не сдвигается)", bondFXSnapshotTable, hash)
		return 0, nil
	}
	batch, err := conn.PrepareBatch(ctx, bondFXSnapshotInsert)
	if err != nil {
		return 0, fmt.Errorf("%s: prepare batch: %w", bondFXSnapshotTable, err)
	}
	for _, row := range rows {
		if err = batch.Append(
			row.Currency, row.Nominal, row.Rate, row.EffectiveFrom,
			row.ObservedAt, row.PublishedAt, row.Source, row.SourceHash,
		); err != nil {
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: append %s: %w", bondFXSnapshotTable, row.Currency, err)
		}
		count++
	}
	if err = batch.Send(); err != nil {
		return 0, fmt.Errorf("%s: send batch: %w", bondFXSnapshotTable, err)
	}
	log.Infof("%s: rows=%d, effective_from=%s, published_at=%s, source_hash=%s",
		bondFXSnapshotTable, count, rows[0].EffectiveFrom.Format(dateLayout), observedAt.Format(time.RFC3339Nano), hash)
	return count, nil
}

func selectFXRate(rows []bondFXSnapshotRow, currency string, day, cutoff time.Time) (bondFXSnapshotRow, bool) {
	currency = transaqCurrency(currency)
	if currency == "" {
		return bondFXSnapshotRow{}, false
	}
	dayDate := dateOnly(day)
	var best bondFXSnapshotRow
	found := false
	for _, row := range rows {
		if transaqCurrency(row.Currency) != currency {
			continue
		}
		if dateOnly(row.EffectiveFrom).After(dayDate) {
			continue
		}
		if row.PublishedAt.IsZero() || row.PublishedAt.After(cutoff) {
			continue
		}
		if !found || fxVersionAfter(row, best) {
			best = row
			found = true
		}
	}
	return best, found
}

func fxVersionAfter(a, b bondFXSnapshotRow) bool {
	if !a.EffectiveFrom.Equal(b.EffectiveFrom) {
		return a.EffectiveFrom.After(b.EffectiveFrom)
	}
	if !a.PublishedAt.Equal(b.PublishedAt) {
		return a.PublishedAt.After(b.PublishedAt)
	}
	if !a.ObservedAt.Equal(b.ObservedAt) {
		return a.ObservedAt.After(b.ObservedAt)
	}
	return a.SourceHash > b.SourceHash
}
