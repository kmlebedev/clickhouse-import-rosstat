package bonds

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	bondCouponProjectionTable  = "bond_coupon_projection"
	bondCouponProjectionInsert = "INSERT INTO " + bondCouponProjectionTable
)

const bondCouponProjectionDdl = `CREATE TABLE IF NOT EXISTS %s (
    date Date,
    secid LowCardinality(String),
    cashflow_date Date,
    period_start Nullable(Date),
    period_end Date,
    face_value Float64,
    base_index LowCardinality(String),
    lag_mode LowCardinality(String),
    index_window LowCardinality(String),
    accrual LowCardinality(String),
    path_conflict UInt8,
    spread_pp Nullable(Float64),
    index_avg_pct Nullable(Float64),
    projected_rate_pct Nullable(Float64),
    projected_amount Nullable(Float64),
    history_periods UInt8,
    fit_error_pp Nullable(Float64),
    status LowCardinality(String),
    method LowCardinality(String),
    forecast_release_date Nullable(Date),
    current_key_rate Nullable(Float64),
    next_meeting_date Nullable(Date),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (date, secid, cashflow_date)`

// bondCouponProjectionMigrations — колонки пункта 1.15 для таблиц, созданных до него.
var bondCouponProjectionMigrations = []string{
	"ALTER TABLE " + bondCouponProjectionTable + " ADD COLUMN IF NOT EXISTS index_window LowCardinality(String) AFTER lag_mode",
	"ALTER TABLE " + bondCouponProjectionTable + " ADD COLUMN IF NOT EXISTS accrual LowCardinality(String) AFTER index_window",
	"ALTER TABLE " + bondCouponProjectionTable + " ADD COLUMN IF NOT EXISTS path_conflict UInt8 AFTER accrual",
}

type bondCouponProjection struct{}

func (s *bondCouponProjection) Name() string { return bondCouponProjectionTable }

// Import строит траекторию индексов (Go) в bond_index_path и считает будущие купоны флоатеров
// одним INSERT … SELECT (couponProjectionInsertQuery) за текущую дату МСК.
func (s *bondCouponProjection) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondCouponProjectionDdl, bondCouponProjectionTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondCouponProjectionTable, err)
	}
	for _, migration := range bondCouponProjectionMigrations {
		if err = conn.Exec(ctx, migration); err != nil {
			return 0, fmt.Errorf("%s: migrate: %w", bondCouponProjectionTable, err)
		}
	}
	now := time.Now().In(moscowLocation)
	calcDate := dateOnly(now)
	updatedAt := now

	bonds, err := readProjectionBonds(ctx, conn)
	if err != nil {
		return 0, fmt.Errorf("%s: read cashflow calendar: %w", bondCouponProjectionTable, err)
	}
	if len(bonds) == 0 {
		log.Warnf("%s: v_bond_cashflow_calendar без флоатеров — прогнать moex_bond_cashflows; no-op", bondCouponProjectionTable)
		return 0, s.publish(ctx, conn)
	}
	path, err := buildIndexPathFromDB(ctx, conn, calcDate)
	if err != nil {
		return 0, fmt.Errorf("%s: build index path: %w", bondCouponProjectionTable, err)
	}
	pathDays, err := writeIndexPath(ctx, conn, path, updatedAt)
	if err != nil {
		return 0, err
	}
	if path.ForecastRelease.IsZero() {
		log.Warnf("%s: нет доступного выпуска v_cbr_mt_forecast key_rate_avg на %s — проекции не строятся (no_forecast)",
			bondCouponProjectionTable, calcDate.Format(dateLayout))
	}
	if err = conn.Exec(ctx, couponProjectionInsertQuery(couponProjectionQueryMeta{
		CalcDate: calcDate, UpdatedAt: updatedAt, CurrentKeyRate: path.CurrentKeyRate, NextMeeting: path.NextMeeting,
	})); err != nil {
		return 0, fmt.Errorf("%s: projection SQL: %w", bondCouponProjectionTable, err)
	}
	statuses, count, err := readProjectionStatuses(ctx, conn, calcDate)
	if err != nil {
		return 0, fmt.Errorf("%s: read statuses: %w", bondCouponProjectionTable, err)
	}
	futuresUsed, conflictYears := indexPathSummary(path)
	log.Infof("%s: bonds=%d, rows=%d, statuses=%v, path_days=%d, futures_used=%d, conflict_years=%v, forecast_release=%s, next_meeting=%s",
		bondCouponProjectionTable, len(bonds), count, statuses, pathDays, futuresUsed, conflictYears,
		formatOptionalDate(path.ForecastRelease), formatOptionalDate(path.NextMeeting))
	if err = s.publish(ctx, conn); err != nil {
		return count, err
	}
	return count, nil
}

func readProjectionStatuses(ctx context.Context, conn driver.Conn, calcDate time.Time) (map[string]uint64, int64, error) {
	rows, err := conn.Query(ctx, `SELECT status, count() FROM `+bondCouponProjectionTable+` FINAL
WHERE date = ? GROUP BY status`, dateOnly(calcDate))
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	statuses := make(map[string]uint64)
	var total int64
	for rows.Next() {
		var status string
		var n uint64
		if err = rows.Scan(&status, &n); err != nil {
			return nil, 0, err
		}
		statuses[status] = n
		total += int64(n)
	}
	return statuses, total, rows.Err()
}

// indexPathSummary — число ступеней фьючерсов в траектории и годы с path_conflict (для лога).
func indexPathSummary(p *indexPath) (int, []int) {
	futures := 0
	years := make([]int, 0)
	seenYear := make(map[int]bool)
	for i, d := range p.Days {
		if d.Source == indexPathSourceFutures && (i == 0 || p.Days[i-1].Source != indexPathSourceFutures ||
			p.Days[i-1].KeyRate != d.KeyRate) {
			futures++
		}
		if d.PathConflict && !seenYear[d.Day.Year()] {
			seenYear[d.Day.Year()] = true
			years = append(years, d.Day.Year())
		}
	}
	return futures, years
}

func formatOptionalDate(t time.Time) string {
	if t.IsZero() {
		return "нет"
	}
	return t.Format(dateLayout)
}

func (s *bondCouponProjection) publish(ctx context.Context, conn driver.Conn) error {
	if err := util.UpsertSeriesCatalog(ctx, conn, bondCouponProjectionSeriesMeta()); err != nil {
		return fmt.Errorf("%s: series catalog: %w", bondCouponProjectionTable, err)
	}
	created, err := util.CreateView(ctx, conn, vBondCouponProjection)
	if err != nil {
		return fmt.Errorf("%s: view %s: %w", bondCouponProjectionTable, vBondCouponProjection.Name, err)
	}
	if !created {
		return fmt.Errorf("%s: view %s was not created", bondCouponProjectionTable, vBondCouponProjection.Name)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(bondIndexPathDdl, bondIndexPathTable)); err != nil {
		return fmt.Errorf("%s: create table: %w", bondIndexPathTable, err)
	}
	return publishIndexPath(ctx, conn)
}

func readProjectionBonds(ctx context.Context, conn driver.Conn) ([]projectionBond, error) {
	rows, err := conn.Query(ctx, `SELECT secid, face_value, coupon_details, coupon_percent,
       kind, date, period_start, amount
FROM v_bond_cashflow_calendar
WHERE coupon_type = 'floating'
ORDER BY secid, date, kind, period_start`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	bySecID := make(map[string]int)
	result := make([]projectionBond, 0)
	for rows.Next() {
		var secID, couponDetails, kind string
		var faceValue float64
		var couponPercent *float64
		var cashflowDate time.Time
		var periodStart *time.Time
		var amount *float64
		if err = rows.Scan(&secID, &faceValue, &couponDetails, &couponPercent,
			&kind, &cashflowDate, &periodStart, &amount); err != nil {
			return nil, err
		}
		idx, ok := bySecID[secID]
		if !ok {
			idx = len(result)
			bySecID[secID] = idx
			result = append(result, projectionBond{
				SecID: secID, FaceValue: faceValue,
				CouponDetails: couponDetails, CouponPercent: couponPercent,
			})
		}
		var start time.Time
		if periodStart != nil {
			start = dateOnly(*periodStart)
		}
		result[idx].Rows = append(result[idx].Rows, cashflowRow{
			SecID: secID, Kind: kind, CashflowDate: dateOnly(cashflowDate),
			PeriodStart: start, Amount: amount,
		})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func readProjectionMacro(ctx context.Context, conn driver.Conn, calcDate time.Time) (keyRate, ruonia []projectionPoint, err error) {
	rows, err := conn.Query(ctx, `SELECT series, date, value
FROM v_cbr_macro
WHERE series IN ('cbr_key_rate', 'cbr_ruania_ruo') AND date <= ?
ORDER BY date`, calcDate)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var series string
		var day time.Time
		var value float64
		if err = rows.Scan(&series, &day, &value); err != nil {
			return nil, nil, err
		}
		point := projectionPoint{Date: dateOnly(day), Value: value}
		switch series {
		case "cbr_key_rate":
			keyRate = append(keyRate, point)
		case "cbr_ruania_ruo":
			ruonia = append(ruonia, point)
		}
	}
	if err = rows.Err(); err != nil {
		return nil, nil, err
	}
	return keyRate, ruonia, nil
}

func readKeyRateForecastRows(ctx context.Context, conn driver.Conn, calcDate time.Time) ([]keyRateForecastRow, error) {
	rows, err := conn.Query(ctx, `SELECT release_date, meeting_date, year, lo, hi
FROM v_cbr_mt_forecast
WHERE indicator = 'key_rate_avg' AND release_date <= ?
ORDER BY release_date, meeting_date, year`, calcDate)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := make([]keyRateForecastRow, 0)
	for rows.Next() {
		var releaseDate, meetingDate time.Time
		var year uint16
		var lo, hi float64
		if err = rows.Scan(&releaseDate, &meetingDate, &year, &lo, &hi); err != nil {
			return nil, err
		}
		result = append(result, keyRateForecastRow{
			ReleaseDate: dateOnly(releaseDate), MeetingDate: dateOnly(meetingDate),
			Year: int(year), Lo: lo, Hi: hi,
		})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
