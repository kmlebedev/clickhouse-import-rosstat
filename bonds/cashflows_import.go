package bonds

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	moexBondCashflowsTable  = "moex_bond_cashflows"
	moexBondCashflowsInsert = "INSERT INTO " + moexBondCashflowsTable
	scheduleMaxAge          = 7 * 24 * time.Hour
	bondizationWorkers      = 6
)

var moscowLocation = time.FixedZone("MSK", 3*60*60)

const moexBondCashflowsDdl = `CREATE TABLE IF NOT EXISTS %s (
    secid LowCardinality(String),
    isin String,
    board LowCardinality(String),
    list_level LowCardinality(String),
    short_name String,
    sec_name String,
    instrument_type LowCardinality(String),
    currency LowCardinality(String),
    coupon_type LowCardinality(String),
    bond_type LowCardinality(String),
    bond_subtype LowCardinality(String),
    coupon_details LowCardinality(String),
    coupon_percent Nullable(Float64),
    face_value Float64,
    kind LowCardinality(String),
    cashflow_date Date,
    period_start Nullable(Date),
    amount Nullable(Float64),
    amount_rub Nullable(Float64),
    price Nullable(Float64),
    offer_type LowCardinality(String),
    issue_hash String,
    source LowCardinality(String),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (secid, kind, cashflow_date, offer_type)`

// moexBondCashflowsMigrateCouponType догоняет таблицу, созданную до
// ofz-market/1.11: ADD COLUMN IF NOT EXISTS идемпотентен, AFTER currency держит
// порядок колонок как в DDL — от него зависит порядок Append. Старые строки
// получают ” и перезаписываются при следующем запросе графика (версия парсера 6).
const moexBondCashflowsMigrateCouponType = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS coupon_type LowCardinality(String) DEFAULT '' AFTER currency`

// moexBondCashflowsMigrateListLevel догоняет таблицу, созданную до
// ofz-market/1.2 phase 1: AFTER board держит порядок колонок как в DDL — от него
// зависит порядок Append; пустой уровень перезаписывается при следующем прогоне.
const moexBondCashflowsMigrateListLevel = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS list_level LowCardinality(String) DEFAULT '' AFTER board`

// moexBondCashflowsMigrateBondType и bond_subtype догоняют таблицу, созданную
// до ofz-market/1.13: порядок AFTER сохраняет порядок колонок DDL и Append.
// Пустые значения перезаписываются при следующем прогоне (версия парсера 6).
const moexBondCashflowsMigrateBondType = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS bond_type LowCardinality(String) DEFAULT '' AFTER coupon_type`
const moexBondCashflowsMigrateBondSubtype = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS bond_subtype LowCardinality(String) DEFAULT '' AFTER bond_type`

// moexBondCashflowsMigrateCouponDetails и coupon_percent догоняют таблицу,
// созданную до ofz-market/1.14: порядок AFTER сохраняет порядок колонок DDL и
// Append; пустые значения перезаписываются при следующем прогоне (версия парсера 7).
const moexBondCashflowsMigrateCouponDetails = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS coupon_details LowCardinality(String) DEFAULT '' AFTER bond_subtype`
const moexBondCashflowsMigrateCouponPercent = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS coupon_percent Nullable(Float64) AFTER coupon_details`

type moexBondCashflows struct{}

func (s *moexBondCashflows) Name() string { return moexBondCashflowsTable }

func (s *moexBondCashflows) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(moexBondCashflowsDdl, moexBondCashflowsTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", moexBondCashflowsTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(moexBondCashflowsMigrateCouponType, moexBondCashflowsTable)); err != nil {
		return 0, fmt.Errorf("%s: add coupon_type: %w", moexBondCashflowsTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(moexBondCashflowsMigrateListLevel, moexBondCashflowsTable)); err != nil {
		return 0, fmt.Errorf("%s: add list_level: %w", moexBondCashflowsTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(moexBondCashflowsMigrateBondType, moexBondCashflowsTable)); err != nil {
		return 0, fmt.Errorf("%s: add bond_type: %w", moexBondCashflowsTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(moexBondCashflowsMigrateBondSubtype, moexBondCashflowsTable)); err != nil {
		return 0, fmt.Errorf("%s: add bond_subtype: %w", moexBondCashflowsTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(moexBondCashflowsMigrateCouponDetails, moexBondCashflowsTable)); err != nil {
		return 0, fmt.Errorf("%s: add coupon_details: %w", moexBondCashflowsTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(moexBondCashflowsMigrateCouponPercent, moexBondCashflowsTable)); err != nil {
		return 0, fmt.Errorf("%s: add coupon_percent: %w", moexBondCashflowsTable, err)
	}
	now := time.Now().In(moscowLocation)
	today := dateOnly(now)

	var securities []boardSecurity
	var boardErrs []error
	for _, board := range []string{boardTQCB, boardTQOB} {
		found, fetchErr := fetchBoard(ctx, board, today)
		if fetchErr != nil {
			log.Warnf("%s: board %s: %v", moexBondCashflowsTable, board, fetchErr)
			boardErrs = append(boardErrs, fmt.Errorf("%s: %w", board, fetchErr))
			continue
		}
		securities = append(securities, found...)
	}
	if len(securities) == 0 {
		return 0, errors.Join(
			fmt.Errorf("%s: no active bonds in TQCB/TQOB", moexBondCashflowsTable),
			errors.Join(boardErrs...))
	}

	states, err := readScheduleStates(ctx, conn)
	if err != nil {
		return 0, fmt.Errorf("%s: read schedule cache: %w", moexBondCashflowsTable, err)
	}
	toFetch := make([]boardSecurity, 0, len(securities))
	for _, sec := range securities {
		if shouldFetchSchedule(states, sec, now, scheduleMaxAge) {
			toFetch = append(toFetch, sec)
		}
	}
	log.Infof("%s: active=%d, fetch=%d, cached=%d", moexBondCashflowsTable, len(securities), len(toFetch), len(securities)-len(toFetch))

	rows, fetchErrs, noFuture := fetchSchedules(ctx, toFetch, now)
	if len(fetchErrs) > 0 {
		log.Warnf("%s: bondization errors: %d, first: %v", moexBondCashflowsTable, len(fetchErrs), fetchErrs[0])
	}
	log.Infof("%s: parsed rows=%d, no_future=%d, errors=%d", moexBondCashflowsTable, len(rows), noFuture, len(fetchErrs))
	if len(rows) == 0 && len(toFetch) > 0 && len(fetchErrs) == len(toFetch) {
		return 0, errors.Join(
			fmt.Errorf("%s: no bondization loaded (%d requested)", moexBondCashflowsTable, len(toFetch)),
			errors.Join(fetchErrs...))
	}

	if len(rows) > 0 {
		batch, batchErr := conn.PrepareBatch(ctx, moexBondCashflowsInsert)
		if batchErr != nil {
			return 0, fmt.Errorf("%s: prepare batch: %w", moexBondCashflowsTable, batchErr)
		}
		for _, row := range rows {
			if err = batch.Append(
				row.SecID,
				row.Isin,
				row.Board,
				row.ListLevel,
				row.ShortName,
				row.SecName,
				row.InstrumentType,
				row.Currency,
				row.CouponType,
				row.BondType,
				row.BondSubtype,
				row.CouponDetails,
				nullableFloatPtr(row.CouponPercent),
				row.FaceValue,
				row.Kind,
				row.CashflowDate,
				nullableTime(row.PeriodStart),
				nullableFloatPtr(row.Amount),
				nullableFloatPtr(row.AmountRub),
				nullableFloatPtr(row.Price),
				row.OfferType,
				row.IssueHash,
				row.Source,
				row.UpdatedAt,
			); err != nil {
				_ = batch.Abort()
				return 0, fmt.Errorf("%s: append %s %s: %w", moexBondCashflowsTable, row.SecID, row.Kind, err)
			}
			count++
		}
		if err = batch.Send(); err != nil {
			return 0, fmt.Errorf("%s: send batch: %w", moexBondCashflowsTable, err)
		}
	}

	if err = util.UpsertSeriesCatalog(ctx, conn, bondSeriesMeta()); err != nil {
		return count, fmt.Errorf("%s: series catalog: %w", moexBondCashflowsTable, err)
	}
	created, err := util.CreateView(ctx, conn, vBondCashflowCalendar)
	if err != nil {
		return count, fmt.Errorf("%s: view %s: %w", moexBondCashflowsTable, vBondCashflowCalendar.Name, err)
	}
	if !created {
		return count, fmt.Errorf("%s: view %s was not created", moexBondCashflowsTable, vBondCashflowCalendar.Name)
	}
	if len(boardErrs) > 0 {
		log.Errorf("%s: imported %d rows with board errors: %v", moexBondCashflowsTable, count, errors.Join(boardErrs...))
		return count, errors.Join(boardErrs...)
	}
	return count, nil
}

const readScheduleStatesQuery = `SELECT secid,
       argMax(issue_hash, updated_at) AS latest_hash,
       max(updated_at) AS latest_updated_at
FROM moex_bond_cashflows FINAL
GROUP BY secid`

func readScheduleStates(ctx context.Context, conn driver.Conn) (map[string]scheduleState, error) {
	rows, err := conn.Query(ctx, readScheduleStatesQuery)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	states := make(map[string]scheduleState)
	for rows.Next() {
		var secid, hash string
		var updatedAt time.Time
		if err = rows.Scan(&secid, &hash, &updatedAt); err != nil {
			return nil, err
		}
		states[secid] = scheduleState{Hash: hash, UpdatedAt: updatedAt}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return states, nil
}

type bondizationResult struct {
	sec      boardSecurity
	rows     []cashflowRow
	err      error
	noFuture bool
}

func fetchSchedules(ctx context.Context, securities []boardSecurity, updatedAt time.Time) ([]cashflowRow, []error, int) {
	if len(securities) == 0 {
		return nil, nil, 0
	}
	jobs := make(chan boardSecurity)
	results := make(chan bondizationResult)
	var wg sync.WaitGroup
	for i := 0; i < bondizationWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sec := range jobs {
				blocks, err := fetchBondizationRetry(ctx, sec.SecID)
				if err != nil {
					results <- bondizationResult{sec: sec, err: err}
					continue
				}
				rows, err := parseBondization(sec, blocks, sec.IssueHash, updatedAt)
				if err == nil && len(rows) == 0 {
					err = fmt.Errorf("empty bondization schedule")
				}
				results <- bondizationResult{
					sec: sec, rows: rows, err: err,
					noFuture: err == nil && !hasFutureCashflow(rows, updatedAt),
				}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, sec := range securities {
			select {
			case jobs <- sec:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	var rows []cashflowRow
	var errs []error
	noFuture := 0
	for result := range results {
		if result.err != nil {
			log.Warnf("%s: %s: %v", moexBondCashflowsTable, result.sec.SecID, result.err)
			errs = append(errs, fmt.Errorf("%s: %w", result.sec.SecID, result.err))
			continue
		}
		if result.noFuture {
			noFuture++
			log.Warnf("%s: %s: no future cashflows in bondization (maturity %s)",
				moexBondCashflowsTable, result.sec.SecID, result.sec.Maturity.Format(dateLayout))
		}
		rows = append(rows, result.rows...)
	}
	return rows, errs, noFuture
}

func fetchBondizationRetry(ctx context.Context, secid string) (map[string]issBlock, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		blocks, err := fetchBondization(ctx, secid)
		if err == nil {
			return blocks, nil
		}
		lastErr = err
		if attempt == 2 {
			break
		}
		delay := time.Duration(attempt+1) * time.Second
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, lastErr
}

func nullableFloatPtr(value *float64) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value
}
