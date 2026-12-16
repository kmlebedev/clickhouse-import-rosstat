package bonds

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	log "github.com/sirupsen/logrus"

	"github.com/kmlebedev/clickhouse-import-rosstat/util"
)

const (
	ofzTermPremiumTable  = "ofz_term_premium"
	ofzTermPremiumInsert = "INSERT INTO " + ofzTermPremiumTable
)

// ofzTermPremiumDdl — месячные снимки премии за срок КБД (пункт ofz-market/1.16). Ключ — месяц:
// строка незакрытого месяца каждый день заменяется новой. Комментарии колонок — в витрине
// v_ofz_macro_regime; сырая таблица агенту не выдана.
const ofzTermPremiumDdl = `CREATE TABLE IF NOT EXISTS %s (
    month Date,
    date Date,
    tenor UInt8,
    zcyc_yield Nullable(Float64),
    zcyc_date Nullable(Date),
    expected_yield Float64,
    expected_yield_cbr Float64,
    term_premium_pp Nullable(Float64),
    held_share Float64,
    current_key_rate Float64,
    forecast_release_date Date,
    forecast_horizon_year UInt16,
    futures_used UInt16,
    path_conflict UInt8,
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (month, tenor)`

// zcycAsOfQuery — последнее значение КБД по тенорам премии на дату (как есть, свежесть — в Go).
const zcycAsOfQuery = `SELECT tenor, max(date) AS last_date, argMax(yield, date) AS last_yield
FROM cbr_zcyc FINAL
WHERE date <= ? AND tenor IN ('1', '2', '5', '7', '10')
GROUP BY tenor`

func readZcycAsOf(ctx context.Context, conn driver.Conn, calc time.Time) (map[int]zcycPoint, error) {
	rows, err := conn.Query(ctx, zcycAsOfQuery, dateOnly(calc))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[int]zcycPoint)
	for rows.Next() {
		var tenor string
		var day time.Time
		var yield float64
		if err = rows.Scan(&tenor, &day, &yield); err != nil {
			return nil, err
		}
		years, convErr := strconv.Atoi(tenor)
		if convErr != nil {
			continue
		}
		out[years] = zcycPoint{Tenor: years, Date: dateOnly(day), Yield: yield}
	}
	return out, rows.Err()
}

type ofzTermPremium struct{}

func (s *ofzTermPremium) Name() string { return ofzTermPremiumTable }

// Import пересчитывает все месячные снимки с 2024-02: две траектории на дату (с фьючерсами и без)
// и премия к КБД по тенорам 1/2/5/7/10 лет. Пересчёт идемпотентен.
func (s *ofzTermPremium) Import(ctx context.Context, conn driver.Conn) (int64, error) {
	if err := conn.Exec(ctx, fmt.Sprintf(ofzTermPremiumDdl, ofzTermPremiumTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", ofzTermPremiumTable, err)
	}
	now := time.Now().In(moscowLocation)
	var all []termPremiumRow
	skipped := 0
	for _, calc := range termPremiumSnapshotDates(termPremiumStart, dateOnly(now)) {
		rows, err := termPremiumSnapshot(ctx, conn, calc)
		if err != nil {
			return 0, err
		}
		if len(rows) == 0 {
			skipped++
			continue
		}
		all = append(all, rows...)
	}
	count, err := writeTermPremium(ctx, conn, all, now)
	if err != nil {
		return 0, err
	}
	last := "нет"
	for i := len(all) - 1; i >= 0; i-- {
		if all[i].Tenor == 10 && all[i].TermPremium != nil {
			last = fmt.Sprintf("%.2f п.п. на %s", *all[i].TermPremium, all[i].Date.Format(dateLayout))
			break
		}
	}
	log.Infof("%s: snapshots=%d, skipped_without_forecast=%d, rows=%d, last_premium_10y=%s",
		ofzTermPremiumTable, len(all)/len(termPremiumTenors), skipped, count, last)
	return count, s.publish(ctx, conn)
}

// termPremiumSnapshot — строки одного снимка; пусто, если на дату нет выпуска прогноза ЦБ.
func termPremiumSnapshot(ctx context.Context, conn driver.Conn, calc time.Time) ([]termPremiumRow, error) {
	in, err := readIndexPathInputs(ctx, conn, calc)
	if err != nil {
		return nil, fmt.Errorf("%s: %s: %w", ofzTermPremiumTable, calc.Format(dateLayout), err)
	}
	if in.Forecast == nil || len(in.KeyRate) == 0 {
		return nil, nil
	}
	in.End = calc.AddDate(termPremiumTenors[len(termPremiumTenors)-1], 0, 1)
	withFutures, err := buildIndexPath(in)
	if err != nil {
		return nil, fmt.Errorf("%s: %s: path: %w", ofzTermPremiumTable, calc.Format(dateLayout), err)
	}
	in.Futures = nil
	cbrOnly, err := buildIndexPath(in)
	if err != nil {
		return nil, fmt.Errorf("%s: %s: cbr path: %w", ofzTermPremiumTable, calc.Format(dateLayout), err)
	}
	zcyc, err := readZcycAsOf(ctx, conn, calc)
	if err != nil {
		return nil, fmt.Errorf("%s: %s: read zcyc: %w", ofzTermPremiumTable, calc.Format(dateLayout), err)
	}
	return termPremiumRows(calc, withFutures, cbrOnly, in.Forecast, zcyc), nil
}

func writeTermPremium(ctx context.Context, conn driver.Conn, rows []termPremiumRow, updatedAt time.Time) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	batch, err := conn.PrepareBatch(ctx, ofzTermPremiumInsert)
	if err != nil {
		return 0, fmt.Errorf("%s: prepare batch: %w", ofzTermPremiumTable, err)
	}
	var count int64
	for _, r := range rows {
		if err = batch.Append(r.Month, r.Date, r.Tenor, r.ZcycYield, r.ZcycDate, r.ExpectedYield, r.ExpectedYieldCBR,
			r.TermPremium, r.HeldShare, r.CurrentKeyRate, r.ForecastRelease, r.ForecastHorizonYear, r.FuturesUsed,
			boolUInt8(r.PathConflict), updatedAt); err != nil {
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: append %s/%d: %w", ofzTermPremiumTable, r.Date.Format(dateLayout), r.Tenor, err)
		}
		count++
	}
	if err = batch.Send(); err != nil {
		return 0, fmt.Errorf("%s: send batch: %w", ofzTermPremiumTable, err)
	}
	return count, nil
}

func (s *ofzTermPremium) publish(ctx context.Context, conn driver.Conn) error {
	if err := util.UpsertSeriesCatalog(ctx, conn, ofzTermPremiumSeriesMeta()); err != nil {
		return fmt.Errorf("%s: series catalog: %w", ofzTermPremiumTable, err)
	}
	created, err := util.CreateView(ctx, conn, vOfzMacroRegime)
	if err != nil {
		return fmt.Errorf("%s: view %s: %w", ofzTermPremiumTable, vOfzMacroRegime.Name, err)
	}
	if !created {
		return fmt.Errorf("%s: view %s was not created", ofzTermPremiumTable, vOfzMacroRegime.Name)
	}
	return nil
}

const ofzTermPremiumOrigin = "bonds/ofz_term_premium: cbr_zcyc + траектория buildIndexPath на дату " +
	"(v_cbr_macro, keyrate_futures, v_cbr_mt_forecast key_rate_avg, v_events_calendar)"

func ofzTermPremiumSeriesMeta() []util.SeriesMeta {
	entry := func(series, title, unit, description string) util.SeriesMeta {
		return util.SeriesMeta{Source: ofzTermPremiumTable, Series: series, Title: title, Unit: unit,
			Frequency: "M", Origin: ofzTermPremiumOrigin, Description: description}
	}
	return []util.SeriesMeta{
		entry("term_premium_10y", "Премия за срок КБД 10 лет", "п.п.",
			"КБД ЦБ 10 лет минус ожидаемая эффективная доходность ключевой ставки на 10 лет по траектории "+
				"на дату (фьючерсы KEYRATE, далее прогноз ЦБ key_rate_avg, подогнанный под средние за год; после "+
				"горизонта прогноза — середина последнего года). Оценка, не прогноз и не рекомендация."),
		entry("term_premium_2y", "Премия за срок КБД 2 года", "п.п.",
			"КБД ЦБ 2 года минус ожидаемая эффективная доходность ключевой ставки на 2 года по траектории на дату. "+
				"Оценка, не прогноз и не рекомендация."),
		entry("expected_yield_10y", "Ожидаемая доходность ключевой ставки на 10 лет", "% годовых",
			"Эффективная годовая доходность траектории ключевой ставки на 10 лет вперёд на дату снимка; "+
				"доля окна за горизонтом прогноза ЦБ — held_share в v_ofz_macro_regime."),
	}
}
