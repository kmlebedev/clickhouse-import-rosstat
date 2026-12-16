package bonds

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
)

const (
	bondIndexPathTable  = "bond_index_path"
	bondIndexPathInsert = "INSERT INTO " + bondIndexPathTable
)

const bondIndexPathDdl = `CREATE TABLE IF NOT EXISTS %s (
    date Date,
    day Date,
    key_rate Float64,
    ruonia Float64,
    source LowCardinality(String),
    path_conflict UInt8,
    is_business_day UInt8,
    bd_index UInt32,
    cum_key Float64,
    cum_ruonia Float64,
    cum_log_key Float64,
    cum_log_ruonia Float64,
    forecast_release_date Nullable(Date),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (date, day)`

// keyRateMeetingsQuery читает все канонические даты заседаний (и прошлые: последний полный
// год календаря служит шаблоном синтетических дат); фильтр по дате расчёта — в futureMeetings.
const keyRateMeetingsQuery = `SELECT DISTINCT event_date
FROM v_events_calendar
WHERE category = 'cbr' AND positionCaseInsensitive(title, 'ключевой ставке') > 0
ORDER BY event_date`

// keyRateFuturesQuery — по каждой серии KEYRATE с экспирацией не раньше даты расчёта котировка
// последнего торгового дня ≤ даты расчёта (settle и открытые позиции); без таблиц — пустой SELECT.
func keyRateFuturesQuery(has bool) string {
	if !has {
		return `SELECT '' AS secid, toDate(0) AS decision_date, toDate(0) AS trade_date,
       toFloat64(0) AS settle, toUInt64(0) AS openposition
WHERE 0`
	}
	return `SELECT f.secid AS secid, any(c.last_trade) AS decision_date, max(f.date) AS trade_date,
       argMax(f.settle, f.date) AS settle, argMax(f.openposition, f.date) AS openposition
FROM keyrate_futures AS f FINAL
INNER JOIN keyrate_contract AS c FINAL ON f.secid = c.secid
WHERE c.last_trade >= ? AND f.date <= ?
GROUP BY f.secid`
}

func readKeyRateMeetings(ctx context.Context, conn driver.Conn) ([]time.Time, error) {
	rows, err := conn.Query(ctx, keyRateMeetingsQuery)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []time.Time
	for rows.Next() {
		var d time.Time
		if err = rows.Scan(&d); err != nil {
			return nil, err
		}
		out = append(out, dateOnly(d))
	}
	return out, rows.Err()
}

func readKeyRateFutures(ctx context.Context, conn driver.Conn, calcDate time.Time) ([]keyRateFutureQuote, error) {
	has := true
	for _, table := range []string{"keyrate_futures", "keyrate_contract"} {
		ok, err := transaqTableExists(ctx, conn, table)
		if err != nil {
			return nil, err
		}
		has = has && ok
	}
	if !has {
		return nil, nil
	}
	calc := dateOnly(calcDate)
	rows, err := conn.Query(ctx, keyRateFuturesQuery(true), calc, calc)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []keyRateFutureQuote
	for rows.Next() {
		var q keyRateFutureQuote
		if err = rows.Scan(&q.SecID, &q.DecisionDate, &q.TradeDate, &q.Settle, &q.OpenPosition); err != nil {
			return nil, err
		}
		q.DecisionDate, q.TradeDate = dateOnly(q.DecisionDate), dateOnly(q.TradeDate)
		out = append(out, q)
	}
	return out, rows.Err()
}

// readIndexPathEnd — максимальная дата потока флоатеров; траектория хранится до неё + 1 день.
func readIndexPathEnd(ctx context.Context, conn driver.Conn) (time.Time, error) {
	var end time.Time
	if err := conn.QueryRow(ctx, `SELECT max(date) FROM v_bond_cashflow_calendar WHERE coupon_type = 'floating'`).Scan(&end); err != nil {
		return time.Time{}, err
	}
	return dateOnly(end), nil
}

func buildIndexPathFromDB(ctx context.Context, conn driver.Conn, calcDate time.Time) (*indexPath, error) {
	in, err := readIndexPathInputs(ctx, conn, calcDate)
	if err != nil {
		return nil, err
	}
	if in.End, err = readIndexPathEnd(ctx, conn); err != nil {
		return nil, fmt.Errorf("%s: read path end: %w", bondIndexPathTable, err)
	}
	return buildIndexPath(in)
}

// readIndexPathInputs — входы траектории строго на дату calc (всё, кроме End).
func readIndexPathInputs(ctx context.Context, conn driver.Conn, calcDate time.Time) (indexPathInput, error) {
	calc := dateOnly(calcDate)
	keyRate, ruonia, err := readProjectionMacro(ctx, conn, calc)
	if err != nil {
		return indexPathInput{}, fmt.Errorf("%s: read macro: %w", bondIndexPathTable, err)
	}
	meetings, err := readKeyRateMeetings(ctx, conn)
	if err != nil {
		return indexPathInput{}, fmt.Errorf("%s: read meetings: %w", bondIndexPathTable, err)
	}
	futures, err := readKeyRateFutures(ctx, conn, calc)
	if err != nil {
		return indexPathInput{}, fmt.Errorf("%s: read keyrate futures: %w", bondIndexPathTable, err)
	}
	forecastRows, err := readKeyRateForecastRows(ctx, conn, calc)
	if err != nil {
		return indexPathInput{}, fmt.Errorf("%s: read cbr forecast: %w", bondIndexPathTable, err)
	}
	return indexPathInput{
		CalcDate: calc, KeyRate: keyRate, Ruonia: ruonia, Meetings: meetings,
		Futures: futures, Forecast: selectLatestKeyRateForecast(forecastRows, calc),
	}, nil
}

func boolUInt8(v bool) uint8 {
	if v {
		return 1
	}
	return 0
}

// writeIndexPath создаёт таблицу при необходимости и пишет снимок траектории одним батчем.
func writeIndexPath(ctx context.Context, conn driver.Conn, p *indexPath, updatedAt time.Time) (int64, error) {
	if err := conn.Exec(ctx, fmt.Sprintf(bondIndexPathDdl, bondIndexPathTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondIndexPathTable, err)
	}
	if p == nil || len(p.Days) == 0 {
		return 0, nil
	}
	batch, err := conn.PrepareBatch(ctx, bondIndexPathInsert)
	if err != nil {
		return 0, fmt.Errorf("%s: prepare batch: %w", bondIndexPathTable, err)
	}
	var count int64
	for _, d := range p.Days {
		if err = batch.Append(p.CalcDate, d.Day, d.KeyRate, d.Ruonia, d.Source, boolUInt8(d.PathConflict),
			boolUInt8(d.IsBusinessDay), d.BDIndex, d.CumKey, d.CumRuonia, d.CumLogKey, d.CumLogRuonia,
			nullableTime(p.ForecastRelease), updatedAt); err != nil {
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: append %s: %w", bondIndexPathTable, d.Day.Format(dateLayout), err)
		}
		count++
	}
	if err = batch.Send(); err != nil {
		return 0, fmt.Errorf("%s: send batch: %w", bondIndexPathTable, err)
	}
	return count, nil
}

func publishIndexPath(ctx context.Context, conn driver.Conn) error {
	if err := util.UpsertSeriesCatalog(ctx, conn, bondIndexPathSeriesMeta()); err != nil {
		return fmt.Errorf("%s: series catalog: %w", bondIndexPathTable, err)
	}
	created, err := util.CreateView(ctx, conn, vBondIndexPath)
	if err != nil {
		return fmt.Errorf("%s: view %s: %w", bondIndexPathTable, vBondIndexPath.Name, err)
	}
	if !created {
		return fmt.Errorf("%s: view %s was not created", bondIndexPathTable, vBondIndexPath.Name)
	}
	return nil
}

var vBondIndexPath = util.View{
	Name:   "v_bond_index_path",
	Tables: []string{bondIndexPathTable},
	Select: `SELECT p.date, p.day, p.key_rate, p.ruonia, p.source, p.path_conflict, p.is_business_day, p.bd_index,
       p.cum_key, p.cum_ruonia, p.cum_log_key, p.cum_log_ruonia, p.forecast_release_date, p.updated_at
FROM bond_index_path AS p FINAL
INNER JOIN (
    SELECT max(date) AS date FROM bond_index_path FINAL
) AS l ON p.date = l.date`,
	Comment: "Дневная траектория индексов флоатеров на дату снимка date (последний снимок): ключевая ставка — " +
		"факт cbr_key_rate до даты расчёта, далее ступени после заседаний ЦБ (вступают в силу на следующий " +
		"будний день): уровни расчётных фьючерсов MOEX KEYRATE (settle, серии с открытыми позициями) на " +
		"ближайшие заседания, далее прогноз ЦБ v_cbr_mt_forecast key_rate_avg (последний винтаж ≤ date), " +
		"подогнанный так, чтобы средняя за каждый следующий год совпала с серединой диапазона. RUONIA — факт " +
		"cbr_ruania_ruo до даты расчёта, далее ключевая ставка плюс медианный спред за 60 наблюдений. " +
		"Накопленные индексы на начало дня дают среднюю ставку любого окна [s, e): (cum(e) − cum(s))·365/дни. " +
		"Это оценка из индикативных данных (фьючерсы низколиквидны), не прогноз и не рекомендация.",
	Columns: map[string]string{
		"date":                  "Дата снимка расчёта (МСК)",
		"day":                   "Календарный день траектории",
		"key_rate":              "Ключевая ставка на день, % годовых: факт до date, после — ступени траектории",
		"ruonia":                "RUONIA на день, % годовых: факт до date, после — key_rate + медианный спред RUONIA − ключ",
		"source":                "Происхождение значения дня: actual — факт; futures — уровень фьючерса KEYRATE; cbr_forecast — подгонка под среднюю ЦБ; hold — удержание уровня; synthetic_meeting — заседание за горизонтом календаря ЦБ (даты по шаблону прошлого года)",
		"path_conflict":         "1 — подгонка года отключена (δ = 0): знак шага против направления фьючерсов или незафиксированный остаток года меньше 25%",
		"is_business_day":       "1 — рабочий день: до date — день публикации RUONIA, после — пн–пт (праздники не моделируются)",
		"bd_index":              "Порядковый номер рабочего дня от начала траектории; нерабочий день несёт номер предыдущего рабочего (для сдвига окна на N рабочих дней)",
		"cum_key":               "Накопленный простой индекс ключевой ставки на начало дня: Σ_{t<day} key_rate(t)/100/365",
		"cum_ruonia":            "Накопленный простой индекс RUONIA на начало дня: Σ_{t<day} ruonia(t)/100/365",
		"cum_log_key":           "Накопленный логарифм сложного индекса ключевой ставки на начало дня: Σ_{t<day} ln(1 + key_rate(t)/100/365)",
		"cum_log_ruonia":        "Накопленный логарифм сложного индекса RUONIA на начало дня: Σ_{t<day} ln(1 + ruonia(t)/100/365)",
		"forecast_release_date": "Дата выпуска v_cbr_mt_forecast, использованного для хвоста (≤ date); NULL — прогноза на дату нет",
		"updated_at":            "Время записи строки (Europe/Moscow); версия ReplacingMergeTree",
	},
}

const bondIndexPathOrigin = "bonds/bond_coupon_projection: v_cbr_macro (cbr_key_rate, cbr_ruania_ruo) + " +
	"keyrate_futures/keyrate_contract + v_cbr_mt_forecast (key_rate_avg) + v_events_calendar"

func bondIndexPathSeriesMeta() []util.SeriesMeta {
	entry := func(series, title, description string) util.SeriesMeta {
		return util.SeriesMeta{Source: bondIndexPathTable, Series: series, Title: title, Unit: "% годовых",
			Frequency: "D", Origin: bondIndexPathOrigin, Description: description}
	}
	return []util.SeriesMeta{
		entry("key_rate", "Траектория ключевой ставки для флоатеров",
			"Ключевая ставка по дням на дату снимка: факт до даты расчёта, далее уровни фьючерсов MOEX KEYRATE "+
				"на ближайшие заседания и прогноз ЦБ key_rate_avg, подогнанный под средние за год. Оценка, не прогноз."),
		entry("ruonia", "Траектория RUONIA для флоатеров",
			"RUONIA по дням на дату снимка: факт до даты расчёта, далее траектория ключевой ставки плюс "+
				"медианный спред RUONIA − ключ за 60 наблюдений. Оценка, не прогноз."),
	}
}
