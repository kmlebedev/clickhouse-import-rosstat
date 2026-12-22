package bonds

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

const defaultBondDailyCandlePeriod uint16 = 5

func bondDailyCandlePeriod() uint16 {
	if raw := strings.TrimSpace(os.Getenv("BOND_DAILY_CANDLE_PERIOD")); raw != "" {
		if v, err := strconv.ParseUint(raw, 10, 16); err == nil && v > 0 {
			return uint16(v)
		}
	}
	return defaultBondDailyCandlePeriod
}

// bondYieldCalcQuery собирает SQL-расчёт доходности. Арифметика (НКД, dirty price,
// бисекция эффективной доходности, дюрация, статусы, risk flags, горизонтные факты)
// выполняется в ClickHouse; Go только подставляет дату расчёта и пустые CTE для
// отсутствующих таблиц Transaq и снимка проекций купонов флоатеров.
func bondYieldCalcQuery(calcDate time.Time, hasSec, hasCandles, hasProjection bool) string {
	q := bondYieldCalcSQL
	q = strings.ReplaceAll(q, "{{SECMETA_CTE}}", bondSecMetaCTE(hasSec))
	q = strings.ReplaceAll(q, "{{CANDLES_CTE}}", bondCandlesCTE(hasCandles))
	q = strings.ReplaceAll(q, "{{PROJECTION_CTE}}", bondCouponProjectionCTE(hasProjection))
	q = strings.ReplaceAll(q, "{{DAILY_PERIOD}}", fmt.Sprintf("%d", bondDailyCandlePeriod()))
	q = strings.ReplaceAll(q, "{{CALC_DATE}}", calcDate.Format("2006-01-02"))
	return q
}

func bondCouponProjectionCTE(has bool) string {
	if !has {
		return `coupon_projection AS (
    SELECT '' AS secid, toDate(0) AS cashflow_date, CAST(NULL AS Nullable(Float64)) AS projected_amount
    WHERE 0
)`
	}
	return `coupon_projection AS (
    SELECT secid, cashflow_date, projected_amount
    FROM bond_coupon_projection FINAL
    WHERE date = toDate('{{CALC_DATE}}') AND status = 'ok' AND projected_amount IS NOT NULL AND projected_amount > 0
)`
}

func bondSecMetaCTE(has bool) string {
	if !has {
		return `secmeta AS (
    SELECT '' AS secid, '' AS board, '' AS currency, toUInt32(0) AS lot_size
    WHERE 0
)`
	}
	return `secmeta AS (
    SELECT trim(TRAILING ' ' FROM replaceAll(seccode, '\x00', '')) AS secid,
           board,
           anyIf(if(length(upper(trim(TRAILING ' ' FROM replaceAll(currency, '\x00', '')))) = 3,
                    upper(trim(TRAILING ' ' FROM replaceAll(currency, '\x00', ''))), ''),
                 currency != '') AS currency,
           max(lotsize) AS lot_size
    FROM transaq_securities FINAL
    WHERE board IN ('TQCB', 'TQOB')
    GROUP BY secid, board
)`
}

func bondCandlesCTE(has bool) string {
	if !has {
		return `candles AS (
    SELECT '' AS sec_code, toFloat64(0) AS last_close,
           toDateTime(0, 'Europe/Moscow') AS last_time, toUInt8(0) AS present,
           toFloat64(0) AS week_volume_lots, toFloat64(0) AS week_price_qty
    WHERE 0
)`
	}
	// transaq-clickhouse-exporter пишет дневную историю Transaq в transaq_candles
	// видом свечей с period=86400; period в таблице — ID вида (на staging 2026-12-15
	// это 5), поэтому ID вынесен в BOND_DAILY_CANDLE_PERIOD с дефолтом 5. Это
	// единственный ценовой источник калькулятора: последний завершённый день.
	return `candles AS (
    SELECT sec_code, argMax(close, date) AS last_close, max(date) AS last_time,
           toUInt8(1) AS present,
           sumIf(toFloat64(volume), date >= toDate('{{CALC_DATE}}') - INTERVAL 7 DAY) AS week_volume_lots,
           sumIf(toFloat64(close) * toFloat64(volume),
                 date >= toDate('{{CALC_DATE}}') - INTERVAL 7 DAY) AS week_price_qty
    FROM transaq_candles FINAL
    WHERE period = {{DAILY_PERIOD}} AND close > 0
      AND date < toDate('{{CALC_DATE}}')
      AND date >= toDate('{{CALC_DATE}}') - INTERVAL 120 DAY
    GROUP BY sec_code
)`
}

const bondYieldCalcSQL = `WITH
params AS (
    SELECT toDate('{{CALC_DATE}}') AS calc_date,
           if(toDayOfWeek(toDate('{{CALC_DATE}}') + 1) = 6, toDate('{{CALC_DATE}}') + 3,
              if(toDayOfWeek(toDate('{{CALC_DATE}}') + 1) = 7, toDate('{{CALC_DATE}}') + 2,
                 toDate('{{CALC_DATE}}') + 1)) AS settle_date
),
{{PROJECTION_CTE}},
cf AS (
    SELECT c.secid AS secid,
           any(c.isin) AS isin,
           any(c.board) AS board,
           any(c.short_name) AS short_name,
           any(c.instrument_type) AS instrument_type,
           any(c.currency) AS currency,
           any(c.coupon_type) AS coupon_type,
           any(c.face_value) AS face_value,
           any(c.list_level) AS list_level,
           arraySort(x -> (x.1, x.2),
                     groupArray(tuple(c.date, c.kind,
                                     coalesce(if(proj.cashflow_date != toDate(0), proj.projected_amount, c.amount), 0),
                                     toUInt8(if(proj.cashflow_date != toDate(0), 0, c.amount IS NULL)),
                                     coalesce(c.period_start, toDate(0)), coalesce(c.price, 0),
                                     toUInt8(c.price IS NOT NULL)))) AS r,
           arrayFilter(x -> x != toDate(0), groupArray(proj.cashflow_date)) AS estimated_coupon_dates
    FROM v_bond_cashflow_calendar AS c
    LEFT JOIN coupon_projection AS proj
        ON proj.secid = c.secid AND proj.cashflow_date = c.date AND c.kind = 'coupon'
       AND (coalesce(c.amount, 0) <= 0 OR c.period_start IS NULL OR c.period_start >= toDate('{{CALC_DATE}}'))
    GROUP BY c.secid
),
{{SECMETA_CTE}},
{{CANDLES_CTE}},
m1a AS (
    SELECT cf.secid AS secid, cf.isin AS isin, cf.board AS board, cf.short_name AS short_name,
           cf.instrument_type AS instrument_type, cf.currency AS cf_currency,
           cf.coupon_type AS coupon_type, cf.face_value AS face_value, cf.list_level AS list_level, cf.r AS r,
           cf.estimated_coupon_dates AS estimated_coupon_dates,
           p.calc_date AS calc_date, p.settle_date AS settle_date,
           sm.lot_size AS lot_size,
           if(sm.currency != '', if(sm.currency = 'RUR', 'RUB', sm.currency),
              if(cf.currency = 'SUR', 'RUB', if(cf.currency = 'RUR', 'RUB', cf.currency))) AS cur,
           c.present AS c_present, c.last_close AS last_close, c.last_time AS c_last_time,
           c.week_price_qty AS week_price_qty
    FROM cf
    CROSS JOIN params p
    LEFT JOIN secmeta sm ON sm.secid = cf.secid AND sm.board = cf.board
    LEFT JOIN candles c ON c.sec_code = cf.secid
    WHERE cf.board IN ('TQCB', 'TQOB') AND cf.instrument_type != 'offer'
),
m1b AS (
    SELECT secid, isin, board, short_name,
           if(instrument_type = '', if(board = 'TQOB', 'ofz_bond', 'corporate_bond'), instrument_type) AS instrument_type,
           cur AS currency, coupon_type, face_value, list_level, r, estimated_coupon_dates, calc_date, settle_date, lot_size,
           if(c_present = 1 AND last_close > 0, 'transaq_candle', '') AS price_source,
           if(c_present = 1 AND last_close > 0, toNullable(last_close), CAST(NULL AS Nullable(Float64))) AS clean_price,
           if(c_present = 1 AND last_close > 0, toNullable(c_last_time), CAST(NULL AS Nullable(DateTime('Europe/Moscow')))) AS price_time,
           if(c_present = 1 AND face_value > 0 AND lot_size > 0,
              toNullable(week_price_qty * face_value / 100 * lot_size / 7),
              CAST(NULL AS Nullable(Float64))) AS avg_daily_turnover_7d,
           CAST(NULL AS Nullable(Float64)) AS bid,
           CAST(NULL AS Nullable(Float64)) AS ask,
           toUInt32(0) AS trade_count,
           CAST(NULL AS Nullable(DateTime('Europe/Moscow'))) AS last_trade_time
    FROM m1a
),
m2 AS (
    SELECT *,
           arrayFilter(x -> x.2 = 'coupon', r) AS all_coupons,
           arrayFilter(x -> x.1 > settle_date AND x.2 = 'coupon', r) AS future_coupons,
           arrayFilter(x -> x.1 <= settle_date AND x.2 = 'coupon', r) AS past_coupons,
           arrayFilter(x -> x.1 > settle_date AND x.2 IN ('coupon', 'amortization', 'maturity'), r) AS future_rows,
           arrayFilter(x -> x.1 > settle_date AND x.2 = 'put', r) AS put_rows,
           arrayFilter(x -> x.1 > settle_date AND x.2 = 'call', r) AS call_rows,
           if(arrayExists(x -> x.2 = 'maturity', r),
              arrayMax(arrayMap(x -> x.1, arrayFilter(x -> x.2 = 'maturity', r))), toDate(0)) AS maturity_date
    FROM m1b
),
m3 AS (
    SELECT *,
           length(put_rows) > 0 AS has_put,
           length(call_rows) > 0 AS has_call,
           if(length(put_rows) > 0, arrayMin(arrayMap(x -> x.1, put_rows)), toDate(0)) AS put_date,
           if(length(call_rows) > 0, arrayMin(arrayMap(x -> x.1, call_rows)), toDate(0)) AS call_date,
           if(length(future_coupons) > 0, arrayElement(future_coupons, 1),
              CAST(tuple(toDate(0), '', toFloat64(0), toUInt8(0), toDate(0), toFloat64(0), toUInt8(0))
                   AS Tuple(Date, String, Float64, UInt8, Date, Float64, UInt8))) AS next_c,
           length(future_coupons) > 0 AS has_next_coupon,
           if(length(past_coupons) > 0, arrayMax(arrayMap(x -> x.1, past_coupons)), toDate(0)) AS prev_date,
           arrayMap(x -> x.1, arrayFilter(x -> x.1 > settle_date AND x.2 = 'coupon'
                                           AND (x.4 = 1 OR x.3 <= 0), r)) AS unknown_coupon_dates,
           arrayExists(x -> x.1 > settle_date AND x.2 IN ('amortization', 'maturity') AND x.4 = 1, r) AS principal_missing,
           arrayFilter(x -> x.1 > settle_date AND x.2 IN ('coupon', 'amortization', 'maturity')
                            AND x.4 = 0 AND x.3 > 0, r) AS known_flows,
           length(arrayFilter(x -> x.1 > settle_date AND
                              ((x.2 = 'coupon') OR (x.2 IN ('amortization', 'maturity') AND x.4 = 0 AND x.3 > 0)), r)) AS cashflow_count
    FROM m2
),
m4 AS (
    SELECT *,
           if(next_c.5 != toDate(0), next_c.5, prev_date) AS start_date,
           if(next_c.1 != toDate(0) AND (if(next_c.5 != toDate(0), next_c.5, prev_date)) != toDate(0)
              AND (if(next_c.5 != toDate(0), next_c.5, prev_date)) < next_c.1,
              dateDiff('day', if(next_c.5 != toDate(0), next_c.5, prev_date), next_c.1), 0) AS period_days,
           toUInt8(next_c.4 = 1 OR (has_next_coupon AND next_c.3 <= 0)) AS next_coupon_unknown,
           if(has_next_coupon AND (next_c.4 = 1 OR next_c.3 <= 0), 0,
              if(NOT has_next_coupon, 1,
                 if(start_date = toDate(0) OR start_date >= settle_date, 1,
                    if(period_days > 0, 1, 0)))) AS accrued_ok
    FROM m3
),
m5 AS (
    SELECT *,
           if(next_c.3 > 0 AND period_days > 0,
              next_c.3 * greatest(0, least(dateDiff('day', start_date, settle_date), period_days)) / period_days, 0) AS accrued,
           if(face_value > 0, arrayMap(x -> x.1, known_flows), CAST([] AS Array(Date))) AS fdates,
           if(face_value > 0, arrayMap(x -> x.3 / face_value * 100, known_flows), CAST([] AS Array(Float64))) AS famts,
           arrayExists(x -> x.2 IN ('amortization', 'maturity'), known_flows) AS has_redemption,
           arrayExists(x -> x.2 = 'amortization' AND x.1 > settle_date, r) AS amortizing,
           if(length(put_rows) > 0, tupleElement(arrayFirst(x -> x.1 = put_date, put_rows), 6), toFloat64(0)) AS put_price,
           if(length(call_rows) > 0, tupleElement(arrayFirst(x -> x.1 = call_date, call_rows), 6), toFloat64(0)) AS call_price,
           if(clean_price IS NOT NULL AND clean_price > 0 AND face_value > 0,
              clean_price * face_value / 100, CAST(NULL AS Nullable(Float64))) AS clean_amount
    FROM m4
),
m6 AS (
    SELECT *,
           if(accrued_ok = 1 AND face_value > 0 AND principal_missing = 0 AND length(known_flows) > 0 AND has_redemption = 1,
              toNullable(accrued), CAST(NULL AS Nullable(Float64))) AS accrued_out,
           if(accrued_ok = 1 AND face_value > 0 AND principal_missing = 0 AND length(known_flows) > 0 AND has_redemption = 1
              AND clean_price IS NOT NULL AND clean_price > 0,
              toNullable(clean_price * face_value / 100 + accrued), CAST(NULL AS Nullable(Float64))) AS dirty_out,
           if(accrued_ok = 1 AND face_value > 0 AND principal_missing = 0 AND length(known_flows) > 0 AND has_redemption = 1
              AND clean_price IS NOT NULL AND clean_price > 0,
              (clean_price * face_value / 100 + accrued) / face_value * 100, CAST(NULL AS Nullable(Float64))) AS dirty_pct,
           if(accrued_ok = 1 AND clean_price IS NOT NULL AND clean_price > 0 AND face_value > 0 AND principal_missing = 0
              AND length(known_flows) > 0 AND has_redemption = 1, 1, 0) AS base_ready,
           if(next_c.3 > 0 AND period_days > 0 AND face_value > 0 AND principal_missing = 0
              AND length(known_flows) > 0 AND has_redemption = 1 AND accrued_ok = 1
              AND clean_price IS NOT NULL AND clean_price > 0,
              next_c.3 * 365 / period_days / face_value * 100, CAST(NULL AS Nullable(Float64))) AS coupon_rate,
           if(clean_price IS NOT NULL AND clean_price > 0, 'daily', 'none') AS liquidity_status,
           if(bid IS NOT NULL AND ask IS NOT NULL AND bid > 0 AND ask > 0 AND ask >= bid AND (bid + ask) > 0,
              (ask - bid) / ((bid + ask) / 2) * 10000, CAST(NULL AS Nullable(Float64))) AS spread_bp
    FROM m5
),
m7 AS (
    SELECT *,
           if(coupon_rate IS NOT NULL AND clean_price IS NOT NULL AND clean_price > 0,
              coupon_rate / clean_price * 100, CAST(NULL AS Nullable(Float64))) AS current_yield
    FROM m6
),
-- Проверка разрывов графика к каждому горизонту (погашение, put, call) —
-- массивами внутри строки, без объединения веток и обратного JOIN: ClickHouse
-- подставляет CTE заново при каждом упоминании, и ветвление пересчитывало всю
-- цепочку со сканом transaq_trades десятки раз (живые данные staging: 17 с
-- против ~1 с у линейной цепочки).
g1 AS (
    SELECT *,
           [maturity_date, put_date, call_date] AS gap_h,
           arrayMap(h -> arrayFilter(x -> x.2 = 'coupon' AND x.1 <= h, r), [maturity_date, put_date, call_date]) AS gap_cp
    FROM m7
),
g2 AS (
    SELECT *,
           arrayMap(c -> arrayElement(c, if(length(c) > 0, length(c), 1)), gap_cp) AS gap_last,
           arrayMap(c -> arrayElement(c, if(length(c) > 1, length(c) - 1, 1)), gap_cp) AS gap_prev
    FROM g1
),
g3 AS (
    SELECT *,
           arrayMap((c, lc, pc) -> if(length(c) > 0,
                        if(tupleElement(lc, 5) != toDate(0) AND tupleElement(lc, 1) > tupleElement(lc, 5),
                           dateDiff('day', tupleElement(lc, 5), tupleElement(lc, 1)),
                           if(length(c) >= 2, dateDiff('day', tupleElement(pc, 1), tupleElement(lc, 1)), 0)),
                        0),
                    gap_cp, gap_last, gap_prev) AS gap_period,
           arrayMap((h, lc) -> if(arrayExists(x -> x.2 IN ('amortization', 'maturity')
                                                   AND x.1 > tupleElement(lc, 1) AND x.1 <= h, r),
                                  arrayMin(arrayMap(x -> x.1, arrayFilter(x -> x.2 IN ('amortization', 'maturity')
                                                                           AND x.1 > tupleElement(lc, 1) AND x.1 <= h, r))),
                                  h),
                    gap_h, gap_last) AS gap_end
    FROM g2
),
g4 AS (
    SELECT *,
           arrayMap((c, lc, p, e) -> if(p <= 0, '',
                        if(arrayExists(i -> tupleElement(c[i + 1], 1) > settle_date
                                            AND dateDiff('day', tupleElement(c[i], 1), tupleElement(c[i + 1], 1)) > intDiv(p * 3, 2),
                                       range(1, length(c))), 'missing_schedule',
                           if(e > tupleElement(lc, 1) AND dateDiff('day', tupleElement(lc, 1), e) > intDiv(p * 3, 2),
                              'missing_schedule', ''))),
                    gap_cp, gap_last, gap_period, gap_end) AS gap_arr
    FROM g3
),
m8 AS (
    SELECT *,
           if(maturity_date != toDate(0), gap_arr[1], '') AS gap_m,
           if(has_put, gap_arr[2], '') AS gap_p,
           if(has_call, gap_arr[3], '') AS gap_c,
           toUInt8(maturity_date != toDate(0) AND arrayExists(d -> d <= maturity_date, unknown_coupon_dates)) AS maturity_unknown,
           toUInt8(has_put AND arrayExists(d -> d <= put_date, unknown_coupon_dates)) AS put_unknown,
           toUInt8(has_call AND arrayExists(d -> d <= call_date, unknown_coupon_dates)) AS call_unknown
    FROM g4
),
m9 AS (
    SELECT *,
           multiIf(face_value <= 0, 'missing_schedule',
                   principal_missing = 1, 'missing_schedule',
                   length(known_flows) = 0, if(length(unknown_coupon_dates) > 0, 'unknown_coupon', 'missing_schedule'),
                   has_redemption = 0, 'unsupported_perpetual',
                   accrued_ok = 0, if(next_coupon_unknown = 1, 'unknown_coupon', 'missing_accrued'),
                   clean_price IS NULL OR clean_price <= 0, 'no_price',
                   '') AS early_status
    FROM m8
),
m10 AS (
    SELECT *,
           toUInt8(early_status = '' AND has_put = 1 AND (maturity_date = toDate(0) OR put_date < maturity_date)
                   AND gap_p = '' AND put_unknown = 0) AS put_ok,
           toUInt8(early_status = '' AND has_call = 1 AND (maturity_date = toDate(0) OR call_date < maturity_date)
                   AND gap_c = '' AND call_unknown = 0) AS call_ok,
           toUInt8(early_status = '' AND maturity_date != toDate(0) AND gap_m = '' AND maturity_unknown = 0) AS maturity_ok,
           if(has_put = 1 AND put_price <= 0, 100.0, put_price) AS put_offer_price,
           if(has_call = 1 AND call_price <= 0, 100.0, call_price) AS call_offer_price
    FROM m9
),
m11 AS (
    SELECT *,
           arrayFilter(x -> x.1 <= put_date, known_flows) AS put_pre_flows,
           arrayFilter(x -> x.1 <= call_date, known_flows) AS call_pre_flows
    FROM m10
),
m12 AS (
    SELECT *,
           if(face_value > 0,
              arrayPushBack(arrayMap(x -> x.1, put_pre_flows), put_date),
              CAST([] AS Array(Date))) AS put_fdates,
           if(face_value > 0,
              arrayPushBack(arrayMap(x -> x.3 / face_value * 100, put_pre_flows),
                            greatest(0, face_value - arraySum(arrayMap(x -> x.3,
                                arrayFilter(x -> x.2 = 'amortization' OR (x.2 = 'maturity' AND x.1 < put_date), put_pre_flows)))) * put_offer_price / face_value),
              CAST([] AS Array(Float64))) AS put_famts,
           if(face_value > 0,
              arrayPushBack(arrayMap(x -> x.1, call_pre_flows), call_date),
              CAST([] AS Array(Date))) AS call_fdates,
           if(face_value > 0,
              arrayPushBack(arrayMap(x -> x.3 / face_value * 100, call_pre_flows),
                            greatest(0, face_value - arraySum(arrayMap(x -> x.3,
                                arrayFilter(x -> x.2 = 'amortization' OR (x.2 = 'maturity' AND x.1 < call_date), call_pre_flows)))) * call_offer_price / face_value),
              CAST([] AS Array(Float64))) AS call_famts
    FROM m11
),
-- Шесть сценариев доходности (погашение/put/call × clean/ask) — массивом в
-- строке; бисекция arrayFold по каждому сценарию. Цепочка CTE линейна.
s1 AS (
    SELECT *,
           arrayMap(ds -> arrayMap(d -> toFloat64(dateDiff('day', settle_date, d)) / 365.0, ds),
                    [fdates, put_fdates, call_fdates]) AS sc_years,
           ifNull(dirty_pct, toFloat64(0)) AS sc_dirty_clean,
           toUInt8(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0) AS sc_ask_ok,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0,
              (assumeNotNull(ask) * face_value / 100 + accrued) / face_value * 100, toFloat64(0)) AS sc_dirty_ask
    FROM m12
),
s2 AS (
    SELECT *,
           [toUInt8(base_ready = 1 AND maturity_ok = 1), toUInt8(base_ready = 1 AND put_ok = 1),
            toUInt8(base_ready = 1 AND call_ok = 1)] AS sc_ok3
    FROM s1
),
s2b AS (
    -- Невалидный сценарий получает пустые потоки: бисекция по нему не идёт
    -- (range(0)), иначе 60 итераций считались бы для каждой строки без цены.
    SELECT *,
           arrayMap(k -> if(sc_ok3[((k - 1) % 3) + 1] = 1 AND (k <= 3 OR sc_ask_ok = 1),
                            (sc_years[((k - 1) % 3) + 1], [famts, put_famts, call_famts][((k - 1) % 3) + 1],
                             if(k <= 3, sc_dirty_clean, sc_dirty_ask), toUInt8(1)),
                            (CAST([] AS Array(Float64)), CAST([] AS Array(Float64)), toFloat64(0), toUInt8(0))),
                    range(1, 7)) AS sc
    FROM s2
),
s3 AS (
    SELECT *,
           arrayMap(s -> if(s.4 = 1 AND length(s.2) > 0 AND s.3 > 0 AND isFinite(s.3)
                             AND arraySum(arrayMap((y, a) -> a / pow(1 + (-0.99), y), s.1, s.2)) > s.3,
                             arrayFold(
                                 (acc, i) -> if(
                                     arraySum(arrayMap((y, a) -> a / pow(1 + (acc[1] + acc[2]) / 2, y), s.1, s.2)) - s.3 > 0,
                                     [(acc[1] + acc[2]) / 2, acc[2]],
                                     [acc[1], (acc[1] + acc[2]) / 2]
                                 ),
                                 range(if(s.4 = 1, 60, 0)), [-0.99, 1e9]),
                             [-1.0, -1.0]),
                    sc) AS sc_bracket
    FROM s2b
),
s4 AS (
    SELECT *,
           arrayMap((s, b) -> if(s.4 = 1 AND length(s.2) > 0 AND s.3 > 0
                                  AND NOT (b[1] = -1.0 AND b[2] = -1.0)
                                  AND isFinite(((b[1] + b[2]) / 2) * 100)
                                  AND abs(arraySum(arrayMap((y, a) -> a / pow(1 + ((b[1] + b[2]) / 2), y), s.1, s.2)) - s.3)
                                      <= 1e-6 * greatest(1.0, s.3),
                                  toNullable(((b[1] + b[2]) / 2) * 100), CAST(NULL AS Nullable(Float64))),
                    sc, sc_bracket) AS sc_yield
    FROM s3
),
s5 AS (
    SELECT *,
           arrayMap((s, yv) -> if(yv IS NULL, CAST(NULL AS Nullable(Float64)),
                        if(arraySum(arrayMap((y, a) -> a / pow(1 + assumeNotNull(yv) / 100, y), s.1, s.2)) > 0,
                           toNullable(arraySum(arrayMap((y, a) -> y * a / pow(1 + assumeNotNull(yv) / 100, y), s.1, s.2))
                                      / arraySum(arrayMap((y, a) -> a / pow(1 + assumeNotNull(yv) / 100, y), s.1, s.2))),
                           CAST(NULL AS Nullable(Float64)))),
                    sc, sc_yield) AS sc_duration
    FROM s4
),
j AS (
    SELECT *,
           sc_yield[1] AS ytm, sc_yield[2] AS ytp, sc_yield[3] AS ytc,
           sc_duration[1] AS dur_m, sc_duration[2] AS dur_p,
           sc_yield[4] AS buy_ytm, sc_yield[5] AS buy_ytp, sc_yield[6] AS buy_ytc,
           sc_duration[4] AS buy_dur_m, sc_duration[5] AS buy_dur_p
    FROM s5
),
j2 AS (
    SELECT *,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0,
              'ask', concat('clean_price:', price_source)) AS buy_price_source,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0, ask, clean_price) AS buy_price,
           if(ytm IS NULL, ytc, if(ytc IS NULL, ytm, least(ytm, ytc))) AS ytw,
           if(buy_ytm IS NULL, buy_ytc, if(buy_ytc IS NULL, buy_ytm, least(buy_ytm, buy_ytc))) AS buy_ytw,
           if(ytp IS NOT NULL, ytp, ytm) AS chosen_yield,
           if(buy_ytp IS NOT NULL, buy_ytp, buy_ytm) AS buy_chosen_yield,
           if(ytp IS NOT NULL, put_date, if(ytm IS NOT NULL, maturity_date, toDate(0))) AS yield_date,
           if(ytp IS NOT NULL, 'put', if(ytm IS NOT NULL, 'maturity', '')) AS yield_date_type,
           if(ytp IS NOT NULL, dur_p, if(ytm IS NOT NULL, dur_m, CAST(NULL AS Nullable(Float64)))) AS chosen_duration,
           if(buy_ytp IS NOT NULL, buy_dur_p, if(buy_ytm IS NOT NULL, buy_dur_m, CAST(NULL AS Nullable(Float64)))) AS buy_chosen_duration
    FROM j
),
j3 AS (
    SELECT *,
           if(base_ready = 1,
              if(chosen_yield IS NULL,
                 multiIf(maturity_unknown = 1, 'unknown_coupon', gap_m != '', 'missing_schedule', 'no_solution'),
                 'ok'),
              early_status) AS calculation_status,
           if(chosen_duration IS NOT NULL AND chosen_yield IS NOT NULL,
              chosen_duration / (1 + chosen_yield / 100), CAST(NULL AS Nullable(Float64))) AS modified_duration,
           if(buy_chosen_duration IS NOT NULL AND buy_chosen_yield IS NOT NULL,
              buy_chosen_duration / (1 + buy_chosen_yield / 100), CAST(NULL AS Nullable(Float64))) AS buy_modified_duration
    FROM j2
),
j5 AS (
    SELECT *,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0 AND buy_ytm IS NOT NULL, buy_ytm, ytm) AS out_buy_ytm,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0 AND buy_ytp IS NOT NULL, buy_ytp, ytp) AS out_buy_ytp,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0 AND buy_ytc IS NOT NULL, buy_ytc, ytc) AS out_buy_ytc,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0 AND buy_ytw IS NOT NULL, buy_ytw, ytw) AS out_buy_ytw,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0 AND buy_chosen_yield IS NOT NULL, buy_chosen_yield, chosen_yield) AS out_buy_yield,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0 AND buy_chosen_duration IS NOT NULL, buy_chosen_duration, chosen_duration) AS out_buy_duration,
           if(ask IS NOT NULL AND ask > 0 AND accrued_ok = 1 AND face_value > 0 AND buy_modified_duration IS NOT NULL, buy_modified_duration, modified_duration) AS out_buy_modified
    FROM j3
),
flags AS (
    SELECT *,
           arrayFilter(x -> x != '', [
               if(chosen_yield > 80, 'very_high_yield_gt_80', ''),
               if(chosen_yield > 40, 'high_yield_gt_40', ''),
               if(chosen_yield > 150, 'yield_outlier', ''),
               if(amortizing = 1, 'amortizing', ''),
               if(has_put = 1 AND put_date != toDate(0) AND dateDiff('day', settle_date, put_date) <= 90, 'put_within_90d', ''),
               if((put_ok = 1 AND put_price <= 0) OR (call_ok = 1 AND call_price <= 0), 'offer_price_assumed', ''),
               if(price_time IS NOT NULL AND dateDiff('day', toDate(price_time), calc_date) > 7, 'price_stale', ''),
               if((ytm IS NOT NULL OR ytp IS NOT NULL OR ytc IS NOT NULL) AND coupon_type = 'indexed', 'indexed_nominal', ''),
               if((ytm IS NOT NULL OR ytp IS NOT NULL OR ytc IS NOT NULL) AND coupon_type = 'floating'
                  AND length(arrayFilter(x -> x.1 > settle_date AND x.1 <= if(yield_date != toDate(0), yield_date, maturity_date)
                                         AND x.4 = 0 AND x.3 > 0
                                         AND NOT arrayExists(d -> d = x.1, estimated_coupon_dates), future_coupons)) > 1, 'floating_coupon_assumed', ''),
               if((ytm IS NOT NULL OR ytp IS NOT NULL OR ytc IS NOT NULL)
                  AND length(arrayFilter(d -> d > settle_date AND d <= if(yield_date != toDate(0), yield_date, maturity_date),
                                         estimated_coupon_dates)) > 0, 'floating_coupon_projected', '')
           ]) AS flags_arr
    FROM j5
),
final AS (
    SELECT *,
           arrayStringConcat(flags_arr, ',') AS risk_flags,
           multiIf(arrayExists(x -> x IN ('very_high_yield_gt_80', 'price_stale', 'yield_outlier'), flags_arr), 'high',
                   arrayExists(x -> x IN ('high_yield_gt_40',
                                          'floating_coupon_assumed', 'floating_coupon_projected', 'indexed_nominal'), flags_arr), 'medium',
                   'low') AS risk_level
    FROM flags
)
SELECT
    calc_date AS date,
    secid, isin, board, short_name, instrument_type, currency, coupon_type, face_value,
    if(maturity_date = toDate(0), CAST(NULL AS Nullable(Date)), toNullable(maturity_date)) AS maturity_date,
    if(put_date = toDate(0), CAST(NULL AS Nullable(Date)), toNullable(put_date)) AS put_date,
    if(call_date = toDate(0), CAST(NULL AS Nullable(Date)), toNullable(call_date)) AS call_date,
    if(yield_date = toDate(0), CAST(NULL AS Nullable(Date)), toNullable(yield_date)) AS yield_date,
    yield_date_type, clean_price, price_source, price_time, accrued_out AS accrued_interest,
    dirty_out AS dirty_price, coupon_rate, current_yield, ytm, ytp, ytc, ytw,
    chosen_yield AS yield_to_put_or_maturity, chosen_duration AS duration, modified_duration,
    toUInt32(cashflow_count) AS cashflow_count, bid, ask, spread_bp,
    toUInt32(trade_count) AS trade_count, last_trade_time, liquidity_status, risk_flags, risk_level,
    calculation_status,
    settle_date,
    if(lot_size > 0, toNullable(toUInt32(lot_size)), CAST(NULL AS Nullable(UInt32))) AS lot_size,
    buy_price, buy_price_source, out_buy_ytm AS buy_ytm, out_buy_ytp AS buy_ytp, out_buy_ytc AS buy_ytc, out_buy_ytw AS buy_ytw,
    out_buy_yield AS buy_yield_to_put_or_maturity, out_buy_duration AS buy_duration, out_buy_modified AS buy_modified_duration,
    if(has_next_coupon, toNullable(next_c.1), CAST(NULL AS Nullable(Date))) AS next_coupon_date,
    if(has_next_coupon, toNullable(toInt32(dateDiff('day', settle_date, next_c.1))), CAST(NULL AS Nullable(Int32))) AS days_to_next_coupon,
    if(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 1) AND x.4 = 0 AND x.3 > 0, future_coupons),
       toNullable(arraySum(arrayMap(x -> x.3, arrayFilter(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 1) AND x.4 = 0 AND x.3 > 0, future_coupons)))),
       CAST(NULL AS Nullable(Float64))) AS coupon_due_1d,
    if(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 7) AND x.4 = 0 AND x.3 > 0, future_coupons),
       toNullable(arraySum(arrayMap(x -> x.3, arrayFilter(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 7) AND x.4 = 0 AND x.3 > 0, future_coupons)))),
       CAST(NULL AS Nullable(Float64))) AS coupon_due_7d,
    if(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 30) AND x.4 = 0 AND x.3 > 0, future_coupons),
       toNullable(arraySum(arrayMap(x -> x.3, arrayFilter(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 30) AND x.4 = 0 AND x.3 > 0, future_coupons)))),
       CAST(NULL AS Nullable(Float64))) AS coupon_due_30d,
    if(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 1) AND x.2 IN ('amortization', 'maturity') AND x.4 = 0 AND x.3 > 0, future_rows),
       toNullable(arraySum(arrayMap(x -> x.3, arrayFilter(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 1) AND x.2 IN ('amortization', 'maturity') AND x.4 = 0 AND x.3 > 0, future_rows)))),
       CAST(NULL AS Nullable(Float64))) AS principal_due_1d,
    if(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 7) AND x.2 IN ('amortization', 'maturity') AND x.4 = 0 AND x.3 > 0, future_rows),
       toNullable(arraySum(arrayMap(x -> x.3, arrayFilter(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 7) AND x.2 IN ('amortization', 'maturity') AND x.4 = 0 AND x.3 > 0, future_rows)))),
       CAST(NULL AS Nullable(Float64))) AS principal_due_7d,
    if(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 30) AND x.2 IN ('amortization', 'maturity') AND x.4 = 0 AND x.3 > 0, future_rows),
       toNullable(arraySum(arrayMap(x -> x.3, arrayFilter(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 30) AND x.2 IN ('amortization', 'maturity') AND x.4 = 0 AND x.3 > 0, future_rows)))),
       CAST(NULL AS Nullable(Float64))) AS principal_due_30d,
    toUInt8(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 1) AND x.2 IN ('amortization', 'maturity'), future_rows)
            OR (has_put = 1 AND put_date > settle_date AND put_date <= addDays(settle_date, 1))) AS fits_horizon_1d,
    toUInt8(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 7) AND x.2 IN ('amortization', 'maturity'), future_rows)
            OR (has_put = 1 AND put_date > settle_date AND put_date <= addDays(settle_date, 7))) AS fits_horizon_7d,
    toUInt8(arrayExists(x -> x.1 > settle_date AND x.1 <= addDays(settle_date, 30) AND x.2 IN ('amortization', 'maturity'), future_rows)
            OR (has_put = 1 AND put_date > settle_date AND put_date <= addDays(settle_date, 30))) AS fits_horizon_30d,
    avg_daily_turnover_7d,
    now('Europe/Moscow') AS updated_at
FROM final
`

func scanBondYieldSQLRow(rows driver.Rows) (bondYieldRow, error) {
	var row bondYieldRow
	var maturity, put, call, yieldDate, priceTime, lastTradeTime, nextCoupon *time.Time
	var accrued, dirty, couponRate, currentYield *float64
	var ytm, ytp, ytc, ytw, chosen, duration, modified *float64
	var bid, ask, spread *float64
	var buyPrice, buyYTM, buyYTP, buyYTC, buyYTW, buyChosen, buyDuration, buyModified *float64
	var daysToNext *int32
	var coupon1, coupon7, coupon30, principal1, principal7, principal30 *float64
	var avgTurnover7d *float64
	err := rows.Scan(
		&row.Date,
		&row.SecID, &row.Isin, &row.Board, &row.ShortName, &row.InstrumentType,
		&row.Currency, &row.CouponType, &row.FaceValue,
		&maturity, &put, &call, &yieldDate, &row.YieldDateType,
		&row.CleanPrice, &row.PriceSource, &priceTime,
		&accrued, &dirty, &couponRate, &currentYield,
		&ytm, &ytp, &ytc, &ytw, &chosen, &duration, &modified,
		&row.CashflowCount, &bid, &ask, &spread,
		&row.TradeCount, &lastTradeTime, &row.LiquidityStatus, &row.RiskFlags, &row.RiskLevel,
		&row.CalculationStatus, &row.SettleDate, &row.LotSize,
		&buyPrice, &row.BuyPriceSource, &buyYTM, &buyYTP, &buyYTC, &buyYTW,
		&buyChosen, &buyDuration, &buyModified,
		&nextCoupon, &daysToNext,
		&coupon1, &coupon7, &coupon30, &principal1, &principal7, &principal30,
		&row.FitsHorizon1d, &row.FitsHorizon7d, &row.FitsHorizon30d,
		&avgTurnover7d, &row.UpdatedAt,
	)
	if err != nil {
		return row, err
	}
	row.MaturityDate = derefTime(maturity)
	row.PutDate = derefTime(put)
	row.CallDate = derefTime(call)
	row.YieldDate = derefTime(yieldDate)
	row.PriceTime = derefTime(priceTime)
	row.LastTradeTime = derefTime(lastTradeTime)
	row.NextCouponDate = derefTime(nextCoupon)
	row.YieldToPutOrMaturity = chosen
	row.Duration = duration
	row.ModifiedDuration = modified
	row.AccruedInterest = accrued
	row.DirtyPrice = dirty
	row.CouponRate = couponRate
	row.CurrentYield = currentYield
	row.YTM = ytm
	row.YTP = ytp
	row.YTC = ytc
	row.YTW = ytw
	row.Bid = bid
	row.Ask = ask
	row.SpreadBP = spread
	row.BuyPrice = buyPrice
	row.BuyYTM = buyYTM
	row.BuyYTP = buyYTP
	row.BuyYTC = buyYTC
	row.BuyYTW = buyYTW
	row.BuyYieldToPutOrMaturity = buyChosen
	row.BuyDuration = buyDuration
	row.BuyModifiedDuration = buyModified
	row.DaysToNextCoupon = daysToNext
	row.CouponDue1d = coupon1
	row.CouponDue7d = coupon7
	row.CouponDue30d = coupon30
	row.PrincipalDue1d = principal1
	row.PrincipalDue7d = principal7
	row.PrincipalDue30d = principal30
	row.AvgDailyTurnover7d = avgTurnover7d
	return row, nil
}

func derefTime(value *time.Time) time.Time {
	if value == nil {
		return time.Time{}
	}
	return *value
}
