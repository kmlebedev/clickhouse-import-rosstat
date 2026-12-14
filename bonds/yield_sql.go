package bonds

import (
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// bondYieldCalcQuery собирает SQL-расчёт доходности. Арифметика (НКД, dirty price,
// бисекция эффективной доходности, дюрация, статусы, risk flags, горизонтные факты)
// выполняется в ClickHouse; Go только подставляет дату расчёта и пустые CTE для
// отсутствующих таблиц Transaq.
func bondYieldCalcQuery(calcDate time.Time, hasSec, hasTrades, hasQuotes, hasCandles bool) string {
	q := bondYieldCalcSQL
	q = strings.ReplaceAll(q, "{{CALC_DATE}}", calcDate.Format("2006-01-02"))
	q = strings.ReplaceAll(q, "{{SECMETA_CTE}}", bondSecMetaCTE(hasSec))
	q = strings.ReplaceAll(q, "{{TRADES_CTE}}", bondTradesCTE(hasTrades))
	q = strings.ReplaceAll(q, "{{QUOTES_CTE}}", bondQuotesCTE(hasQuotes))
	q = strings.ReplaceAll(q, "{{CANDLES_CTE}}", bondCandlesCTE(hasCandles))
	return q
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

func bondTradesCTE(has bool) string {
	if !has {
		return `trades AS (
    SELECT '' AS sec_code, '' AS board, toFloat64(0) AS last_price,
           toDateTime(0, 'Europe/Moscow') AS last_time, toUInt32(0) AS trade_count,
           toUInt8(0) AS present
    WHERE 0
)`
	}
	return `trades AS (
    SELECT sec_code, board,
           argMax(price, time) AS last_price,
           max(time) AS last_time,
           toUInt32(countIf(toDate(time, 'Europe/Moscow') = (SELECT calc_date FROM params))) AS trade_count,
           toUInt8(1) AS present
    FROM transaq_trades FINAL
    WHERE board IN ('TQCB', 'TQOB') AND time >= now() - INTERVAL 30 DAY AND price > 0
    GROUP BY sec_code, board
)`
}

func bondQuotesCTE(has bool) string {
	if !has {
		return `quotes AS (
    SELECT '' AS sec_code, '' AS board, toFloat64(0) AS bid, toFloat64(0) AS ask,
           toDateTime(0, 'Europe/Moscow') AS quote_time, toUInt8(0) AS present
    WHERE 0
)`
	}
	return `quotes AS (
    SELECT sec_code, board,
           toFloat64(maxIf(price, level_buy > 0)) AS bid,
           toFloat64(minIf(price, level_sell > 0)) AS ask,
           max(level_time) AS quote_time,
           toUInt8(1) AS present
    FROM (
        SELECT sec_code, board, price, level_buy, level_sell, level_time,
               max(level_time) OVER (PARTITION BY sec_code, board) AS last_time
        FROM (
            SELECT sec_code, board, price,
                   argMax(buy, time) AS level_buy,
                   argMax(Sell, time) AS level_sell,
                   max(time) AS level_time
            FROM transaq_quotes FINAL
            WHERE board IN ('TQCB', 'TQOB') AND time >= now() - INTERVAL 30 DAY AND price > 0
            GROUP BY sec_code, board, price
        )
    )
    WHERE toDate(level_time, 'Europe/Moscow') = toDate(last_time, 'Europe/Moscow')
    GROUP BY sec_code, board
)`
}

func bondCandlesCTE(has bool) string {
	if !has {
		return `candles AS (
    SELECT '' AS sec_code, toFloat64(0) AS last_close,
           toDateTime(0, 'Europe/Moscow') AS last_time, toUInt8(0) AS present
    WHERE 0
)`
	}
	return `candles AS (
    SELECT sec_code, argMax(close, date) AS last_close, max(date) AS last_time,
           toUInt8(1) AS present
    FROM transaq_candles
    WHERE period = 1 AND date >= now() - INTERVAL 30 DAY AND close > 0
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
cf AS (
    SELECT secid,
           any(isin) AS isin,
           any(board) AS board,
           any(short_name) AS short_name,
           any(instrument_type) AS instrument_type,
           any(currency) AS currency,
           any(coupon_type) AS coupon_type,
           any(face_value) AS face_value,
           any(list_level) AS list_level,
           arraySort(x -> (x.1, x.2),
                     groupArray(tuple(date, kind, coalesce(amount, 0), toUInt8(amount IS NULL),
                                     coalesce(period_start, toDate(0)), coalesce(price, 0),
                                     toUInt8(price IS NOT NULL)))) AS r
    FROM v_bond_cashflow_calendar
    GROUP BY secid
),
{{SECMETA_CTE}},
{{TRADES_CTE}},
{{QUOTES_CTE}},
{{CANDLES_CTE}},
m1a AS (
    SELECT cf.secid AS secid, cf.isin AS isin, cf.board AS board, cf.short_name AS short_name,
           cf.instrument_type AS instrument_type, cf.currency AS cf_currency,
           cf.coupon_type AS coupon_type, cf.face_value AS face_value, cf.list_level AS list_level, cf.r AS r,
           p.calc_date AS calc_date, p.settle_date AS settle_date,
           sm.lot_size AS lot_size,
           if(sm.currency != '', if(sm.currency = 'RUR', 'RUB', sm.currency),
              if(cf.currency = 'SUR', 'RUB', if(cf.currency = 'RUR', 'RUB', cf.currency))) AS cur,
           t.present AS t_present, t.last_price AS last_price, t.last_time AS last_time, t.trade_count AS trade_count,
           q.present AS q_present, q.bid AS q_bid, q.ask AS q_ask, q.quote_time AS quote_time,
           c.present AS c_present, c.last_close AS last_close, c.last_time AS c_last_time,
           toUInt8(q.present = 1 AND NOT (q.bid > 0 AND q.ask > 0 AND q.bid >= q.ask)
                   AND (q.bid > 0 OR q.ask > 0)) AS q_valid,
           if(q.bid > 0 AND q.ask > 0, (q.bid + q.ask) / 2, if(q.bid > 0, q.bid, q.ask)) AS q_price
    FROM cf
    CROSS JOIN params p
    LEFT JOIN secmeta sm ON sm.secid = cf.secid AND sm.board = cf.board
    LEFT JOIN trades t ON t.sec_code = cf.secid AND t.board = cf.board
    LEFT JOIN quotes q ON q.sec_code = cf.secid AND q.board = cf.board
    LEFT JOIN candles c ON c.sec_code = cf.secid
    WHERE cf.board IN ('TQCB', 'TQOB') AND cf.instrument_type != 'offer'
),
m1b AS (
    SELECT secid, isin, board, short_name,
           if(instrument_type = '', if(board = 'TQOB', 'ofz_bond', 'corporate_bond'), instrument_type) AS instrument_type,
           cur AS currency, coupon_type, face_value, list_level, r, calc_date, settle_date, lot_size,
           multiIf(t_present = 1 AND last_price > 0, 'transaq_trade',
                   q_valid = 1 AND q_price > 0, 'transaq_quote',
                   c_present = 1 AND last_close > 0, 'transaq_candle', '') AS price_source,
           multiIf(t_present = 1 AND last_price > 0, toNullable(last_price),
                   q_valid = 1 AND q_price > 0, toNullable(q_price),
                   c_present = 1 AND last_close > 0, toNullable(last_close),
                   CAST(NULL AS Nullable(Float64))) AS clean_price,
           multiIf(t_present = 1 AND last_price > 0, toNullable(last_time),
                   q_valid = 1 AND q_price > 0, toNullable(quote_time),
                   c_present = 1 AND last_close > 0, toNullable(c_last_time),
                   CAST(NULL AS Nullable(DateTime('Europe/Moscow')))) AS price_time,
           if(q_valid = 1 AND q_bid > 0, toNullable(q_bid), CAST(NULL AS Nullable(Float64))) AS bid,
           if(q_valid = 1 AND q_ask > 0, toNullable(q_ask), CAST(NULL AS Nullable(Float64))) AS ask,
           if(t_present = 1, trade_count, toUInt32(0)) AS trade_count,
           if(t_present = 1, toNullable(last_time), CAST(NULL AS Nullable(DateTime('Europe/Moscow')))) AS last_trade_time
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
           if(clean_price IS NOT NULL AND clean_price > 0 AND price_source = 'transaq_trade', 'traded',
              if(clean_price IS NOT NULL AND clean_price > 0 AND price_source = 'transaq_quote', 'quoted',
                 if(clean_price IS NOT NULL AND clean_price > 0 AND price_source = 'transaq_candle', 'stale', 'none'))) AS liquidity_status,
           if(bid IS NOT NULL AND ask IS NOT NULL AND bid > 0 AND ask > 0 AND ask >= bid AND (bid + ask) > 0,
              (ask - bid) / ((bid + ask) / 2) * 10000, CAST(NULL AS Nullable(Float64))) AS spread_bp
    FROM m5
),
m7 AS (
    SELECT *,
           if(coupon_rate IS NOT NULL AND clean_price IS NOT NULL AND clean_price > 0,
              coupon_rate / clean_price * 100, CAST(NULL AS Nullable(Float64))) AS current_yield,
           arrayMap(x -> x.1, known_flows) AS dummy_fdates
    FROM m6
),
gap_rows AS (
    SELECT secid, 'maturity' AS hkind, settle_date, r, maturity_date AS h,
           arrayFilter(x -> x.2 = 'coupon' AND x.1 <= maturity_date, r) AS cp
    FROM m7 WHERE maturity_date != toDate(0)
    UNION ALL
    SELECT secid, 'put', settle_date, r, put_date,
           arrayFilter(x -> x.2 = 'coupon' AND x.1 <= put_date, r)
    FROM m7 WHERE has_put
    UNION ALL
    SELECT secid, 'call', settle_date, r, call_date,
           arrayFilter(x -> x.2 = 'coupon' AND x.1 <= call_date, r)
    FROM m7 WHERE has_call
),
gap1 AS (
    SELECT *,
           length(cp) AS n,
           arrayElement(cp, if(length(cp) > 0, length(cp), 1)) AS last_c,
           arrayElement(cp, if(length(cp) > 1, length(cp) - 1, 1)) AS prev_c
    FROM gap_rows
),
gap2 AS (
    SELECT *,
           if(n > 0,
              if(tupleElement(last_c, 5) != toDate(0) AND tupleElement(last_c, 1) > tupleElement(last_c, 5),
                 dateDiff('day', tupleElement(last_c, 5), tupleElement(last_c, 1)),
                 if(n >= 2, dateDiff('day', tupleElement(prev_c, 1), tupleElement(last_c, 1)), 0)),
              0) AS period
    FROM gap1
),
gap3 AS (
    SELECT *,
           if(period <= 0, '',
              if(arrayExists(i -> tupleElement(arrayElement(cp, i + 1), 1) > settle_date
                              AND dateDiff('day', tupleElement(arrayElement(cp, i), 1),
                                           tupleElement(arrayElement(cp, i + 1), 1)) > intDiv(period * 3, 2),
                            range(1, n)), 'missing_schedule',
                 if(
                    (if(length(arrayMap(x -> x.1, arrayFilter(x -> x.2 IN ('amortization', 'maturity')
                                                                    AND x.1 > tupleElement(last_c, 1) AND x.1 <= h, r))) > 0,
                        arrayMin(arrayMap(x -> x.1, arrayFilter(x -> x.2 IN ('amortization', 'maturity')
                                                                 AND x.1 > tupleElement(last_c, 1) AND x.1 <= h, r))),
                        h) > tupleElement(last_c, 1))
                    AND dateDiff('day', tupleElement(last_c, 1),
                        if(length(arrayMap(x -> x.1, arrayFilter(x -> x.2 IN ('amortization', 'maturity')
                                                                    AND x.1 > tupleElement(last_c, 1) AND x.1 <= h, r))) > 0,
                           arrayMin(arrayMap(x -> x.1, arrayFilter(x -> x.2 IN ('amortization', 'maturity')
                                                                   AND x.1 > tupleElement(last_c, 1) AND x.1 <= h, r))),
                           h)) > intDiv(period * 3, 2),
                    'missing_schedule', ''))) AS gap
    FROM gap2
),
gaps AS (
    SELECT secid,
           maxIf(gap, hkind = 'maturity') AS gap_m,
           maxIf(gap, hkind = 'put') AS gap_p,
           maxIf(gap, hkind = 'call') AS gap_c
    FROM gap3
    GROUP BY secid
),
m8 AS (
    SELECT m7.*, gaps.gap_m, gaps.gap_p, gaps.gap_c,
           toUInt8(maturity_date != toDate(0) AND arrayExists(d -> d <= maturity_date, unknown_coupon_dates)) AS maturity_unknown,
           toUInt8(has_put AND arrayExists(d -> d <= put_date, unknown_coupon_dates)) AS put_unknown,
           toUInt8(has_call AND arrayExists(d -> d <= call_date, unknown_coupon_dates)) AS call_unknown
    FROM m7 LEFT JOIN gaps ON gaps.secid = m7.secid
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
scenarios_base AS (
    SELECT secid, settle_date, 'maturity' AS hkind, maturity_date AS ydate, fdates, famts, dirty_pct
    FROM m12 WHERE base_ready = 1 AND maturity_ok = 1
    UNION ALL
    SELECT secid, settle_date, 'put', put_date, put_fdates, put_famts, dirty_pct
    FROM m12 WHERE base_ready = 1 AND put_ok = 1
    UNION ALL
    SELECT secid, settle_date, 'call', call_date, call_fdates, call_famts, dirty_pct
    FROM m12 WHERE base_ready = 1 AND call_ok = 1
),
scenarios AS (
    SELECT secid, settle_date, hkind, 'clean' AS basis, ydate, fdates, famts, dirty_pct
    FROM scenarios_base
    UNION ALL
    SELECT b.secid, b.settle_date, b.hkind, 'ask', b.ydate, b.fdates, b.famts,
           (m.ask * m.face_value / 100 + m.accrued) / m.face_value * 100
    FROM scenarios_base b
    INNER JOIN m12 m ON m.secid = b.secid
    WHERE m.ask IS NOT NULL AND m.ask > 0 AND m.accrued_ok = 1 AND m.face_value > 0
),
sy AS (
    SELECT secid, hkind, basis, ydate, fdates, famts,
           ifNull(dirty_pct, toFloat64(0)) AS dirty_pct,
           arrayMap(d -> toFloat64(dateDiff('day', settle_date, d)) / 365.0, fdates) AS years
    FROM scenarios
),
ycalc AS (
    SELECT *,
           if(length(famts) > 0 AND dirty_pct > 0 AND isFinite(dirty_pct)
              AND arraySum(arrayMap((y, a) -> a / pow(1 + (-0.99), y), years, famts)) > dirty_pct,
              arrayFold(
                  (acc, i) -> if(
                      arraySum(arrayMap((y, a) -> a / pow(1 + (acc[1] + acc[2]) / 2, y), years, famts)) - dirty_pct > 0,
                      [(acc[1] + acc[2]) / 2, acc[2]],
                      [acc[1], (acc[1] + acc[2]) / 2]
                  ),
                  range(60), [-0.99, 1e9]
              ), [-1.0, -1.0]) AS bracket
    FROM sy
),
ycalc2 AS (
    SELECT *,
           if(length(famts) > 0 AND dirty_pct > 0
              AND NOT (bracket[1] = -1.0 AND bracket[2] = -1.0)
              AND isFinite(((bracket[1] + bracket[2]) / 2) * 100)
              AND abs(arraySum(arrayMap((y, a) -> a / pow(1 + ((bracket[1] + bracket[2]) / 2), y), years, famts)) - dirty_pct)
                  <= 1e-6 * greatest(1.0, dirty_pct),
              ((bracket[1] + bracket[2]) / 2) * 100, CAST(NULL AS Nullable(Float64))) AS yield_pct
    FROM ycalc
),
ycalc3 AS (
    SELECT *,
           if(yield_pct IS NOT NULL AND length(famts) > 0,
              arraySum(arrayMap((y, a) -> a / pow(1 + assumeNotNull(yield_pct) / 100, y), years, famts)),
              CAST(NULL AS Nullable(Float64))) AS pv_sum
    FROM ycalc2
),
ydur AS (
    SELECT *,
           if(yield_pct IS NOT NULL AND pv_sum IS NOT NULL AND pv_sum > 0,
              arraySum(arrayMap((y, a) -> y * a / pow(1 + assumeNotNull(yield_pct) / 100, y), years, famts)) / assumeNotNull(pv_sum),
              CAST(NULL AS Nullable(Float64))) AS duration
    FROM ycalc3
),
piv AS (
    SELECT secid,
           maxIf(yield_pct, basis = 'clean' AND hkind = 'maturity') AS ytm,
           maxIf(yield_pct, basis = 'clean' AND hkind = 'put') AS ytp,
           maxIf(yield_pct, basis = 'clean' AND hkind = 'call') AS ytc,
           maxIf(duration, basis = 'clean' AND hkind = 'maturity') AS dur_m,
           maxIf(duration, basis = 'clean' AND hkind = 'put') AS dur_p,
           maxIf(yield_pct, basis = 'ask' AND hkind = 'maturity') AS buy_ytm,
           maxIf(yield_pct, basis = 'ask' AND hkind = 'put') AS buy_ytp,
           maxIf(yield_pct, basis = 'ask' AND hkind = 'call') AS buy_ytc,
           maxIf(duration, basis = 'ask' AND hkind = 'maturity') AS buy_dur_m,
           maxIf(duration, basis = 'ask' AND hkind = 'put') AS buy_dur_p
    FROM ydur
    GROUP BY secid
),
j AS (
    SELECT m12.*,
           piv.ytm AS ytm, piv.ytp AS ytp, piv.ytc AS ytc,
           piv.dur_m AS dur_m, piv.dur_p AS dur_p,
           piv.buy_ytm AS buy_ytm, piv.buy_ytp AS buy_ytp, piv.buy_ytc AS buy_ytc,
           piv.buy_dur_m AS buy_dur_m, piv.buy_dur_p AS buy_dur_p
    FROM m12 LEFT JOIN piv ON piv.secid = m12.secid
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
           if(buy_ytp IS NOT NULL, put_date, if(buy_ytm IS NOT NULL, maturity_date, toDate(0))) AS buy_yield_date,
           if(buy_ytp IS NOT NULL, 'put', if(buy_ytm IS NOT NULL, 'maturity', '')) AS buy_yield_date_type,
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
j4 AS (
    SELECT *,
           if(ask IS NOT NULL AND ask > 0,
              if(buy_ytp IS NOT NULL, buy_ytp, buy_ytm),
              if(ytp IS NOT NULL, ytp, ytm)) AS buy_yield_to_put_or_maturity,
           if(ask IS NOT NULL AND ask > 0,
              if(buy_ytp IS NOT NULL, buy_ytp, buy_ytm),
              if(ytp IS NOT NULL, ytp, ytm)) AS final_buy_chosen,
           if(ask IS NOT NULL AND ask > 0,
              if(buy_ytp IS NOT NULL, 'put', if(buy_ytm IS NOT NULL, 'maturity', '')),
              if(ytp IS NOT NULL, 'put', if(ytm IS NOT NULL, 'maturity', ''))) AS final_buy_date_type,
           if(ask IS NOT NULL AND ask > 0,
              if(buy_ytp IS NOT NULL, put_date, if(buy_ytm IS NOT NULL, maturity_date, toDate(0))),
              if(ytp IS NOT NULL, put_date, if(ytm IS NOT NULL, maturity_date, toDate(0)))) AS final_buy_date
    FROM j3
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
    FROM j4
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
               if(liquidity_status = 'quoted' AND (bid IS NULL OR bid <= 0), 'no_bid', ''),
               if(trade_count = 0 AND price_source != 'transaq_trade', 'no_trades', ''),
               if(trade_count > 0 AND trade_count < 3, 'low_turnover', ''),
               if(spread_bp IS NOT NULL AND spread_bp > 200, 'wide_spread', ''),
               if(price_time IS NOT NULL AND dateDiff('day', toDate(price_time), calc_date) > 3, 'price_stale', ''),
               if((ytm IS NOT NULL OR ytp IS NOT NULL OR ytc IS NOT NULL) AND coupon_type = 'indexed', 'indexed_nominal', ''),
               if((ytm IS NOT NULL OR ytp IS NOT NULL OR ytc IS NOT NULL) AND coupon_type = 'floating'
                  AND length(arrayFilter(x -> x.1 > settle_date AND x.1 <= if(yield_date != toDate(0), yield_date, maturity_date)
                                         AND x.4 = 0 AND x.3 > 0, future_coupons)) > 1, 'floating_coupon_assumed', '')
           ]) AS flags_arr
    FROM j5
),
final AS (
    SELECT *,
           arrayStringConcat(flags_arr, ',') AS risk_flags,
           multiIf(arrayExists(x -> x IN ('very_high_yield_gt_80', 'no_bid', 'price_stale', 'yield_outlier'), flags_arr), 'high',
                   arrayExists(x -> x IN ('high_yield_gt_40', 'wide_spread', 'low_turnover', 'no_trades',
                                          'floating_coupon_assumed', 'indexed_nominal'), flags_arr), 'medium',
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
		&row.UpdatedAt,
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
	return row, nil
}

func derefTime(value *time.Time) time.Time {
	if value == nil {
		return time.Time{}
	}
	return *value
}
