package bonds

import (
	"strconv"
	"strings"
	"time"
)

// SQL-расчёт будущих купонов флоатеров (пункт ofz-market/1.15). Общая формула для любого
// поддержанного выпуска — накопленный индекс траектории bond_index_path:
//
//	avg  = (cum(e′) − cum(s′))·365/D·100            (simple)
//	avg  = (exp(cum_log(e′) − cum_log(s′)) − 1)·365/D·100  (compound)
//	rate = avg + spread;  amount = face_at_start · rate/100 · days/365
//
// Калибровка спреда и выбор (base, window, accrual) повторяют Go-оракул projectFloatingCoupons;
// совпадение проверяет TestCouponProjectionSQLParityLive. Массивы траектории подставляются
// скалярными подзапросами — константами запроса, чтобы не копироваться на каждую строку.

type couponProjectionQueryMeta struct {
	CalcDate       time.Time
	UpdatedAt      time.Time
	CurrentKeyRate *float64
	NextMeeting    time.Time
}

const couponProjectionInsertColumns = `date, secid, cashflow_date, period_start, period_end, face_value,
    base_index, lag_mode, index_window, accrual, path_conflict, spread_pp, index_avg_pct,
    projected_rate_pct, projected_amount, history_periods, fit_error_pp, status, method,
    forecast_release_date, current_key_rate, next_meeting_date, updated_at`

func sqlDateLiteral(t time.Time) string {
	return "toDate('" + dateOnly(t).Format(dateLayout) + "')"
}

func sqlNullableDate(t time.Time) string {
	if t.IsZero() {
		return "CAST(NULL AS Nullable(Date))"
	}
	return "toNullable(" + sqlDateLiteral(t) + ")"
}

func sqlNullableFloat(v *float64) string {
	if v == nil {
		return "CAST(NULL AS Nullable(Float64))"
	}
	return "toNullable(toFloat64(" + strconv.FormatFloat(*v, 'g', -1, 64) + "))"
}

func sqlFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// sqlDayValid — день d лежит в траектории; sqlDayIdx — его индекс (1-based) в массивах.
func sqlDayValid(d string) string {
	return "(" + d + " >= p_first AND dateDiff('day', p_first, " + d + ") < p_n)"
}

func sqlDayIdx(d string) string {
	return "(toInt64(dateDiff('day', p_first, " + d + ")) + 1)"
}

// sqlShift — день на shift рабочих дней раньше d (shift = 0 → d); вне траектории — toDate(0).
func sqlShift(d, shift string) string {
	idx := sqlDayIdx(d)
	return "if(" + shift + " = 0, " + d + ", if(" + sqlDayValid(d) + " AND p_bd[" + idx + "] > " + shift +
		", p_bdday[toInt64(p_bd[" + idx + "]) - " + shift + "], toDate(0)))"
}

// sqlWindowRate — средняя ставка индекса base за окно [ws, we) с начислением accrual; NULL — окно
// вне траектории.
func sqlWindowRate(base, accrual, ws, we string) string {
	is, ie := sqlDayIdx(ws), sqlDayIdx(we)
	simple := "if(" + base + " = 'key_rate', p_ck[" + ie + "] - p_ck[" + is + "], p_cr[" + ie + "] - p_cr[" + is + "])"
	logSum := "if(" + base + " = 'key_rate', p_lk[" + ie + "] - p_lk[" + is + "], p_lr[" + ie + "] - p_lr[" + is + "])"
	days := "dateDiff('day', " + ws + ", " + we + ")"
	return "if(" + sqlDayValid(ws) + " AND " + sqlDayValid(we) + " AND " + we + " > " + ws + ", toNullable(if(" + accrual +
		" = 'simple', " + simple + ", exp(" + logSum + ") - 1) * 365 / " + days + " * 100), CAST(NULL AS Nullable(Float64)))"
}

// sqlFaceAt — номинал на начало периода s из текущего номинала и амортизаций (projectionFaceAtStart).
func sqlFaceAt(s string) string {
	f := "(face + if(" + s + " < calc, arraySum(arrayMap(x -> if(x.1 > " + s + " AND x.1 <= calc, x.2, 0), am)), " +
		"-arraySum(arrayMap(x -> if(x.1 > calc AND x.1 <= " + s + ", x.2, 0), am))))"
	return "if(" + f + " < " + sqlFloat(projectionFaceEpsilon) + ", 0, " + f + ")"
}

// sqlCandidateGrid — все кандидаты в порядке простоты: (accrual_idx, window_idx, shift, base_idx,
// accrual, window).
func sqlCandidateGrid() string {
	type w struct {
		name  string
		shift int
	}
	windows := []w{{projectionWindowSame0, 0}, {projectionWindowSame5, 5}, {projectionWindowSame7, 7}, {projectionWindowPrevious, 0}}
	var parts []string
	for ai, accrual := range []string{projectionAccrualSimple, projectionAccrualCompound} {
		for wi, win := range windows {
			for bi := 1; bi <= 2; bi++ {
				parts = append(parts, "("+strconv.Itoa(ai)+", "+strconv.Itoa(wi)+", "+strconv.Itoa(win.shift)+", "+
					strconv.Itoa(bi)+", '"+accrual+"', '"+win.name+"')")
			}
		}
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func couponProjectionInsertQuery(meta couponProjectionQueryMeta) string {
	calc := sqlDateLiteral(meta.CalcDate)
	updatedAt := "toDateTime('" + meta.UpdatedAt.In(moscowLocation).Format("2006-01-02 15:04:05") + "', 'Europe/Moscow')"
	r := strings.NewReplacer(
		"{{CALC}}", calc,
		"{{UPDATED_AT}}", updatedAt,
		"{{CURRENT_KEY}}", sqlNullableFloat(meta.CurrentKeyRate),
		"{{NEXT_MEETING}}", sqlNullableDate(meta.NextMeeting),
		"{{MAX_HISTORY}}", strconv.Itoa(projectionMaxHistory),
		"{{MAX_FIT}}", sqlFloat(projectionMaxFitErrorPP),
		"{{TIE}}", sqlFloat(projectionTieTolerancePP),
		"{{GRID}}", sqlCandidateGrid(),
		"{{FACE_KNOWN}}", sqlFaceAt("cf_start"),
		"{{FACE_FUT}}", sqlFaceAt("cf_start"),
		"{{CAL_WS}}", sqlShiftOrPrev("cf_start", "p_start"),
		"{{CAL_WE}}", sqlShiftOrPrev("cf_end", "p_end"),
		"{{CAL_RATE}}", sqlWindowRate("base", "accrual", "ws", "we"),
		"{{REF_RATE}}", sqlWindowRate("bases[1]", "'simple'", "ref.1", "ref.2"),
		"{{FUT_WS}}", sqlShiftOrPrev("cf_start", "fp_start"),
		"{{FUT_WE}}", sqlShiftOrPrev("cf_end", "fp_end"),
		"{{FUT_RATE}}", sqlWindowRate("m_base", "m_accrual", "ws", "we"),
		"{{FUT_VALID}}", sqlDayValid("ws")+" AND "+sqlDayValid("we")+" AND we > ws",
		"{{FUT_CONFLICT}}", "arrayExists(x -> x = 1, arraySlice(p_conf, "+sqlDayIdx("ws")+", "+sqlDayIdx("we")+" - "+sqlDayIdx("ws")+"))",
	)
	return r.Replace(couponProjectionSQL)
}

// sqlShiftOrPrev — граница окна: previous → граница предыдущего периода (toDate(0) без него),
// same_N → сдвиг на N рабочих дней.
func sqlShiftOrPrev(d, prev string) string {
	return "if(win = 'previous', " + prev + ", " + sqlShift(d, "shift") + ")"
}

const couponProjectionSQL = `INSERT INTO bond_coupon_projection (` + couponProjectionInsertColumns + `)
WITH
    {{CALC}} AS calc,
    (
        SELECT tuple(
            min(day), toInt64(count()), any(forecast_release_date),
            arrayMap(x -> x.2, arraySort(groupArray((day, cum_key)))),
            arrayMap(x -> x.2, arraySort(groupArray((day, cum_ruonia)))),
            arrayMap(x -> x.2, arraySort(groupArray((day, cum_log_key)))),
            arrayMap(x -> x.2, arraySort(groupArray((day, cum_log_ruonia)))),
            arrayMap(x -> x.2, arraySort(groupArray((day, bd_index)))),
            arrayMap(x -> x.2, arraySort(groupArray((day, path_conflict)))),
            arraySort(groupArrayIf(day, is_business_day = 1)))
        FROM bond_index_path FINAL
        WHERE date = {{CALC}}
    ) AS pp,
    tupleElement(pp, 1) AS p_first,
    tupleElement(pp, 2) AS p_n,
    tupleElement(pp, 3) AS p_forecast,
    tupleElement(pp, 4) AS p_ck,
    tupleElement(pp, 5) AS p_cr,
    tupleElement(pp, 6) AS p_lk,
    tupleElement(pp, 7) AS p_lr,
    tupleElement(pp, 8) AS p_bd,
    tupleElement(pp, 9) AS p_conf,
    tupleElement(pp, 10) AS p_bdday,
bonds AS (
    SELECT secid, any(face_value) AS face, any(coupon_details) AS details, any(coupon_percent) AS pct,
           groupArrayIf((date, assumeNotNull(amount)), kind = 'amortization' AND ifNull(amount, 0) > 0) AS am,
           arraySort(groupArrayIf((date, assumeNotNull(period_start)),
               kind = 'coupon' AND period_start IS NOT NULL AND date > period_start)) AS cp,
           lowerUTF8(details) AS ld,
           multiIf(position(ld, 'ипц') > 0 OR position(ld, 'индекс потребительских') > 0, CAST([] AS Array(String)),
                   position(ld, 'ключев') > 0, ['key_rate'],
                   position(ld, 'ruonia') > 0, ['ruonia'],
                   ['key_rate', 'ruonia']) AS bases,
           position(ld, 'индекс') > 0 AS compound_ok
    FROM v_bond_cashflow_calendar
    WHERE coupon_type = 'floating'
    GROUP BY secid
),
coupons AS (
    SELECT secid, date AS cf_end, assumeNotNull(period_start) AS cf_start, amount,
           row_number() OVER w AS rn,
           lagInFrame(assumeNotNull(period_start)) OVER w AS lag_start,
           lagInFrame(date) OVER w AS lag_end
    FROM v_bond_cashflow_calendar
    WHERE coupon_type = 'floating' AND kind = 'coupon' AND period_start IS NOT NULL AND date > period_start
    WINDOW w AS (PARTITION BY secid ORDER BY date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),
known_all AS (
    SELECT c.secid AS secid, c.cf_start AS cf_start, c.cf_end AS cf_end, assumeNotNull(c.amount) AS amount,
           if(c.rn > 1, c.lag_start, toDate(0)) AS p_start, if(c.rn > 1, c.lag_end, toDate(0)) AS p_end,
           b.face AS face, b.am AS am, b.bases AS bases, b.compound_ok AS compound_ok,
           {{FACE_KNOWN}} AS face_start,
           row_number() OVER (PARTITION BY c.secid ORDER BY c.cf_end DESC) AS k
    FROM coupons AS c
    INNER JOIN bonds AS b ON b.secid = c.secid
    WHERE ifNull(c.amount, 0) > 0 AND c.cf_end <= calc AND length(b.bases) > 0 AND face_start > 0
),
known AS (
    SELECT *, count() OVER (PARTITION BY secid) AS n_known,
           amount / face_start * 365 / dateDiff('day', cf_start, cf_end) * 100 AS coupon_rate
    FROM known_all
    WHERE k <= {{MAX_HISTORY}}
),
cand AS (
    SELECT secid, coupon_rate, n_known, cf_start, cf_end, p_start, p_end,
           arrayJoin(arrayFilter(g -> g.4 <= length(bases) AND (g.1 = 0 OR compound_ok)
               AND (n_known >= 2 OR (g.1 = 0 AND g.2 = 0)), {{GRID}})) AS g,
           g.1 AS acc_idx, g.2 AS win_idx, g.3 AS shift, g.4 AS base_idx, g.5 AS accrual, g.6 AS win,
           bases[g.4] AS base,
           {{CAL_WS}} AS ws,
           {{CAL_WE}} AS we,
           {{CAL_RATE}} AS avg_rate
    FROM known
),
fits AS (
    SELECT secid, acc_idx, win_idx, base_idx, any(accrual) AS accrual, any(win) AS win, any(base) AS base,
           groupArray(coupon_rate - assumeNotNull(avg_rate)) AS spreads,
           arrayReduce('quantileExactInclusive(0.5)', spreads) AS med,
           arrayReduce('quantileExactInclusive(0.5)', arrayMap(x -> abs(x - med), spreads)) AS mad,
           length(spreads) AS hist,
           min(mad) OVER (PARTITION BY secid) AS best_mad
    FROM cand
    WHERE avg_rate IS NOT NULL
    GROUP BY secid, acc_idx, win_idx, base_idx
),
chosen AS (
    SELECT secid,
           argMin(tuple(base, win, accrual, med, mad, hist), tuple(acc_idx, win_idx, -toInt64(hist), base_idx)) AS t
    FROM fits
    WHERE mad <= best_mad + {{TIE}} + 1e-12
    GROUP BY secid
),
fallback AS (
    SELECT b.secid AS secid, b.bases AS bases, assumeNotNull(b.pct) AS pct,
           countIf(c.cf_start <= calc AND c.cf_end >= calc) AS n_cur,
           argMinIf((c.cf_start, c.cf_end), c.cf_end, c.cf_start <= calc AND c.cf_end >= calc) AS r_cur,
           countIf(c.cf_start <= calc) AS n_past,
           argMaxIf((c.cf_start, c.cf_end), c.cf_end, c.cf_start <= calc) AS r_past,
           countIf(c.cf_start >= calc) AS n_next,
           argMinIf((c.cf_start, c.cf_end), c.cf_end, c.cf_start >= calc) AS r_next,
           multiIf(n_cur > 0, r_cur, n_past > 0, r_past, r_next) AS ref,
           n_cur + n_past + n_next > 0 AS has_ref,
           {{REF_RATE}} AS ref_rate
    FROM bonds AS b
    INNER JOIN coupons AS c ON c.secid = b.secid
    WHERE length(b.bases) > 0 AND ifNull(b.pct, 0) > 0
      AND b.secid NOT IN (SELECT secid FROM known)
    GROUP BY b.secid, b.bases, b.pct
),
models AS (
    SELECT secid, t.1 AS m_base, t.2 AS m_window, t.3 AS m_accrual, t.4 AS m_spread,
           toNullable(t.5) AS m_fit, toUInt8(least(t.6, 255)) AS m_hist, 'history' AS m_method,
           if(t.5 > {{MAX_FIT}}, 'high_error', '') AS m_fail, toUInt8(1) AS has_model
    FROM chosen
    UNION ALL
    SELECT secid, bases[1] AS m_base, 'same_0' AS m_window, 'simple' AS m_accrual,
           pct - assumeNotNull(ref_rate) AS m_spread, CAST(NULL AS Nullable(Float64)) AS m_fit,
           toUInt8(0) AS m_hist, 'coupon_percent' AS m_method, '' AS m_fail, toUInt8(1) AS has_model
    FROM fallback
    WHERE has_ref AND ref_rate IS NOT NULL
),
fut AS (
    SELECT c.secid AS secid, c.cf_start AS cf_start, c.cf_end AS cf_end,
           b.face AS face, b.am AS am, b.bases AS bases,
           {{FACE_FUT}} AS face_start,
           arrayFilter(x -> x.1 <= c.cf_start, b.cp) AS prevs,
           length(prevs) > 0 AS has_prev,
           if(has_prev, prevs[-1].2, toDate(0)) AS fp_start,
           if(has_prev, prevs[-1].1, toDate(0)) AS fp_end,
           m.has_model AS has_model, m.m_base AS m_base, m.m_window AS m_window, m.m_accrual AS m_accrual,
           m.m_spread AS m_spread, m.m_fit AS m_fit, m.m_hist AS m_hist, m.m_method AS m_method, m.m_fail AS m_fail,
           if(m.m_window = 'previous' AND NOT has_prev, 'same_0', m.m_window) AS win,
           multiIf(win = 'same_5', 5, win = 'same_7', 7, 0) AS shift,
           {{FUT_WS}} AS ws,
           {{FUT_WE}} AS we,
           {{FUT_VALID}} AS bounds_ok,
           {{FUT_RATE}} AS avg_rate,
           if(bounds_ok, {{FUT_CONFLICT}}, 0) AS conflict,
           dateDiff('day', c.cf_start, c.cf_end) AS days,
           assumeNotNull(avg_rate) + m.m_spread AS rate,
           face_start * rate / 100 * days / 365 AS amount
    FROM coupons AS c
    INNER JOIN bonds AS b ON b.secid = c.secid
    LEFT JOIN models AS m ON m.secid = c.secid
    WHERE c.cf_end > calc AND NOT (ifNull(c.amount, 0) > 0 AND c.cf_start < calc)
)
SELECT
    calc AS date,
    secid,
    cf_end AS cashflow_date,
    toNullable(cf_start) AS period_start,
    cf_end AS period_end,
    face_start AS face_value,
    multiIf(p_forecast IS NULL OR has_model = 0, '', m_base) AS base_index,
    multiIf(p_forecast IS NULL OR has_model = 0, '', m_fail != '',
            if(m_window = 'previous', 'previous', 'same'), if(win = 'previous', 'previous', 'same')) AS lag_mode,
    multiIf(p_forecast IS NULL OR has_model = 0, '', m_fail != '', m_window, win) AS index_window,
    multiIf(p_forecast IS NULL OR has_model = 0, '', m_accrual) AS accrual,
    toUInt8(p_forecast IS NOT NULL AND has_model = 1 AND m_fail = '' AND conflict) AS path_conflict,
    if(p_forecast IS NOT NULL AND has_model = 1 AND m_fail = '' AND avg_rate IS NOT NULL AND face_start > 0 AND days > 0,
       toNullable(m_spread), CAST(NULL AS Nullable(Float64))) AS spread_pp,
    if(p_forecast IS NOT NULL AND has_model = 1 AND m_fail = '' AND avg_rate IS NOT NULL AND face_start > 0 AND days > 0,
       avg_rate, CAST(NULL AS Nullable(Float64))) AS index_avg_pct,
    if(status = 'ok', toNullable(rate), CAST(NULL AS Nullable(Float64))) AS projected_rate_pct,
    if(status = 'ok', toNullable(amount), CAST(NULL AS Nullable(Float64))) AS projected_amount,
    if(p_forecast IS NULL OR has_model = 0, toUInt8(0), m_hist) AS history_periods,
    if(p_forecast IS NULL OR has_model = 0, CAST(NULL AS Nullable(Float64)), m_fit) AS fit_error_pp,
    multiIf(p_forecast IS NULL, 'no_forecast',
            length(bases) = 0, 'unsupported_base',
            has_model = 0, 'insufficient_history',
            m_fail != '', m_fail,
            avg_rate IS NULL OR face_start <= 0 OR days <= 0, 'insufficient_history',
            rate <= 0 OR amount <= 0, 'high_error',
            'ok') AS status,
    multiIf(p_forecast IS NULL OR has_model = 0, '', m_method) AS method,
    if(p_forecast IS NULL, CAST(NULL AS Nullable(Date)), p_forecast) AS forecast_release_date,
    {{CURRENT_KEY}} AS current_key_rate,
    {{NEXT_MEETING}} AS next_meeting_date,
    {{UPDATED_AT}} AS updated_at
FROM fut`
