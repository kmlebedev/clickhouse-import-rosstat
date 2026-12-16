package bonds

import (
	"strings"

	"github.com/kmlebedev/clickhouse-import-rosstat/util"
)

// v_ofz_macro_regime — месячный макрорежим длинного конца ОФЗ (пункт ofz-market/1.16). Сетка
// месяцев с 2013-09; всё — только «на дату» (ASOF/≤ date), перцентили — по расширяющемуся окну.

// macroRegimeDynamic — метрики с изменением за 3 месяца и перцентилем на дату.
var macroRegimeDynamic = []string{"term_premium_10y", "slope_10y_1y_pp", "real_yield_10y_pp", "inflation_yoy",
	"infl_exp_households", "auction_cutoff_minus_secondary_pp"}

func macroRegimeDynamicSQL() string {
	var b strings.Builder
	for _, m := range macroRegimeDynamic {
		b.WriteString(",\n       " + m + " - lagInFrame(" + m + ", 3) OVER (ORDER BY month ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS " + m + "_chg_3m")
		b.WriteString(",\n       if(" + m + " IS NOT NULL AND length(groupArray(" + m + ") OVER w) >= 12, " +
			"100 * arrayCount(x -> x <= assumeNotNull(" + m + "), groupArray(" + m + ") OVER w) / length(groupArray(" + m + ") OVER w), NULL) AS " + m + "_pctl")
	}
	return b.String()
}

// macroRegimeGridSQL — месячная сетка с 2013-09: дата строки — последний будний день месяца или
// «сегодня» (today — SQL-выражение даты) для незакрытого месяца.
func macroRegimeGridSQL(today string) string {
	return `SELECT month, date, toUInt16(toYear(date) + 1) AS next_year, addMonths(date, -3) AS date_3m, 1 AS _one
    FROM (
        SELECT month, least(` + today + `, toLastDayOfMonth(month)) AS d0,
               d0 - multiIf(toDayOfWeek(d0) = 6, 1, toDayOfWeek(d0) = 7, 2, 0) AS date
        FROM (
            SELECT arrayJoin(arrayMap(i -> addMonths(toDate('2013-09-01'), i),
                   range(toUInt32(dateDiff('month', toDate('2013-09-01'), toStartOfMonth(` + today + `)) + 1)))) AS month
        )
    )
    WHERE date >= month`
}

var macroRegimeBaseSQL = `SELECT g.month AS month, g.date AS date,
       if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.term_premium_10y) AS term_premium_10y, if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.term_premium_5y) AS term_premium_5y,
       if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.term_premium_2y) AS term_premium_2y, if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.expected_10y) AS expected_10y, if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.ofz_10y) AS ofz_10y,
       if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.held_share_10y) AS held_share_10y, if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.forecast_horizon_year) AS forecast_horizon_year,
       if(dateDiff('day', s.sdate, g.date) > 10, NULL, s.ofz_1y) AS ofz_1y,
       if(dateDiff('day', s.sdate, g.date) > 10, NULL, s.slope_10y_1y_pp) AS slope_10y_1y_pp,
       if(dateDiff('day', s.sdate, g.date) > 10, NULL, s.ofz_10y_minus_key_rate_pp) AS ofz_10y_minus_key_rate_pp,
       if(dateDiff('day', s.sdate, g.date) > 10, NULL, s.real_yield_10y_pp) AS real_yield_10y_pp,
       k.key_rate AS key_rate,
       if(dateDiff('day', s.sdate, g.date) > 10, NULL, s.inflation_yoy) AS inflation_yoy,
       e.infl_exp AS infl_exp_households,
       fc.mid AS cbr_cpi_next_year_mid, fc.mid - fc3.mid AS cbr_cpi_revision_3m_pp,
       fk.mid AS cbr_key_rate_next_year_mid, fk.mid - fk3.mid AS cbr_key_rate_revision_3m_pp,
       if(dateDiff('day', tp.date, g.date) > 10, NULL, tp.futures_vs_forecast_pp) AS futures_vs_forecast_pp,
       a.placed_bn AS auction_placed_bn, a.demand_to_placed AS auction_demand_to_placed,
       a.cutoff_spread AS auction_cutoff_minus_secondary_pp
FROM (
` + macroRegimeGridSQL("today()") + `
) AS g
LEFT JOIN (
    SELECT month, max(date) AS date,
           maxIf(term_premium_pp, tenor = 10) AS term_premium_10y,
           maxIf(term_premium_pp, tenor = 5) AS term_premium_5y,
           maxIf(term_premium_pp, tenor = 2) AS term_premium_2y,
           maxIf(toNullable(expected_yield), tenor = 10) AS expected_10y,
           maxIf(zcyc_yield, tenor = 10) AS ofz_10y,
           maxIf(toNullable(held_share), tenor = 10) AS held_share_10y,
           max(forecast_horizon_year) AS forecast_horizon_year,
           if(maxIf(futures_used, tenor = 1) > 0,
              maxIf(toNullable(expected_yield - expected_yield_cbr), tenor = 1), NULL) AS futures_vs_forecast_pp
    FROM ofz_term_premium FINAL
    GROUP BY month
) AS tp ON tp.month = g.month
ASOF LEFT JOIN (
    SELECT date AS sdate, ofz_1y, slope_10y_1y_pp, ofz_10y_minus_key_rate_pp, real_yield_10y_pp,
           inflation_yoy, 1 AS _one
    FROM v_ofz_signal
) AS s ON g._one = s._one AND g.date >= s.sdate
ASOF LEFT JOIN (
    SELECT date AS kdate, toNullable(toFloat64(value)) AS key_rate, 1 AS _one
    FROM v_cbr_macro WHERE series = 'cbr_key_rate'
) AS k ON g._one = k._one AND g.date >= k.kdate
ASOF LEFT JOIN (
    SELECT date AS edate, toNullable(toFloat64(value)) AS infl_exp, 1 AS _one
    FROM cbr_infl_exp FINAL WHERE name = 'ожидаемая инфляция'
) AS e ON g._one = e._one AND g.date >= e.edate
ASOF LEFT JOIN (
    SELECT year, release_date, toNullable((lo + hi) / 2) AS mid FROM v_cbr_mt_forecast WHERE indicator = 'cpi_avg'
) AS fc ON g.next_year = fc.year AND g.date >= fc.release_date
ASOF LEFT JOIN (
    SELECT year, release_date, toNullable((lo + hi) / 2) AS mid FROM v_cbr_mt_forecast WHERE indicator = 'cpi_avg'
) AS fc3 ON g.next_year = fc3.year AND g.date_3m >= fc3.release_date
ASOF LEFT JOIN (
    SELECT year, release_date, toNullable((lo + hi) / 2) AS mid FROM v_cbr_mt_forecast WHERE indicator = 'key_rate_avg'
) AS fk ON g.next_year = fk.year AND g.date >= fk.release_date
ASOF LEFT JOIN (
    SELECT year, release_date, toNullable((lo + hi) / 2) AS mid FROM v_cbr_mt_forecast WHERE indicator = 'key_rate_avg'
) AS fk3 ON g.next_year = fk3.year AND g.date_3m >= fk3.release_date
LEFT JOIN (
    SELECT toStartOfMonth(date) AS month,
           sum(placed) / 1000 AS placed_bn,
           sumIf(demand, format = 'Аукцион' AND demand IS NOT NULL)
             / nullIf(sumIf(placed, format = 'Аукцион' AND demand IS NOT NULL), 0) AS demand_to_placed,
           sumIf(cutoff_minus_secondary_pp * placed,
                 format = 'Аукцион' AND paper_type = 'ОФЗ-ПД' AND cutoff_minus_secondary_pp IS NOT NULL)
             / nullIf(sumIf(placed, format = 'Аукцион' AND paper_type = 'ОФЗ-ПД'
                            AND cutoff_minus_secondary_pp IS NOT NULL), 0) AS cutoff_spread
    FROM v_ofz_stress
    GROUP BY month
) AS a ON a.month = g.month
SETTINGS join_use_nulls = 1`

var vOfzMacroRegime = util.View{
	Name:   "v_ofz_macro_regime",
	Tables: []string{ofzTermPremiumTable, "cbr_zcyc", "cbr_infl_exp"},
	Select: "SELECT *" + macroRegimeDynamicSQL() + "\nFROM (\n" + macroRegimeBaseSQL + "\n)\n" +
		"WINDOW w AS (ORDER BY month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\nORDER BY month\nSETTINGS join_use_nulls = 1",
	Comment: "Месячный макрорежим длинного конца ОФЗ (пункт ofz-market/1.16): премия за срок КБД против " +
		"ожидаемой ключевой ставки (траектория модели купонов флоатеров на данных, доступных на дату: факт, " +
		"фьючерсы MOEX KEYRATE, прогноз ЦБ key_rate_avg, подогнанный под средние за год; после горизонта прогноза — " +
		"середина последнего года) и подтверждающие метрики: кривая, инфляция и ожидания, прогноз ЦБ и его " +
		"пересмотры, аукционы Минфина. Строка — месяц с 2013-09; премия — с 2024-02 (первый выпуск прогноза ЦБ). " +
		"Всё «на дату», перцентили — только по прошлым месяцам. Методические скачки ожидаемой доходности и премии: " +
		"смена последнего года прогноза ЦБ (forecast_horizon_year, обычно в июле) и январь — заседания текущего " +
		"года, не покрытые фьючерсами, траектория держит на текущей ставке, а с января тот же прогноз начинает " +
		"действовать на весь следующий год (до 2026-09 фьючерсов нет, скачок ~0.2 п.п. на 10 лет и до 0.6 п.п. " +
		"на 2 года). Оговорка: календарь заседаний ЦБ читается без as-of " +
		"фильтра (расписание публикуется заранее). Это состояние метрик, не сигнал и не инвестиционная рекомендация.",
	Columns: macroRegimeColumnComments(),
}

func macroRegimeColumnComments() map[string]string {
	c := map[string]string{
		"month":                             "Месяц (первое число)",
		"date":                              "Дата снимка: последний будний день месяца или сегодня для незакрытого месяца",
		"term_premium_10y":                  "Премия за срок 10 лет, п.п.: КБД 10л минус ожидаемая эффективная доходность ключевой ставки на 10 лет; NULL до 2024-02 или если КБД старше 10 дней",
		"term_premium_5y":                   "Премия за срок 5 лет, п.п. (то же правило)",
		"term_premium_2y":                   "Премия за срок 2 года, п.п. (то же правило)",
		"expected_10y":                      "Ожидаемая эффективная доходность ключевой ставки на 10 лет по траектории на дату, %; до конца текущего года без фьючерсов — текущая ставка (январский методический скачок)",
		"ofz_10y":                           "КБД ЦБ 10 лет на дату снимка (не старше 10 дней), %",
		"held_share_10y":                    "Доля окна 10 лет за горизонтом прогноза ЦБ (там ставка — допущение «середина последнего года»), 0–1",
		"forecast_horizon_year":             "Последний год выпуска прогноза ЦБ на дату; его смена сдвигает длинный якорь — методический, а не рыночный скачок",
		"ofz_1y":                            "КБД 1 год, % (NULL, если КБД старше 10 дней)",
		"slope_10y_1y_pp":                   "Наклон КБД 10л − 1г, п.п. (NULL, если КБД старше 10 дней)",
		"ofz_10y_minus_key_rate_pp":         "КБД 10л минус ключевая ставка, п.п.; заменитель премии за срок до 2024 (NULL, если КБД старше 10 дней)",
		"real_yield_10y_pp":                 "КБД 10л минус ИПЦ г/г на дату публикации, п.п. (NULL, если КБД старше 10 дней)",
		"key_rate":                          "Ключевая ставка на дату снимка (последнее решение ЦБ не позже date), %",
		"inflation_yoy":                     "ИПЦ г/г по дате публикации, известный на дату последней КБД (не старше 10 дней, иначе NULL), %",
		"infl_exp_households":               "Инфляционные ожидания населения на год вперёд (ЦБ, последний опрос на дату), %",
		"cbr_cpi_next_year_mid":             "Прогноз ЦБ по инфляции (cpi_avg) на следующий год: середина диапазона из выпуска на дату, %",
		"cbr_cpi_revision_3m_pp":            "Пересмотр прогноза ЦБ по инфляции того же года за 3 месяца, п.п.",
		"cbr_key_rate_next_year_mid":        "Прогноз ЦБ по средней ключевой ставке (key_rate_avg) на следующий год: середина диапазона, %",
		"cbr_key_rate_revision_3m_pp":       "Пересмотр прогноза ЦБ по ставке того же года за 3 месяца, п.п.",
		"futures_vs_forecast_pp":            "Вклад фьючерсов KEYRATE в ожидания на год: ожидаемая доходность 1 год с фьючерсами минус без них, п.п. Без фьючерсов траектория держит текущую ставку до конца текущего года, поэтому на ближнем горизонте это фьючерсы против удержания ставки, а прогноз ЦБ входит со следующего года; NULL без фьючерсов",
		"auction_placed_bn":                 "Размещено ОФЗ за месяц (все аукционы, включая ДРПА), млрд руб.",
		"auction_demand_to_placed":          "Спрос / размещено на основных аукционах месяца (без ДРПА)",
		"auction_cutoff_minus_secondary_pp": "Отсечка минус вторичка на основных аукционах ОФЗ-ПД месяца, средневзвешенно по объёму, п.п.",
	}
	for _, m := range macroRegimeDynamic {
		c[m+"_chg_3m"] = "Изменение " + m + " за 3 месяца, п.п."
		c[m+"_pctl"] = "Перцентиль " + m + " среди всех месяцев до даты включительно, %; NULL, если точек меньше 12"
	}
	return c
}
