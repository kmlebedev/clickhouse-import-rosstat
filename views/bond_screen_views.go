package views

import (
	"context"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/chimport"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

// bondScreenView — единый экран ОФЗ + корпоративных + ВДО на глобальном as_of.
// Расчёт доходности уже лежит в bond_yield_daily; витрина только собирает
// срезы, ликвидность и рейтинг, не дублируя формулы.
var bondScreenView = util.View{
	Name: "v_bond_screen",
	Tables: []string{
		"v_bond_yield",
		"v_bond_liquidity",
		"v_bond_cashflow_calendar",
		"v_acra_ratings",
		"v_ofz_curve_compare",
	},
	Select: `WITH
as_of AS (
    SELECT max(date) AS as_of FROM v_bond_yield
),
y AS (
    SELECT * FROM v_bond_yield WHERE date = (SELECT as_of FROM as_of)
),
liq AS (
    SELECT sec_code, board,
           argMax(turnover, date) AS turnover,
           argMax(days_since_last_trade, date) AS days_since_last_trade,
           argMax(quote_age_sec, date) AS quote_age_sec,
           argMax(trade_count, date) AS trade_count,
           argMax(bid, date) AS bid,
           argMax(ask, date) AS ask,
           argMax(spread_bp, date) AS spread_bp
    FROM v_bond_liquidity
    GROUP BY sec_code, board
),
settle AS (
    SELECT max(settle_date) AS settle_date FROM y
),
cf AS (
    -- next_coupon_value берётся по тому же правилу, что и next_coupon_date снимка:
    -- первый купон строго после settle_date (T+1), а не после as_of.
    SELECT secid,
           any(list_level) AS list_level,
           any(bond_type) AS bond_type,
           any(bond_subtype) AS bond_subtype,
           if(countIf(kind = 'coupon' AND date > (SELECT settle_date FROM settle)) = 0, NULL,
              argMinIf(amount, date, kind = 'coupon' AND date > (SELECT settle_date FROM settle))) AS next_coupon_value
    FROM v_bond_cashflow_calendar
    GROUP BY secid
),
rating AS (
    SELECT isin, issuer, sector, rating, rating_status, rating_agency, rating_date,
           rating_action, rating_reason
    FROM v_acra_ratings
),
curve_d AS (
    SELECT max(date) AS d FROM v_ofz_curve_compare WHERE cbr_yield IS NOT NULL
),
curve AS (
    SELECT toFloat64(tenor) AS t, toFloat64(any(cbr_yield)) AS y
    FROM v_ofz_curve_compare
    WHERE date = (SELECT d FROM curve_d) AND cbr_yield IS NOT NULL
    GROUP BY t
),
pts AS (
    SELECT arraySort(x -> x.1, groupArray((t, y))) AS p FROM curve
),
base AS (
    SELECT y.date AS date, y.secid AS secid, y.isin AS isin, y.board AS board,
           y.short_name AS short_name, y.instrument_type AS instrument_type, y.currency AS currency,
           y.coupon_type AS coupon_type, y.face_value AS face_value,
           y.maturity_date AS maturity_date, y.put_date AS put_date, y.call_date AS call_date,
           y.yield_date AS yield_date, y.yield_date_type AS yield_date_type,
           y.clean_price AS clean_price, y.price_source AS price_source, y.price_time AS price_time,
           y.accrued_interest AS accrued_interest, y.dirty_price AS dirty_price,
           y.coupon_rate AS coupon_rate, y.current_yield AS current_yield,
           y.ytm AS ytm, y.ytp AS ytp, y.ytc AS ytc, y.ytw AS ytw,
           y.yield_to_put_or_maturity AS yield_to_put_or_maturity,
           y.duration AS duration, y.modified_duration AS modified_duration,
           y.cashflow_count AS cashflow_count,
           coalesce(liq.bid, y.bid) AS bid, coalesce(liq.ask, y.ask) AS ask,
           coalesce(liq.spread_bp, y.spread_bp) AS spread_bp,
           coalesce(liq.trade_count, y.trade_count) AS trade_count,
           y.last_trade_time AS last_trade_time,
           y.liquidity_status AS liquidity_status, y.risk_flags AS risk_flags, y.risk_level AS risk_level,
           y.calculation_status AS calculation_status, y.settle_date AS settle_date, y.lot_size AS lot_size,
           y.buy_price AS buy_price, y.buy_price_source AS buy_price_source,
           y.buy_ytm AS buy_ytm, y.buy_ytp AS buy_ytp, y.buy_ytc AS buy_ytc, y.buy_ytw AS buy_ytw,
           y.buy_yield_to_put_or_maturity AS buy_yield_to_put_or_maturity,
           y.buy_duration AS buy_duration, y.buy_modified_duration AS buy_modified_duration,
           y.next_coupon_date AS next_coupon_date, y.days_to_next_coupon AS days_to_next_coupon,
           y.coupon_due_1d AS coupon_due_1d, y.coupon_due_7d AS coupon_due_7d, y.coupon_due_30d AS coupon_due_30d,
           y.principal_due_1d AS principal_due_1d, y.principal_due_7d AS principal_due_7d,
           y.principal_due_30d AS principal_due_30d,
           y.fits_horizon_1d AS fits_horizon_1d, y.fits_horizon_7d AS fits_horizon_7d,
           y.fits_horizon_30d AS fits_horizon_30d, y.updated_at AS updated_at,
           y.avg_daily_turnover_7d AS avg_daily_turnover_7d,
           if(y.instrument_type = '', if(y.board = 'TQOB', 'ofz_bond', 'corporate_bond'), y.instrument_type) AS instrument_class,
           if(cf.list_level = '', '', cf.list_level) AS cf_list_level,
           if(cf.bond_type = '', '', cf.bond_type) AS bond_type,
           if(cf.bond_subtype = '', '', cf.bond_subtype) AS bond_subtype,
           if(cf.next_coupon_value IS NULL, NULL, cf.next_coupon_value) AS next_coupon_value,
           coalesce(liq.turnover, CAST(NULL AS Nullable(Float64))) AS turnover,
           coalesce(liq.days_since_last_trade, CAST(NULL AS Nullable(Int32))) AS days_since_last_trade,
           if(liq.quote_age_sec IS NULL, CAST(NULL AS Nullable(Int64)), toNullable(toInt64(liq.quote_age_sec))) AS quote_age_sec,
           if(rating.isin = '', '', rating.issuer) AS issuer,
           if(rating.isin = '', '', rating.sector) AS sector,
           if(rating.isin = '' OR rating.rating_status != 'active', NULL, rating.rating) AS rating,
           if(rating.isin = '', '', rating.rating_agency) AS rating_agency,
           if(rating.isin = '', NULL, rating.rating_date) AS rating_date,
           if(rating.isin = '', '', rating.rating_action) AS rating_action,
           if(rating.isin = '', 'missing', rating.rating_status) AS rating_status,
           if(rating.isin = '', 'not_rated_by_acra', rating.rating_reason) AS rating_reason,
           if(cf.list_level = '3', 1, 0) AS vdo_candidate,
           if(cf.list_level = '3', 'list_level_3_proxy', 'not_list_level_3') AS vdo_rule,
           pts.p AS curve_pts
    FROM y
    LEFT JOIN liq ON liq.sec_code = y.secid AND liq.board = y.board
    LEFT JOIN cf ON cf.secid = y.secid
    LEFT JOIN rating ON rating.isin = y.isin
    CROSS JOIN pts
),
b1 AS (
    SELECT base.*,
           (SELECT as_of FROM as_of) AS as_of,
           if(yield_date IS NULL, NULL, if(yield_date > as_of,
              toInt32(dateDiff('day', as_of, yield_date)), NULL)) AS days_to_yield_date,
           if(maturity_date IS NULL, NULL, if(maturity_date > as_of,
              toInt32(dateDiff('day', as_of, maturity_date)), NULL)) AS days_to_maturity,
           if(yield_date IS NULL, '', yield_date_type) AS duration_basis,
           if(yield_date_type = '', '', yield_date_type) AS duration_basis_txt
    FROM base
),
b2 AS (
    SELECT b1.*,
           if(instrument_class = 'ofz_bond', 'ОФЗ',
              if(rating IS NULL, 'без рейтинга/отозван',
                 if(startsWith(rating, 'AAA') OR startsWith(rating, 'AA'), 'AAA–AA',
                    if(startsWith(rating, 'A') OR startsWith(rating, 'BBB'), 'A–BBB', 'BB и ниже')))) AS credit_bucket,
           multiIf(modified_duration IS NULL OR modified_duration < 0, 'н/д',
                   modified_duration < 1, '<=1 года',
                   modified_duration < 3, '1–3',
                   modified_duration < 5, '3–5', '>5') AS duration_bucket,
           multiIf(days_to_yield_date IS NULL AND days_to_maturity IS NULL, 'н/д',
                   coalesce(days_to_yield_date, days_to_maturity) <= 30, '<=30 дней',
                   coalesce(days_to_yield_date, days_to_maturity) <= 90, '31–90',
                   coalesce(days_to_yield_date, days_to_maturity) <= 365, '91–365', '>365') AS term_bucket,
           multiIf(bond_type = 'Структурная облигация', 'Структурная',
                   bond_type = 'Конвертируемая облигация', 'Конвертируемая',
                   bond_subtype = 'Бессрочные', 'Бессрочная',
                   bond_type = 'Линкер/облигация с индексируемым номиналом', 'Линкер',
                   bond_type IN ('Облигация с фиксированным (известным) купоном',
                                 'Облигация с фиксированным (неизвестным) купоном',
                                 'Облигация с плавающим купоном',
                                 'Амортизируемая облигация',
                                 'Дисконтная облигация',
                                 'Валютная облигация'), 'Классическая',
                   'Не классифицирована') AS bond_category,
           multiIf(coupon_type = 'floating', 'floating',
                   coupon_type = 'indexed', 'indexed',
                   arrayExists(x -> x = 'amortizing', splitByChar(',', risk_flags)), 'amortizing',
                   arrayExists(x -> x = 'offer_price_assumed', splitByChar(',', risk_flags)), 'offer_assumed', 'fixed') AS structure_bucket,
           multiIf(calculation_status != 'ok', concat('not_ok:', calculation_status),
                   liquidity_status NOT IN ('traded', 'quoted', 'daily'), 'illiquid',
                   risk_level = 'high', 'high_flags',
                   risk_level = 'medium', 'medium_flags', 'clean') AS quality_bucket
    FROM b1
),
b3 AS (
    SELECT b2.*,
           credit_bucket AS risk_bucket,
           toUInt8(calculation_status = 'ok'
                   AND (maturity_date IS NULL OR maturity_date > as_of)
                   AND buy_yield_to_put_or_maturity IS NOT NULL
                   AND liquidity_status IN ('traded', 'quoted', 'daily')
                   AND risk_level != 'high'
                   AND NOT arrayExists(x -> x IN ('price_stale', 'yield_outlier', 'no_bid'), splitByChar(',', risk_flags))) AS is_screenable,
           toUInt8(NOT arrayExists(x -> x IN ('floating_coupon_assumed', 'indexed_nominal', 'offer_price_assumed'), splitByChar(',', risk_flags))) AS is_clean_structure
    FROM b2
),
b4 AS (
    SELECT b3.*,
           -- КБД ЦБ — рублёвая кривая ОФЗ: для FX-выпусков бенчмарка и спреда нет.
           if(currency != 'RUB' OR days_to_yield_date IS NULL OR days_to_yield_date <= 0 OR length(curve_pts) = 0, NULL,
              arrayFirstIndex(x -> x.1 >= days_to_yield_date / 365.0, curve_pts)) AS curve_idx,
           if(days_to_yield_date IS NULL OR days_to_yield_date <= 0, NULL,
              days_to_yield_date / 365.0) AS curve_years
    FROM b3
)
SELECT b4.*,
       if(curve_idx IS NULL OR curve_idx = 0 OR curve_years < tupleElement(curve_pts[1], 1), CAST(NULL AS Nullable(Float64)),
          if(tupleElement(curve_pts[curve_idx], 1) = curve_years, tupleElement(curve_pts[curve_idx], 2),
             if(curve_idx = 1, CAST(NULL AS Nullable(Float64)),
                tupleElement(curve_pts[curve_idx - 1], 2)
                + (tupleElement(curve_pts[curve_idx], 2) - tupleElement(curve_pts[curve_idx - 1], 2))
                  * (curve_years - tupleElement(curve_pts[curve_idx - 1], 1))
                  / (tupleElement(curve_pts[curve_idx], 1) - tupleElement(curve_pts[curve_idx - 1], 1))))) AS benchmark_yield,
       if(buy_yield_to_put_or_maturity IS NULL OR curve_idx IS NULL OR curve_idx = 0
          OR curve_years < tupleElement(curve_pts[1], 1), CAST(NULL AS Nullable(Float64)),
          buy_yield_to_put_or_maturity -
          if(tupleElement(curve_pts[curve_idx], 1) = curve_years, tupleElement(curve_pts[curve_idx], 2),
             if(curve_idx = 1, CAST(NULL AS Nullable(Float64)),
                tupleElement(curve_pts[curve_idx - 1], 2)
                + (tupleElement(curve_pts[curve_idx], 2) - tupleElement(curve_pts[curve_idx - 1], 2))
                  * (curve_years - tupleElement(curve_pts[curve_idx - 1], 1))
                  / (tupleElement(curve_pts[curve_idx], 1) - tupleElement(curve_pts[curve_idx - 1], 1))))) AS spread_to_curve_pp
FROM b4`,
	Comment: "Единый экран ОФЗ/корпоративных/ВДО на глобальном as_of: доходности и горизонтные " +
		"факты из SQL-снимка bond_yield_daily, ликвидность из v_bond_liquidity, рейтинг ACRA и " +
		"ВДО-proxy LISTLEVEL=3, КБД ЦБ для spread_to_curve_pp. Кредитный, структурный и " +
		"исполнительный риски разведены по отдельным осям; is_screenable отделяет ok/цену/" +
		"ликвидность от ошибок. Это аналитика, не инвестиционная рекомендация.",
	Columns: map[string]string{
		"as_of":                        "Дата снимка доходности (глобальный max(date) v_bond_yield, Europe/Moscow)",
		"settle_date":                  "Дата расчётов T+1 из снимка",
		"secid":                        "Код выпуска MOEX (SECID)",
		"isin":                         "ISIN выпуска",
		"issuer":                       "Эмитент из ACRA; пусто — рейтинга/эмитента нет",
		"sector":                       "Сектор эмитента из ACRA",
		"board":                        "Режим торгов MOEX: TQCB/TQOB",
		"instrument_class":             "ofz_bond или corporate_bond",
		"currency":                     "Валюта номинала",
		"face_value":                   "Номинал в валюте выпуска",
		"lot_size":                     "Размер лота; NULL — неизвестен",
		"cf_list_level":                "Уровень листинга MOEX из календаря",
		"rating":                       "Действующий рейтинг ACRA; NULL — отсутствует/отозван",
		"rating_agency":                "Агентство рейтинга",
		"rating_date":                  "Дата последнего рейтингового действия",
		"rating_action":                "Текст действия ACRA",
		"rating_status":                "active/withdrawn/missing",
		"rating_reason":                "ok/withdrawn/not_rated_by_acra",
		"vdo_candidate":                "1 — proxy LISTLEVEL=3; не точное определение ВДО",
		"vdo_rule":                     "Правило proxy ВДО",
		"maturity_date":                "Дата погашения; NULL — нет",
		"put_date":                     "Ближайшая будущая put-оферта; NULL — нет",
		"call_date":                    "Ближайшая будущая call-оферта; NULL — нет",
		"yield_date":                   "Дата горизонта выбранной доходности",
		"yield_date_type":              "put или maturity",
		"duration_basis":               "К какому горизонту считается duration",
		"duration_basis_txt":           "Текстовый дубль duration_basis",
		"days_to_yield_date":           "Дней от as_of до yield_date; NULL — дата отсутствует/в прошлом",
		"days_to_maturity":             "Дней от as_of до погашения; NULL — дата отсутствует/в прошлом",
		"coupon_type":                  "fixed/floating/indexed",
		"coupon_rate":                  "Ставка текущего купона, % годовых от номинала",
		"current_yield":                "Текущая купонная доходность, % годовых",
		"accrued_interest":             "НКД в валюте выпуска",
		"dirty_price":                  "Грязная цена в валюте выпуска",
		"clean_price":                  "Чистая цена, % номинала из дневной свечи Transaq (transaq_candles period=5)",
		"bid":                          "Лучший bid из v_bond_liquidity, % номинала; NULL — котировки нет",
		"ask":                          "Лучший ask из v_bond_liquidity, % номинала; NULL — котировки нет",
		"buy_price":                    "Цена для расчёта buy_* (дневная clean_price; ask не используется), % номинала",
		"buy_price_source":             "clean_price:transaq_candle (исторические снимки могли содержать ask)",
		"price_source":                 "transaq_candle (дневная свеча period=5); старые снимки могут содержать transaq_trade/transaq_quote",
		"price_time":                   "Время цены (Europe/Moscow)",
		"spread_bp":                    "Спред ask−bid к середине из v_bond_liquidity, б.п.; NULL — нет двусторонней котировки",
		"trade_count":                  "Число сделок за дату из v_bond_liquidity",
		"last_trade_time":              "NULL при дневных ценах",
		"turnover":                     "Оборот из v_bond_liquidity (в валюте выпуска)",
		"days_since_last_trade":        "Дней с последней сделки",
		"quote_age_sec":                "Возраст последней котировки, сек",
		"liquidity_status":             "daily — дневная свеча; traded/quoted/stale — старые снимки; none — цены нет",
		"ytm":                          "YTM на clean_price, % годовых ACT/365",
		"ytp":                          "YTP на clean_price, % годовых",
		"ytc":                          "YTC на clean_price, % годовых",
		"ytw":                          "min(YTM,YTC), % годовых",
		"yield_to_put_or_maturity":     "YTP, иначе YTM, % годовых",
		"avg_daily_turnover_7d":        "Оценка среднедневного оборота по дневным свечам Transaq за 7 завершённых календарных дней до даты снимка: Σ(close × volume × face_value/100 × lot_size) / 7, в валюте выпуска; volume — лоты, стороны сделки в свечах нет; дни без свечи = 0; NULL — нет свечей, номинала или лота",
		"duration":                     "Дюрация Маколея, лет",
		"modified_duration":            "Модифицированная дюрация, лет",
		"buy_ytm":                      "YTM на buy_price, % годовых",
		"buy_ytp":                      "YTP на buy_price, % годовых",
		"buy_ytc":                      "YTC на buy_price, % годовых",
		"buy_ytw":                      "min(buy_ytm,buy_ytc), % годовых",
		"buy_yield_to_put_or_maturity": "Выбранная доходность на buy_price",
		"buy_duration":                 "Дюрация на buy_price, лет",
		"buy_modified_duration":        "Модифицированная дюрация на buy_price, лет",
		"next_coupon_date":             "Дата ближайшего купона",
		"next_coupon_value":            "Сумма купона на next_coupon_date (первый купон после settle_date) из календаря",
		"days_to_next_coupon":          "Дней до ближайшего купона от settle_date",
		"coupon_due_1d":                "Известные купоны на облигацию в окне 1 день, валюта выпуска",
		"coupon_due_7d":                "Известные купоны на облигацию в окне 7 дней",
		"coupon_due_30d":               "Известные купоны на облигацию в окне 30 дней",
		"principal_due_1d":             "Погашение/амортизация на облигацию в окне 1 день",
		"principal_due_7d":             "Погашение/амортизация на облигацию в окне 7 дней",
		"principal_due_30d":            "Погашение/амортизация на облигацию в окне 30 дней",
		"fits_horizon_1d":              "1 — есть погашение/амортизация/put в окне 1 день",
		"fits_horizon_7d":              "1 — есть погашение/амортизация/put в окне 7 дней",
		"fits_horizon_30d":             "1 — есть погашение/амортизация/put в окне 30 дней",
		"risk_flags":                   "CSV эвристик риска из снимка: floating_coupon_assumed — плоская проекция MOEX, floating_coupon_projected — купон рассчитан по траектории ключевой ставки/прогнозу ЦБ; это не кредитный рейтинг",
		"risk_level":                   "high/medium/low по risk_flags",
		"calculation_status":           "ok/no_price/unknown_coupon/missing_schedule/missing_accrued/no_solution/unsupported_perpetual; unknown_coupon у флоатеров с расчётным купоном заменяется на ok",
		"credit_bucket":                "ОФЗ/AAA–AA/A–BBB/BB и ниже/без рейтинга/отозван",
		"duration_bucket":              "<1 года/1–3/3–5/>5/н/д по modified_duration; смотри duration_basis",
		"term_bucket":                  "Срок до yield_date: <=30 дней/31–90/91–365/>365/н/д",
		"structure_bucket":             "fixed/floating/indexed/amortizing/offer_assumed",
		"bond_type":                    "BONDTYPE снимка доски MOEX (вид облигации); пусто — MOEX не указал",
		"bond_subtype":                 "BONDSUBTYPE снимка доски MOEX: До погашения/До оферты (put)/До оферты (call)/Бессрочные; пусто — MOEX не указал",
		"bond_category":                "Классификация по MOEX BONDTYPE/BONDSUBTYPE: Классическая (возврат номинала по графику), Линкер (индексируемый номинал), Структурная (выплата зависит от базового актива, номинал не гарантирован), Конвертируемая, Бессрочная, Не классифицирована; не оценка кредитного риска и не рекомендация",
		"quality_bucket":               "not_ok:<status>/illiquid/high_flags/medium_flags/clean",
		"risk_bucket":                  "Кредитная ось (credit_bucket); структурный и исполнительный риск — отдельно",
		"is_screenable":                "1 — ok, активный, есть buy_yield, daily (или исторические traded/quoted), без price_stale/yield_outlier/no_bid",
		"is_clean_structure":           "1 — без floating_coupon_assumed/indexed_nominal/offer_price_assumed; floating_coupon_projected (расчётный купон флоатера) считается чистым и проходит экран",
		"benchmark_yield":              "Интерполированная КБД ЦБ на срок days_to_yield_date, %; NULL — нет кривой, срок вне кривой или выпуск не в RUB",
		"spread_to_curve_pp":           "buy_yield_to_put_or_maturity − benchmark_yield, п.п.; только RUB-выпуски",
		"updated_at":                   "Время записи снимка",
	},
}

var bondTopView = util.View{
	Name:   "v_bond_top",
	Tables: []string{bondScreenView.Name},
	Select: `SELECT *,
       row_number() OVER (
           PARTITION BY currency, credit_bucket, duration_bucket
           ORDER BY buy_yield_to_put_or_maturity DESC, turnover DESC, trade_count DESC, secid
       ) AS rank
FROM v_bond_screen
WHERE is_screenable = 1 AND is_clean_structure = 1`,
	Comment: "TOP выпусков внутри среза credit_bucket × duration_bucket по исполнительной доходности " +
		"buy_yield_to_put_or_maturity; только is_screenable и clean structure. Рядом ytw и duration_basis. " +
		"Аналитическая сортировка, не рекомендация.",
	Columns: map[string]string{
		"rank": "Место внутри среза credit_bucket × duration_bucket по убыванию доходности, затем оборота/сделок",
	},
}

var bondCalculatorView = util.View{
	Name:   "v_bond_calculator",
	Tables: []string{bondScreenView.Name},
	Select: `SELECT as_of, settle_date, secid, isin, short_name, issuer, sector, board, instrument_class,
       currency, face_value, lot_size, rating, rating_status, vdo_candidate, credit_bucket, duration_bucket, term_bucket,
       structure_bucket, bond_type, bond_subtype, bond_category, quality_bucket, risk_bucket,
       calculation_status, risk_flags, liquidity_status,
       buy_price, buy_price_source, buy_yield_to_put_or_maturity, buy_ytm, buy_ytp, buy_ytw,
       buy_duration, buy_modified_duration, duration_basis,
       ytm, ytp, ytw, duration, modified_duration, accrued_interest, clean_price, bid, ask, spread_bp,
       current_yield, avg_daily_turnover_7d,
       turnover, trade_count, days_since_last_trade, quote_age_sec,
       next_coupon_date, days_to_next_coupon, next_coupon_value,
       coupon_due_1d, coupon_due_7d, coupon_due_30d, principal_due_1d, principal_due_7d, principal_due_30d,
       fits_horizon_1d, fits_horizon_7d, fits_horizon_30d, benchmark_yield, spread_to_curve_pp,
       is_screenable, is_clean_structure,
       if(lot_size IS NULL OR buy_price IS NULL OR face_value <= 0, CAST(NULL AS Nullable(Float64)),
          buy_price / 100 * face_value * lot_size) AS cost_clean_per_lot,
       if(lot_size IS NULL OR accrued_interest IS NULL, CAST(NULL AS Nullable(Float64)),
          accrued_interest * lot_size) AS nkd_per_lot,
       if(lot_size IS NULL OR buy_price IS NULL OR face_value <= 0 OR accrued_interest IS NULL,
          CAST(NULL AS Nullable(Float64)),
          buy_price / 100 * face_value * lot_size + accrued_interest * lot_size) AS cost_total_per_lot,
       if(lot_size IS NULL OR coupon_due_1d IS NULL, CAST(NULL AS Nullable(Float64)), coupon_due_1d * lot_size) AS coupon_due_1d_per_lot,
       if(lot_size IS NULL OR coupon_due_7d IS NULL, CAST(NULL AS Nullable(Float64)), coupon_due_7d * lot_size) AS coupon_due_7d_per_lot,
       if(lot_size IS NULL OR coupon_due_30d IS NULL, CAST(NULL AS Nullable(Float64)), coupon_due_30d * lot_size) AS coupon_due_30d_per_lot,
       if(lot_size IS NULL OR principal_due_1d IS NULL, CAST(NULL AS Nullable(Float64)), principal_due_1d * lot_size) AS principal_due_1d_per_lot,
       if(lot_size IS NULL OR principal_due_7d IS NULL, CAST(NULL AS Nullable(Float64)), principal_due_7d * lot_size) AS principal_due_7d_per_lot,
       if(lot_size IS NULL OR principal_due_30d IS NULL, CAST(NULL AS Nullable(Float64)), principal_due_30d * lot_size) AS principal_due_30d_per_lot,
       'record_date_not_collected' AS coupon_entitlement_status
FROM v_bond_screen`,
	Comment: "Юнит-экономика всех выпусков на лот и горизонты 1/7/30 дней: стоимость чистки и НКД " +
		"в валюте выпуска, известные купонные/principal события, текущая купонная доходность " +
		"и оценка среднедневного оборота по дневным свечам за 7 дней (avg_daily_turnover_7d). " +
		"Купоны в окне — календарные события, " +
		"не гарантированный доход: дата фиксации не собрана (coupon_entitlement_status). Бюджет " +
		"применяется в запросе панели: для RUB lots = floor(budget / cost_total_per_lot); для FX " +
		"стоимость лота в валюте выпуска, рубли не пересчитываются и курс не прогнозируется.",
	Columns: map[string]string{
		"cost_clean_per_lot":        "Стоимость чистки на лот: buy_price/100 × face_value × lot_size",
		"nkd_per_lot":               "НКД на лот: accrued_interest × lot_size",
		"cost_total_per_lot":        "Полная стоимость лота с НКД; NULL — нет lot_size/цены/НКД",
		"coupon_due_1d_per_lot":     "Известный купон на лот в окне 1 день; NULL — нет события",
		"coupon_due_7d_per_lot":     "Известный купон на лот в окне 7 дней",
		"coupon_due_30d_per_lot":    "Известный купон на лот в окне 30 дней",
		"principal_due_1d_per_lot":  "Погашение/амортизация на лот в окне 1 день",
		"principal_due_7d_per_lot":  "Погашение/амортизация на лот в окне 7 дней",
		"principal_due_30d_per_lot": "Погашение/амортизация на лот в окне 30 дней",
		"coupon_entitlement_status": "record_date_not_collected — дата фиксации купона в источниках отсутствует; купон в окне не гарантирован",
		"current_yield":             "Текущая купонная доходность, % годовых: аннуализированный текущий купон / чистая цена; не учитывает реинвестирование купонов",
		"avg_daily_turnover_7d":     "Оценка среднедневного оборота по дневным свечам Transaq за 7 завершённых календарных дней: Σ(close × volume × face_value/100 × lot_size) / 7, в валюте выпуска; стороны сделки в свечах нет",
		"bond_type":                 "BONDTYPE снимка доски MOEX (вид облигации); пусто — MOEX не указал",
		"bond_subtype":              "BONDSUBTYPE снимка доски MOEX: До погашения/До оферты (put)/До оферты (call)/Бессрочные; пусто — MOEX не указал",
		"bond_category":             "Классификация по MOEX BONDTYPE/BONDSUBTYPE: Классическая/Линкер/Структурная/Конвертируемая/Бессрочная/Не классифицирована; не оценка кредитного риска и не рекомендация",
	},
}

var vdoIssuerView = util.View{
	Name:   "v_vdo_issuer",
	Tables: []string{bondScreenView.Name},
	Select: `SELECT as_of AS as_of, secid, isin, issuer, sector, board, cf_list_level AS list_level,
       rating, rating_agency, rating_date, rating_action, rating_status, rating_reason,
       vdo_candidate, vdo_rule, bond_category, maturity_date, put_date, next_coupon_date, next_coupon_value,
       face_value, currency, turnover, trade_count, days_since_last_trade, quote_age_sec,
       'not_collected' AS financials_status, 'not_collected' AS credit_event_status,
       'moex_bondization+transaq+acra' AS source, updated_at
FROM v_bond_screen
WHERE board = 'TQCB' AND instrument_class = 'corporate_bond'
  AND (maturity_date IS NULL OR maturity_date > as_of)`,
	Comment: "Вселенная корпоративных облигаций TQCB с рейтингом ACRA, LISTLEVEL, ВДО-proxy и " +
		"ликвидностью. Совместимый TQCB-фильтр поверх v_bond_screen; строки с отсутствующим " +
		"рейтингом остаются с rating_status=missing. Не инвестиционная рекомендация.",
	Columns: map[string]string{
		"as_of":                 "Дата снимка доходности",
		"secid":                 "Код выпуска MOEX",
		"isin":                  "ISIN",
		"issuer":                "Эмитент из ACRA; пусто — рейтинга нет",
		"sector":                "Сектор эмитента",
		"board":                 "TQCB",
		"list_level":            "Уровень листинга MOEX",
		"rating":                "Действующий рейтинг ACRA или NULL",
		"rating_agency":         "Агентство",
		"rating_date":           "Дата рейтингового действия",
		"rating_action":         "Действие ACRA",
		"rating_status":         "active/withdrawn/missing",
		"rating_reason":         "ok/withdrawn/not_rated_by_acra",
		"vdo_candidate":         "1 при LISTLEVEL=3 (proxy)",
		"vdo_rule":              "Правило proxy",
		"bond_category":         "Классификация по MOEX BONDTYPE/BONDSUBTYPE: Классическая/Линкер/Структурная/Конвертируемая/Бессрочная/Не классифицирована; proxy LISTLEVEL=3 включает структурные выпуски, поэтому фильтр по категории доступен и здесь",
		"maturity_date":         "Дата погашения",
		"put_date":              "Ближайшая put-оферта",
		"next_coupon_date":      "Ближайший купон",
		"next_coupon_value":     "Сумма ближайшего купона",
		"face_value":            "Номинал",
		"currency":              "Валюта выпуска",
		"turnover":              "Оборот",
		"trade_count":           "Число сделок",
		"days_since_last_trade": "Дней с последней сделки",
		"quote_age_sec":         "Возраст котировки, сек",
		"financials_status":     "not_collected",
		"credit_event_status":   "not_collected",
		"source":                "moex_bondization+transaq+acra",
		"updated_at":            "Время обновления",
	},
}

var bondScreenViewsList = []util.View{bondScreenView, bondTopView, bondCalculatorView, vdoIssuerView}

type bondScreenViews struct{}

func (s *bondScreenViews) Name() string { return "bond_screen_views" }

func (s *bondScreenViews) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	for _, v := range bondScreenViewsList {
		created, createErr := util.CreateView(ctx, conn, v)
		if createErr != nil {
			return count, createErr
		}
		if !created {
			log.Warnf("view %s skipped: source tables missing", v.Name)
			continue
		}
		log.Infof("View %s created: %t", v.Name, created)
	}
	return count, nil
}

func init() {
	chimport.Stats = append(chimport.Stats, &bondScreenViews{})
}
