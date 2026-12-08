package acra

import "github.com/kmlebedev/clickhouse-import-rosstat/util"

var vAcraRatings = util.View{
	Name:   "v_acra_ratings",
	Tables: []string{acraTable},
	Select: `SELECT isin, issuer, sector, rating, rating_scale, rating_agency,
       last_rating_date AS rating_date, rating_action, last_is_withdrawn AS is_withdrawn,
       rating_status, rating_reason, press_release_url, updated_at, source
FROM (
    SELECT isin,
           argMax(issuer, rating_date) AS issuer,
           argMax(sector, rating_date) AS sector,
           argMax(rating, rating_date) AS rating,
           argMax(rating_scale, rating_date) AS rating_scale,
           argMax(rating_agency, rating_date) AS rating_agency,
           max(rating_date) AS last_rating_date,
           argMax(action, rating_date) AS rating_action,
           argMax(is_withdrawn, rating_date) AS last_is_withdrawn,
           if(argMax(is_withdrawn, rating_date) = 1, 'withdrawn', 'active') AS rating_status,
           if(argMax(is_withdrawn, rating_date) = 1, 'withdrawn', 'ok') AS rating_reason,
           argMax(press_release_url, rating_date) AS press_release_url,
           max(loaded_at) AS updated_at,
           argMax(source, rating_date) AS source
    FROM acra_ratings FINAL
    WHERE isin != ''
    GROUP BY isin
)`,
	Comment: "Последнее рейтинговое действие ACRA по каждому ISIN: рейтинг, шкала, дата, " +
		"действие и признак отзыва. rating_status=active — рейтинг действует; withdrawn — " +
		"отозван; rating_reason объясняет статус. Это минимальный набор полей с атрибуцией " +
		"acra-ratings.ru, а не полный рейтинговый список и не оценка вероятности дефолта. " +
		"Сырая acra_ratings агенту не выдана.",
	Columns: map[string]string{
		"isin":              "ISIN выпуска по данным ACRA",
		"issuer":            "Эмитент из рейтингового действия ACRA",
		"sector":            "Сектор эмитента по классификации ACRA",
		"rating":            "Рейтинг последнего действия, например BBB(RU)",
		"rating_scale":      "Рейтинговая шкала ACRA (национальная или иная)",
		"rating_agency":     "Агентство: ACRA",
		"rating_date":       "Дата последнего рейтингового действия",
		"rating_action":     "Текст действия: присвоен, подтвержден, отозван и т.п.",
		"is_withdrawn":      "1 — последний рейтинг отозван, 0 — действует",
		"rating_status":     "active — рейтинг действует; withdrawn — отозван",
		"rating_reason":     "ok — действует; withdrawn — отозван",
		"press_release_url": "Ссылка на пресс-релиз ACRA",
		"updated_at":        "Время последней загрузки строки (Europe/Moscow)",
		"source":            "Источник: acra-ratings.ru",
	},
}

var vVDOIssuer = util.View{
	Name: "v_vdo_issuer",
	Tables: []string{
		"v_bond_yield",
		"v_bond_cashflow_calendar",
		"v_bond_liquidity",
		vAcraRatings.Name,
	},
	Select: `WITH cashflows AS (
    SELECT secid,
           any(list_level) AS list_level,
           max(updated_at) AS updated_at,
           if(countIf(kind = 'coupon' AND date > today()) = 0, NULL,
              minIf(date, kind = 'coupon' AND date > today())) AS next_coupon_date,
           if(countIf(kind = 'coupon' AND date > today()) = 0, NULL,
              argMinIf(amount, date, kind = 'coupon' AND date > today())) AS next_coupon_value
    FROM v_bond_cashflow_calendar
    GROUP BY secid
),
liquidity AS (
    SELECT sec_code, board,
           max(updated_at) AS updated_at,
           argMax(turnover, date) AS turnover,
           toNullable(argMax(trade_count, date)) AS trade_count,
           argMax(days_since_last_trade, date) AS days_since_last_trade,
           argMax(quote_age_sec, date) AS quote_age_sec
    FROM v_bond_liquidity
    GROUP BY sec_code, board
)
SELECT y.date AS as_of, y.secid AS secid, y.isin AS isin,
       if(a.isin = '', '', a.issuer) AS issuer,
       if(a.isin = '', '', a.sector) AS sector,
       y.board AS board,
       if(cashflows.secid = '', '', cashflows.list_level) AS list_level,
       if(a.isin = '' OR a.rating_status != 'active', NULL, a.rating) AS rating,
       if(a.isin = '', '', a.rating_agency) AS rating_agency,
       if(a.isin = '', NULL, a.rating_date) AS rating_date,
       if(a.isin = '', '', a.rating_action) AS rating_action,
       if(a.isin = '', 'missing', a.rating_status) AS rating_status,
       if(a.isin = '', 'not_rated_by_acra', a.rating_reason) AS rating_reason,
       if(if(cashflows.secid = '', '', cashflows.list_level) = '3', 1, 0) AS vdo_candidate,
       if(if(cashflows.secid = '', '', cashflows.list_level) = '3', 'list_level_3_proxy', 'not_list_level_3') AS vdo_rule,
       y.maturity_date AS maturity_date, y.put_date AS put_date,
       cashflows.next_coupon_date AS next_coupon_date, cashflows.next_coupon_value AS next_coupon_value,
       y.face_value AS face_value, y.currency AS currency,
       liquidity.turnover AS turnover,
       coalesce(liquidity.trade_count, y.trade_count) AS trade_count,
       liquidity.days_since_last_trade AS days_since_last_trade,
       liquidity.quote_age_sec AS quote_age_sec,
       'not_collected' AS financials_status,
       'not_collected' AS credit_event_status,
       'moex_bondization+transaq+acra' AS source,
       greatest(y.updated_at,
                if(cashflows.secid = '', y.updated_at, cashflows.updated_at),
                if(liquidity.sec_code = '', y.updated_at, liquidity.updated_at),
                if(a.isin = '', y.updated_at, a.updated_at)) AS updated_at
FROM v_bond_yield AS y
LEFT JOIN v_acra_ratings AS a ON a.isin = y.isin
LEFT JOIN cashflows ON cashflows.secid = y.secid
LEFT JOIN liquidity ON liquidity.sec_code = y.secid AND liquidity.board = y.board
WHERE y.board = 'TQCB'
  AND y.instrument_type = 'corporate_bond'
  AND (y.maturity_date IS NULL OR y.maturity_date > today())`,
	Comment: "Вселенная корпоративных облигаций TQCB с рейтингом ACRA, уровнем листинга, " +
		"ближайшим купоном и ликвидностью. vdo_candidate — proxy по list_level=3, а не точное " +
		"определение ВДО: vdo_rule показывает правило; владелец ещё не выбрал LISTLEVEL/рейтинг/" +
		"курируемый список. rating NULL с rating_status/rating_reason — отсутствие или отзыв " +
		"рейтинга, а не модельная оценка. Финансы и кредитные события в phase 1 не собраны " +
		"(financials_status/credit_event_status=not_collected). Это данные для анализа, " +
		"не инвестиционная рекомендация.",
	Columns: map[string]string{
		"as_of":                 "Дата расчёта доходности выпуска (последняя в v_bond_yield)",
		"secid":                 "Код выпуска MOEX (SECID)",
		"isin":                  "ISIN выпуска",
		"issuer":                "Эмитент из ACRA; пусто, если рейтинга нет (не подставляем имя выпуска)",
		"sector":                "Сектор эмитента из ACRA; пусто, если рейтинга нет",
		"board":                 "Режим торгов MOEX: TQCB",
		"list_level":            "Уровень листинга MOEX (LISTLEVEL): 1, 2, 3; пусто — MOEX не указал",
		"rating":                "Рейтинг ACRA, только если rating_status=active; иначе NULL",
		"rating_agency":         "Агентство рейтинга: ACRA или пусто",
		"rating_date":           "Дата последнего рейтингового действия ACRA",
		"rating_action":         "Последнее действие ACRA: присвоен, подтвержден, отозван и т.п.",
		"rating_status":         "active — рейтинг действует; withdrawn — отозван; missing — рейтинга нет",
		"rating_reason":         "ok — действует; withdrawn — отозван; not_rated_by_acra — нет в ACRA",
		"vdo_candidate":         "Proxy ВДО: 1 при list_level=3; не точное определение вселенной",
		"vdo_rule":              "Правило proxy: list_level_3_proxy или not_list_level_3",
		"maturity_date":         "Дата погашения из графика MOEX; NULL — бессрочный выпуск",
		"put_date":              "Ближайшая будущая put-оферта; NULL — оферты нет",
		"next_coupon_date":      "Дата ближайшего будущего купона; NULL — купона нет",
		"next_coupon_value":     "Сумма ближайшего купона в валюте выпуска; NULL — сумма не опубликована",
		"face_value":            "Номинал на дату расчёта в валюте выпуска",
		"currency":              "Валюта номинала: RUB, USD, CNY, EUR, CHF",
		"turnover":              "Оборот за последнюю дату в валюте выпуска; NULL — сделок/номинала нет",
		"trade_count":           "Число сделок за последнюю дату (или из v_bond_yield)",
		"days_since_last_trade": "Дней с последней сделки в окне 90 дней; NULL — сделок нет",
		"quote_age_sec":         "Возраст последней котировки в секундах; NULL — котировки нет",
		"financials_status":     "not_collected — финансы эмитента в phase 1 не собраны",
		"credit_event_status":   "not_collected — кредитные события в phase 1 не собраны",
		"source":                "Источники: MOEX bondization, Transaq, ACRA",
		"updated_at":            "Максимальное время обновления источников строки (Europe/Moscow)",
	},
}
