package bonds

import "github.com/kmlebedev/clickhouse-import-rosstat/util"

var vBondCashflowCalendar = util.View{
	Name:   "v_bond_cashflow_calendar",
	Tables: []string{moexBondCashflowsTable},
	Select: `WITH latest AS (
    SELECT secid,
           argMax(issue_hash, updated_at) AS issue_hash,
           max(updated_at) AS latest_updated_at
    FROM moex_bond_cashflows FINAL
    GROUP BY secid
)
SELECT c.secid, c.isin, c.board, c.list_level, c.short_name, c.sec_name, c.instrument_type, c.currency,
       c.coupon_type, c.bond_type, c.bond_subtype, c.coupon_details, c.coupon_percent, c.face_value, c.kind, c.cashflow_date AS date, c.period_start, c.amount, c.amount_rub,
       c.price, c.offer_type, c.issue_hash, c.source, c.updated_at
FROM moex_bond_cashflows AS c FINAL
INNER JOIN latest AS l
    ON c.secid = l.secid
   AND c.issue_hash = l.issue_hash
   AND c.updated_at = l.latest_updated_at`,
	Comment: "Календарь денежных потоков облигаций MOEX: купоны, амортизация, погашение и оферты " +
		"по каждому выпуску TQCB/TQOB. Источник — официальный MOEX ISS bondization; Transaq " +
		"securities_info не содержит полного графика. amount и amount_rub — в валюте выпуска и " +
		"в рублях соответственно; NULL означает отсутствие суммы (например, у оферты), а не ноль. " +
		"period_start заполнен только у купонов и нужен для расчёта НКД в валюте. Это данные, " +
		"а не инвестиционная рекомендация.",
	Columns: map[string]string{
		"secid":           "Код выпуска MOEX (SECID)",
		"isin":            "ISIN выпуска",
		"board":           "Режим торгов MOEX: TQCB (корпоративные) или TQOB (ОФЗ)",
		"list_level":      "Уровень листинга MOEX (LISTLEVEL): 1, 2, 3; пусто — MOEX не указал",
		"short_name":      "Короткое имя выпуска",
		"sec_name":        "Полное наименование выпуска",
		"instrument_type": "ofz_bond — ОФЗ; corporate_bond — TQCB-выпуск (точная классификация MOEX TYPE — в витрине доходности)",
		"currency":        "Валюта номинала: RUB, USD, CNY, EUR, CHF",
		"coupon_type":     "Тип купона по BONDTYPE/COUPON_DETAILS MOEX: fixed — фиксированный; floating — привязан к ставке (ключевая, RUONIA, ИПЦ), будущие суммы — проекция MOEX по текущему значению; indexed — линкер с индексируемым номиналом; пусто — MOEX тип не указал",
		"bond_type":       "BONDTYPE снимка доски MOEX: вид облигации как указал MOEX (например, «Структурная облигация», «Облигация с фиксированным (известным) купоном»); пусто — MOEX не указал",
		"bond_subtype":    "BONDSUBTYPE снимка доски MOEX: «До погашения», «До оферты (put)», «До оферты (call)», «Бессрочные»; пусто — MOEX не указал",
		"coupon_details":  "COUPON_DETAILS снимка доски MOEX: база купона («Ключевая ставка», «Ставка RUONIA», «Срочная ставка RUONIA 3m», «ИПЦ» и т.п.) для флоатеров; пусто — MOEX не указал",
		"coupon_percent":  "COUPONPERCENT снимка доски MOEX: текущая ставка купона, % годовых; NULL — MOEX не указал (например, у части ОФЗ-ПК); это не прогноз будущих купонов; значение на дату последнего перечитывания графика (кэш issue_hash до 7 дней)",
		"face_value":      "Номинал на дату снимка, в валюте выпуска",
		"kind":            "Тип события: coupon — купон; amortization — амортизация; maturity — погашение; put/call/offer — оферта",
		"date":            "Дата денежного потока или оферты",
		"period_start":    "Начало купонного периода для kind='coupon'; NULL для остальных событий",
		"amount":          "Сумма купона/амортизации/погашения в валюте выпуска; NULL — сумма не опубликована",
		"amount_rub":      "Рублёвая оценка MOEX: для прошедших выплат — по курсу на дату платежа, для будущих — по курсу на дату снимка; NULL — нет оценки, не ноль; это не прогноз курса",
		"price":           "Цена оферты в % номинала; NULL — цена не опубликована",
		"offer_type":      "Текст типа оферты MOEX (например, «Оферта», «Оферта (состоялось)»)",
		"issue_hash":      "Отпечаток метаданных выпуска, по которому решается, нужен ли повторный bondization",
		"source":          "Источник: moex_iss_bondization",
		"updated_at":      "Время записи строки (Europe/Moscow)",
	},
}

var vBondYield = util.View{
	Name:   "v_bond_yield",
	Tables: []string{bondYieldTable},
	Select: `SELECT y.date, y.secid, y.isin, y.board, y.short_name, y.instrument_type, y.currency,
       y.coupon_type, y.face_value, y.maturity_date, y.put_date, y.call_date, y.yield_date, y.yield_date_type,
       y.clean_price, y.price_source, y.price_time, y.accrued_interest, y.dirty_price,
       y.coupon_rate, y.current_yield, y.ytm, y.ytp, y.ytc, y.ytw,
       y.yield_to_put_or_maturity, y.duration, y.modified_duration, y.cashflow_count,
       y.bid, y.ask, y.spread_bp, y.trade_count, y.last_trade_time,
       y.liquidity_status, y.risk_flags, y.risk_level, y.calculation_status,
       y.settle_date, y.lot_size, y.buy_price, y.buy_price_source, y.buy_ytm, y.buy_ytp, y.buy_ytc,
       y.buy_ytw, y.buy_yield_to_put_or_maturity, y.buy_duration, y.buy_modified_duration,
       y.next_coupon_date, y.days_to_next_coupon, y.coupon_due_1d, y.coupon_due_7d, y.coupon_due_30d,
       y.principal_due_1d, y.principal_due_7d, y.principal_due_30d,
       y.fits_horizon_1d, y.fits_horizon_7d, y.fits_horizon_30d, y.avg_daily_turnover_7d, y.updated_at
FROM bond_yield_daily AS y FINAL
INNER JOIN (
    SELECT secid, max(date) AS date
    FROM bond_yield_daily FINAL
    GROUP BY secid
) AS l ON y.secid = l.secid AND y.date = l.date
WHERE y.board IN ('TQCB', 'TQOB')`,
	Comment: "Фактическая доходность облигаций MOEX на последнюю дату расчёта по каждому выпуску: " +
		"цена — дневная свеча Transaq (transaq_candles period=5, последний завершённый день), валюта из Transaq, полный график купонов/амортизации/оферт из MOEX bondization. " +
		"YTM/YTP/YTC/YTW — эффективная годовая доходность ACT/365 в % годовых; выбранная " +
		"yield_to_put_or_maturity — к ближайшей будущей put-оферте, иначе к погашению. " +
		"НКД считается из текущего купонного периода MOEX в валюте выпуска, а не из нулевого " +
		"Transaq accruedint. clean_price — % номинала, dirty_price и accrued_interest — валюта " +
		"выпуска. calculation_status отделяет no_price/unknown_coupon/missing_schedule/no_solution от ok; " +
		"risk_flags — эвристики риска, не кредитный рейтинг. Аналитическая сортировка, не " +
		"инвестиционная рекомендация.",
	Columns: bondYieldColumnComments(),
}

var vCorporateFxBondYield = util.View{
	Name:   "v_corporate_fx_bond_yield",
	Tables: []string{vBondYield.Name},
	Select: `SELECT date, secid, isin, board, short_name, instrument_type, currency,
       coupon_type, face_value, maturity_date, put_date, call_date, yield_date, yield_date_type,
       clean_price, price_source, price_time, accrued_interest, dirty_price,
       coupon_rate, current_yield, ytm, ytp, ytc, ytw,
       yield_to_put_or_maturity, duration, modified_duration, cashflow_count,
       bid, ask, spread_bp, trade_count, last_trade_time,
       liquidity_status, risk_flags, risk_level, calculation_status,
       settle_date, lot_size, buy_price, buy_price_source, buy_ytm, buy_ytp, buy_ytc,
       buy_ytw, buy_yield_to_put_or_maturity, buy_duration, buy_modified_duration,
       next_coupon_date, days_to_next_coupon, coupon_due_1d, coupon_due_7d, coupon_due_30d,
       principal_due_1d, principal_due_7d, principal_due_30d,
       fits_horizon_1d, fits_horizon_7d, fits_horizon_30d, avg_daily_turnover_7d, updated_at
FROM v_bond_yield
WHERE board = 'TQCB' AND currency NOT IN ('', 'RUB') AND instrument_type = 'corporate_bond'
  AND (maturity_date IS NULL OR maturity_date > today())`,
	Comment: "Активные валютные корпоративные облигации MOEX (TQCB, валюта номинала задана и не RUB, " +
		"maturity_date > today()) с фактической доходностью на последнюю дату расчёта: купоны и амортизация из MOEX bondization, " +
		"цена/bid-ask/валюта из Transaq. Доходность — в валюте выпуска, без пересчёта в рубли " +
		"и без прогноза курса. Строки с calculation_status != 'ok' сохранены, чтобы видеть " +
		"покрытие и причины (no_price, unknown_coupon); для рейтинга используйте " +
		"v_corporate_fx_bond_top. Аналитическая сортировка, не инвестиционная рекомендация.",
	Columns: bondYieldColumnComments(),
}

var vCorporateFxBondTop = util.View{
	Name:   "v_corporate_fx_bond_top",
	Tables: []string{vCorporateFxBondYield.Name},
	Select: `SELECT * FROM (
    SELECT *,
           row_number() OVER (ORDER BY yield_to_put_or_maturity DESC, trade_count DESC, secid) AS rank
    FROM v_corporate_fx_bond_yield
    WHERE calculation_status = 'ok'
      AND liquidity_status IN ('traded', 'quoted', 'daily')
      AND yield_to_put_or_maturity IS NOT NULL
)
ORDER BY rank`,
	Comment: "Топ валютных корпоративных облигаций MOEX по фактической доходности к ближайшей " +
		"put-оферте или погашению (yield_to_put_or_maturity): только строки с " +
		"calculation_status='ok', ликвидностью traded/quoted/daily и непустой доходностью. " +
		"rank — row_number по убыванию доходности, при равенстве — по числу сделок. " +
		"Это аналитическая сортировка, а не инвестиционная рекомендация: кредитный рейтинг " +
		"здесь не импортируется, risk_flags — эвристики (высокая доходность, отсутствие bid, " +
		"широкий спред, stale-цена), а не оценка кредитного риска.",
	Columns: bondYieldTopColumnComments(),
}

func bondYieldColumnComments() map[string]string {
	return map[string]string{
		"date":                         "Дата расчёта (МСК); доходность и НКД — на дату расчётов T+1 (следующий будний день), как у MOEX",
		"secid":                        "Код выпуска MOEX (SECID)",
		"isin":                         "ISIN выпуска",
		"board":                        "Режим торгов MOEX: TQCB — корпоративные, TQOB — ОФЗ",
		"short_name":                   "Короткое имя выпуска",
		"instrument_type":              "ofz_bond — ОФЗ; corporate_bond — корпоративный выпуск TQCB",
		"currency":                     "Валюта номинала: приоритет у transaq_securities.currency, иначе MOEX FACEUNIT; currencyid — валюта расчётов и не используется",
		"coupon_type":                  "Тип купона по BONDTYPE/COUPON_DETAILS MOEX: fixed — фиксированный; floating — привязан к ставке (ключевая, RUONIA, ИПЦ), будущие суммы — проекция MOEX по текущему значению; indexed — линкер с индексируемым номиналом; пусто — MOEX тип не указал",
		"face_value":                   "Номинал на дату расчёта, в валюте выпуска",
		"maturity_date":                "Дата погашения из графика MOEX; NULL — бессрочный выпуск или нет строки maturity",
		"put_date":                     "Ближайшая будущая put-оферта из графика MOEX; NULL — оферты нет",
		"call_date":                    "Ближайшая будущая call-оферта из графика MOEX; NULL — оферты нет",
		"yield_date":                   "Дата, к которой посчитана выбранная yield_to_put_or_maturity: put или погашение",
		"yield_date_type":              "put — выбрана put-оферта; maturity — погашение",
		"clean_price":                  "Чистая цена, % номинала из дневной свечи Transaq (transaq_candles period=5, последний завершённый день); NULL — no_price",
		"price_source":                 "Источник цены: transaq_candle — дневная свеча Transaq (transaq_candles period=5, последний завершённый день); пусто — no_price",
		"price_time":                   "Время источника цены (Europe/Moscow); NULL — цены нет",
		"accrued_interest":             "НКД в валюте выпуска из текущего купонного периода MOEX; NULL — график не дал периода",
		"dirty_price":                  "Грязная цена в валюте выпуска: clean_price × face_value / 100 + accrued_interest",
		"coupon_rate":                  "Ставка текущего купона, аннуализированная по длине периода, % годовых от номинала",
		"current_yield":                "Текущая доходность: аннуализированный текущий купон / чистая цена, % годовых",
		"ytm":                          "Доходность к погашению, эффективная годовая ACT/365, % годовых; NULL — не посчитана",
		"ytp":                          "Доходность к ближайшей put-оферте, % годовых; NULL — оферты нет или нет решения",
		"ytc":                          "Доходность к ближайшей call-оферте, % годовых; NULL — оферты нет или нет решения",
		"ytw":                          "Худшая из YTM/YTC (даты выбора эмитента; put — опцион держателя и не входит), % годовых; NULL — ни одна не посчитана",
		"yield_to_put_or_maturity":     "Выбранная доходность: YTP при наличии put, иначе YTM, % годовых",
		"duration":                     "Дюрация Маколея к горизонту yield_to_put_or_maturity (к put-оферте, иначе к погашению), лет; NULL — выбранная доходность не посчитана",
		"modified_duration":            "Модифицированная дюрация = duration / (1 + yield_to_put_or_maturity/100), лет",
		"cashflow_count":               "Число будущих денежных потоков (купоны, амортизация, погашение) от даты расчёта",
		"bid":                          "NULL при дневных ценах; исторические снимки могли содержать bid из transaq_quotes",
		"ask":                          "NULL при дневных ценах; исторические снимки могли содержать ask из transaq_quotes",
		"spread_bp":                    "NULL при дневных ценах (bid/ask не собираются в калькуляторе)",
		"trade_count":                  "0 при дневных ценах: transaq_trades в калькуляторе не используется",
		"last_trade_time":              "NULL при дневных ценах",
		"liquidity_status":             "daily — цена из дневной свечи Transaq; none — цены нет (исторические значения traded/quoted/stale сохранены для старых снимков)",
		"risk_flags":                   "CSV эвристик риска: high_yield_gt_40, very_high_yield_gt_80, price_stale (>7 дней от дневной свечи), put_within_90d, amortizing, yield_outlier, offer_price_assumed, floating_coupon_assumed, floating_coupon_projected (купон флоатера — расчёт по траектории ключевой ставки/прогнозу ЦБ), indexed_nominal. Это не кредитный рейтинг",
		"risk_level":                   "high/medium/low по risk_flags; агрегированная эвристика, не оценка кредитоспособности",
		"calculation_status":           "ok — доходность посчитана (включая расчётные купоны флоатеров по траектории ключевой ставки); no_price — нет цены; unknown_coupon — будущий купон без суммы (ИПЦ/без истории/нет прогноза); missing_schedule — нет графика; missing_accrued — нет НКД; no_solution — бисекция не нашла корень; unsupported_perpetual — бессрочный выпуск",
		"settle_date":                  "Дата расчётов T+1 (следующий будний день после date, Europe/Moscow); праздники не моделируются",
		"lot_size":                     "Размер лота из transaq_securities (снимок каталога, без as-of); NULL — неизвестен, подстановка 1 запрещена",
		"buy_price":                    "Цена для расчёта buy_*: дневная clean_price (ask не используется); % номинала",
		"buy_price_source":             "База цены: clean_price:transaq_candle (исторические снимки могли содержать ask)",
		"buy_ytm":                      "Доходность к погашению на buy_price, % годовых; NULL — не посчитана",
		"buy_ytp":                      "Доходность к put-оферте на buy_price, % годовых",
		"buy_ytc":                      "Доходность к call-оферте на buy_price, % годовых",
		"buy_ytw":                      "Худшая из buy_ytm/buy_ytc (без put), % годовых",
		"buy_yield_to_put_or_maturity": "Выбранная доходность на buy_price: buy_ytp при наличии, иначе buy_ytm",
		"buy_duration":                 "Дюрация Маколея на buy_price к выбранному горизонту, лет",
		"buy_modified_duration":        "Модифицированная дюрация на buy_price, лет",
		"next_coupon_date":             "Дата ближайшего будущего купона из графика MOEX; NULL — купона нет",
		"days_to_next_coupon":          "Дней от settle_date до ближайшего купона; NULL — купона нет",
		"coupon_due_1d":                "Сумма известных купонов на одну облигацию в окне (settle_date, settle_date+1 день], валюта выпуска; NULL — событий нет",
		"coupon_due_7d":                "Сумма известных купонов на одну облигацию в окне (settle_date, settle_date+7 дней], валюта выпуска",
		"coupon_due_30d":               "Сумма известных купонов на одну облигацию в окне (settle_date, settle_date+30 дней], валюта выпуска",
		"principal_due_1d":             "Сумма погашения/амортизации на одну облигацию в окне 1 день, валюта выпуска; NULL — событий нет",
		"principal_due_7d":             "Сумма погашения/амортизации на одну облигацию в окне 7 дней, валюта выпуска",
		"principal_due_30d":            "Сумма погашения/амортизации на одну облигацию в окне 30 дней, валюта выпуска",
		"fits_horizon_1d":              "1 — есть погашение/амортизация/put в окне 1 день; не гарантия права на купон",
		"fits_horizon_7d":              "1 — есть погашение/амортизация/put в окне 7 дней",
		"fits_horizon_30d":             "1 — есть погашение/амортизация/put в окне 30 дней",
		"avg_daily_turnover_7d":        "Оценка среднедневного оборота по дневным свечам Transaq за 7 завершённых календарных дней до даты расчёта: Σ(close × volume × face_value/100 × lot_size) / 7, в валюте выпуска; volume — лоты, стороны сделки в свечах нет; дни без свечи = 0; NULL — нет свечей, номинала или лота",
		"updated_at":                   "Время записи строки (Europe/Moscow); версия ReplacingMergeTree",
	}
}

func bondYieldTopColumnComments() map[string]string {
	comments := bondYieldColumnComments()
	comments["rank"] = "Место по убыванию yield_to_put_or_maturity, при равенстве — по trade_count; аналитическая сортировка, не рекомендация"
	return comments
}

var vBondLiquidity = util.View{
	Name:   "v_bond_liquidity",
	Tables: []string{bondLiquidityTable},
	Select: `SELECT l.date, l.sec_code, l.board, l.instrument_type, l.currency,
       l.bid, l.ask, l.mid, l.spread_bp, l.turnover, l.trade_count,
       l.avg_trade_size, l.max_trade_size, l.last_price, l.last_trade_time,
       l.days_since_last_trade, l.quote_time, l.quote_age_sec, l.updated_at
FROM bond_liquidity_daily AS l FINAL
INNER JOIN (
    SELECT sec_code, board, max(date) AS date
    FROM bond_liquidity_daily FINAL
    GROUP BY sec_code, board
) AS latest ON l.sec_code = latest.sec_code AND l.board = latest.board AND l.date = latest.date
WHERE l.board IN ('TQCB', 'TQOB')`,
	Comment: "Дневная ликвидность и исполнение облигаций MOEX: bid/ask и спред из стакана Transaq, " +
		"оборот, число и размер сделок из ленты. Цены — % номинала; turnover/avg_trade_size/" +
		"max_trade_size — в валюте выпуска, для FX-бумаг не в рублях. TQCB — корпоративный " +
		"срез, но не точная вселенная ВДО: рейтинг, эмитент и дефолты появятся в пункте 1.2; " +
		"фильтр по ВДО здесь не выдумывается. Пустая лента/стакан вне сессии даёт trade_count=0 " +
		"и NULL в bid/ask, а не ошибку. Это аналитика исполнения, а не торговый сигнал и не " +
		"инвестиционная рекомендация.",
	Columns: map[string]string{
		"date":                  "Дата расчёта (МСК)",
		"sec_code":              "Код бумаги Transaq (например, SU26238RMFS9 или RU000A10BGH8)",
		"board":                 "Режим торгов MOEX: TQCB — корпоративные, TQOB — ОФЗ",
		"instrument_type":       "ofz_bond — ОФЗ TQOB; corporate_bond — TQCB; это не точная классификация ВДО (нужен пункт 1.2)",
		"currency":              "Валюта номинала из transaq_securities.currency; currencyid — валюта расчётов и не используется; пусто — источник не заполнил",
		"bid":                   "Лучший bid из последнего снимка L2-стакана Transaq за 7 дней (без снимка — из последнего состояния уровней transaq_quotes), % номинала; NULL — котировки нет",
		"ask":                   "Лучший ask из последнего снимка L2-стакана Transaq за 7 дней (без снимка — из последнего состояния уровней transaq_quotes), % номинала; NULL — котировки нет",
		"mid":                   "(bid+ask)/2, % номинала; NULL — нет двусторонней котировки или стакан пересечён (ask < bid)",
		"spread_bp":             "(ask−bid)/mid×10000, б.п.; NULL — нет двусторонней котировки или стакан пересечён (ask < bid)",
		"turnover":              "Σ price×quantity×facevalue/100×lotsize за дату, в валюте выпуска; 0 — сделок не было; NULL — сделки есть, но номинал неизвестен",
		"trade_count":           "Число сделок за дату (после дедупликации ключа сделки Transaq)",
		"avg_trade_size":        "turnover / trade_count, валюта выпуска; NULL — нет сделок или номинала",
		"max_trade_size":        "Максимальная сделка дня в валюте выпуска; NULL — нет сделок или номинала",
		"last_price":            "Последняя сделка в окне 90 дней, % номинала; NULL — сделок в окне нет",
		"last_trade_time":       "Время последней сделки в окне 90 дней (Europe/Moscow); NULL — сделок нет",
		"days_since_last_trade": "Дней от последней сделки в окне 90 дней до даты расчёта; NULL — сделок в окне нет",
		"quote_time":            "Время последней котировки (окно 7 дней, Europe/Moscow); NULL — котировки нет",
		"quote_age_sec":         "Возраст последней котировки на момент импорта, секунд; NULL — котировки нет",
		"updated_at":            "Время записи строки (Europe/Moscow); версия ReplacingMergeTree",
	},
}

var vBondCouponProjection = util.View{
	Name:   "v_bond_coupon_projection",
	Tables: []string{bondCouponProjectionTable},
	Select: `SELECT p.date, p.secid, p.cashflow_date, p.period_start, p.period_end, p.face_value,
       p.base_index, p.lag_mode, p.index_window, p.accrual, p.path_conflict,
       p.spread_pp, p.index_avg_pct, p.projected_rate_pct, p.projected_amount,
       p.history_periods, p.fit_error_pp, p.status, p.method,
       p.forecast_release_date, p.current_key_rate, p.next_meeting_date, p.updated_at
FROM bond_coupon_projection AS p FINAL
INNER JOIN (
    SELECT max(date) AS date FROM bond_coupon_projection FINAL
) AS l ON p.date = l.date`,
	Comment: "Расчётные (прогнозные) будущие купоны флоатеров на дату снимка date. Траектория индексов — " +
		"v_bond_index_path: факт cbr_key_rate/cbr_ruania_ruo до даты расчёта, далее уровни фьючерсов MOEX KEYRATE " +
		"на ближайшие заседания ЦБ и прогноз v_cbr_mt_forecast key_rate_avg (винтаж ≤ date), подогнанный под " +
		"средние за год. Купон считается в SQL одной формулой через накопленный индекс: avg за окно " +
		"(index_window: same_0/same_5/same_7 — период со сдвигом на 0/5/7 рабочих дней, previous — предыдущий " +
		"период; accrual: simple/compound) плюс спред выпуска, откалиброванный по известным купонам. Это оценка, " +
		"а не гарантированный купон и не инвестиционная рекомендация; в расчёт доходности идут только строки " +
		"status='ok'.",
	Columns: map[string]string{
		"date":                  "Дата снимка расчёта (МСК), не дата купона",
		"secid":                 "Код выпуска MOEX (SECID)",
		"cashflow_date":         "Дата будущего купона, для которого построена проекция",
		"period_start":          "Начало купонного периода из графика MOEX; NULL — не указано",
		"period_end":            "Конец купонного периода (равен cashflow_date)",
		"face_value":            "Номинал (остаток после амортизаций) на начало купонного периода, валюта выпуска",
		"base_index":            "База купона: key_rate — ключевая ставка ЦБ; ruonia — RUONIA; пусто — база не определена",
		"lag_mode":              "same — окно в пределах текущего периода (index_window same_0/same_5/same_7); previous — предыдущий период (как у части ОФЗ-ПК)",
		"index_window":          "Окно индекса: same_0 — купонный период; same_5/same_7 — период со сдвигом на 5/7 рабочих дней назад (как у новых ОФЗ-ПК); previous — предыдущий купонный период; пусто — модели нет",
		"accrual":               "Начисление индекса за окно: simple — простая средняя; compound — сложный процент (выпуски на «Индекс RUONIA»); пусто — модели нет",
		"path_conflict":         "1 — окно купона задевает год траектории, где подгонка под прогноз ЦБ отключена (конфликт с фьючерсами или короткий остаток года); 0 — нет",
		"spread_pp":             "Спред купона к индексу, п.п.: медиана по известным купонам выпуска; NULL — не откалиброван",
		"index_avg_pct":         "Средний индекс за выбранное окно периода, % годовых (факт до даты расчёта + траектория после)",
		"projected_rate_pct":    "Расчётная ставка купона: index_avg_pct + spread_pp, % годовых; NULL — проекции нет",
		"projected_amount":      "Расчётная сумма купона на одну облигацию, валюта выпуска: face × rate × дни / 365; NULL — проекции нет",
		"history_periods":       "Число известных прошлых купонов, использованных для калибровки (до 8); 0 — fallback по coupon_percent",
		"fit_error_pp":          "Медиана абсолютных отклонений спреда от медианы, п.п.; выше 0.75 — status='high_error'; NULL — нет оценки",
		"status":                "ok — проекция пригодна для расчёта; unsupported_base — ИПЦ/неподдержанная база; insufficient_history — мало данных; high_error — разброс спреда выше порога или неположительная расчётная ставка/сумма; no_forecast — нет выпуска прогноза ЦБ на дату",
		"method":                "history — калибровка по известным купонам; coupon_percent — fallback по текущей ставке снимка MOEX",
		"forecast_release_date": "Дата выпуска v_cbr_mt_forecast, использованного для траектории (≤ date); NULL — не использовался",
		"current_key_rate":      "Ключевая ставка на дату снимка (последнее фактическое значение cbr_key_rate), % годовых",
		"next_meeting_date":     "Дата следующего заседания ЦБ по ключевой ставке из v_events_calendar; NULL — нет в календаре",
		"updated_at":            "Время записи строки (Europe/Moscow); версия ReplacingMergeTree",
	},
}
