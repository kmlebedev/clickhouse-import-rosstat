package bonds

import "github.com/kmlebedev/clickhouse-import-rosstat/util"

const bondCashflowOrigin = "MOEX ISS /iss/securities/<secid>/bondization.json: coupons, amortizations, offers; " +
	"снимок доски TQCB/TQOB /iss/engines/stock/markets/bonds/boards/<board>/securities.json"

func bondMeta(series, title, unit, description string) util.SeriesMeta {
	return util.SeriesMeta{
		Source:      moexBondCashflowsTable,
		Series:      series,
		Title:       title,
		Unit:        unit,
		Frequency:   "irregular",
		Origin:      bondCashflowOrigin,
		Description: description,
	}
}

func bondSeriesMeta() []util.SeriesMeta {
	return []util.SeriesMeta{
		bondMeta("coupon_amount", "Сумма купона облигации", "валюта выпуска",
			"Сумма купона на одну облигацию в валюте номинала из MOEX bondization. "+
				"Измерения — secid и cashflow_date; NULL — сумма не опубликована."),
		bondMeta("amortization_amount", "Сумма амортизации или погашения облигации", "валюта выпуска",
			"Сумма амортизации/погашения на одну облигацию в валюте номинала. "+
				"kind='maturity' — погашение, kind='amortization' — частичная амортизация. "+
				"Измерения — secid и cashflow_date."),
		bondMeta("offer_price", "Цена оферты облигации", "% номинала",
			"Цена оферты из MOEX bondization, % номинала. NULL — цена не опубликована. "+
				"Измерения — secid и cashflow_date."),
		bondMeta("face_value", "Номинал облигации на дату снимка", "валюта выпуска",
			"Номинал выпуска из снимка доски MOEX; для амортизируемых бумаг это остаток на дату "+
				"снимка, а не первоначальный номинал. Измерение — secid."),
	}
}

const bondYieldOrigin = "bonds/bond_yield: v_bond_cashflow_calendar (MOEX ISS bondization) + " +
	"transaq_securities / transaq_candles (дневная история period=5, close и volume)"

func bondYieldSeriesEntry(series, title, unit, description string) util.SeriesMeta {
	return util.SeriesMeta{
		Source:      bondYieldTable,
		Series:      series,
		Title:       title,
		Unit:        unit,
		Frequency:   "D",
		Origin:      bondYieldOrigin,
		Description: description,
	}
}

func bondYieldSeriesMeta() []util.SeriesMeta {
	return []util.SeriesMeta{
		bondYieldSeriesEntry("ytm", "Доходность облигации к погашению", "% годовых",
			"Эффективная годовая доходность к погашению (ACT/365) по полному графику купонов, "+
				"амортизации и погашения MOEX. Измерения — secid и date; NULL — no_price, "+
				"unknown_coupon, missing_schedule или no_solution."),
		bondYieldSeriesEntry("ytp", "Доходность облигации к put-оферте", "% годовых",
			"Эффективная годовая доходность к ближайшей будущей put-оферте: потоки обрезаются "+
				"датой оферты, добавляется остаток номинала по цене оферты (100, если цена не "+
				"опубликована). NULL — put-оферты нет или нет решения."),
		bondYieldSeriesEntry("ytc", "Доходность облигации к call-оферте", "% годовых",
			"Эффективная годовая доходность к ближайшей будущей call-оферте. NULL — call-оферты "+
				"нет или нет решения."),
		bondYieldSeriesEntry("ytw", "Худшая доходность облигации", "% годовых",
			"Минимум из YTM и YTC: даты, которые выбирает эмитент. Put — опцион держателя и в "+
				"YTW не входит. NULL — ни YTM, ни YTC не посчитаны."),
		bondYieldSeriesEntry("yield_to_put_or_maturity", "Выбранная доходность облигации", "% годовых",
			"Доходность к ближайшей put-оферте, иначе к погашению. Именно этот ряд сортирует "+
				"v_corporate_fx_bond_top; это аналитическая сортировка, не рекомендация."),
		bondYieldSeriesEntry("current_yield", "Текущая доходность облигации", "% годовых",
			"Аннуализированный текущий купон, делённый на чистую цену. Не учитывает "+
				"амортизацию и погашение, поэтому не заменяет YTM."),
		bondYieldSeriesEntry("coupon_rate", "Ставка текущего купона", "% годовых",
			"Сумма текущего купона, аннуализированная по длине купонного периода MOEX, в % от "+
				"номинала. Для флоатеров это ставка текущего периода, а не прогноз."),
		bondYieldSeriesEntry("clean_price", "Чистая цена облигации", "% номинала",
			"Дневная свеча Transaq из transaq_candles (period=5, последний завершённый день, close). "+
				"NULL — no_price; price_source = transaq_candle."),
		bondYieldSeriesEntry("dirty_price", "Грязная цена облигации", "валюта выпуска",
			"clean_price × face_value / 100 + accrued_interest, в валюте выпуска. "+
				"Для FX-бумаг это валютная цена, а не рублёвая."),
		bondYieldSeriesEntry("accrued_interest", "НКД облигации", "валюта выпуска",
			"Накопленный купон на дату расчётов T+1 из текущего периода MOEX: сумма купона × "+
				"прошедшие дни / длина периода. Transaq accruedint в native-пути нулевой и не используется."),
		bondYieldSeriesEntry("duration", "Дюрация Маколея облигации", "лет",
			"Средневзвешенный срок потоков к горизонту yield_to_put_or_maturity (к put-оферте, "+
				"иначе к погашению) по той же ставке. NULL — выбранная доходность не посчитана."),
		bondYieldSeriesEntry("modified_duration", "Модифицированная дюрация облигации", "лет",
			"duration / (1 + yield_to_put_or_maturity/100): чувствительность цены к изменению доходности."),
		bondYieldSeriesEntry("spread_bp", "Спред bid/ask облигации", "б.п.",
			"NULL при дневных ценах: bid/ask в калькуляторе не собираются; "+
				"исторические снимки могли содержать спред из transaq_quotes."),
		bondYieldSeriesEntry("buy_ytm", "Доходность к погашению на цене покупки", "% годовых",
			"YTM на дневной цене clean_price (buy_price; ask не используется); % годовых ACT/365."),
		bondYieldSeriesEntry("buy_ytp", "Доходность к put-оферте на цене покупки", "% годовых",
			"YTP на buy_price: потоки до ближайшей put-оферты."),
		bondYieldSeriesEntry("buy_ytw", "Худшая доходность на цене покупки", "% годовых",
			"min(buy_ytm, buy_ytc) на дневной цене."),
		bondYieldSeriesEntry("buy_yield_to_put_or_maturity", "Выбранная доходность на цене покупки", "% годовых",
			"buy_ytp при наличии put, иначе buy_ytm; именно этот ряд сортирует v_bond_top."),
		bondYieldSeriesEntry("avg_daily_turnover_7d", "Среднедневной оборот облигации по дневным свечам за 7 дней", "валюта выпуска",
			"Оценка оборота по дневным свечам Transaq (period=5): Σ(close × volume × face_value / 100 × lot_size) / 7 "+
				"за 7 завершённых календарных дней до даты расчёта; volume — лоты, стороны сделки в свечах нет. "+
				"Дни без свечи = 0; NULL — нет свечей, номинала или лота. Для FX-бумаг — в валюте выпуска."),
	}
}

const bondLiquidityOrigin = "bonds/bond_liquidity: transaq_securities (вселенная, lotsize, currency) + " +
	"transaq_securities_info (facevalue) + transaq_trades (сделки 90 дней) + " +
	"transaq_orderbook_snapshots (последний снимок L2 за 7 дней; без снимка — transaq_quotes)"

func bondLiquiditySeriesEntry(series, title, unit, description string) util.SeriesMeta {
	return util.SeriesMeta{
		Source:      bondLiquidityTable,
		Series:      series,
		Title:       title,
		Unit:        unit,
		Frequency:   "D",
		Origin:      bondLiquidityOrigin,
		Description: description,
	}
}

func bondLiquiditySeriesMeta() []util.SeriesMeta {
	return []util.SeriesMeta{
		bondLiquiditySeriesEntry("bid", "Лучший bid облигации", "% номинала",
			"Лучший bid из последнего снимка L2-стакана Transaq (transaq_orderbook_snapshots) за 7 дней; "+
				"без снимка — из последнего состояния уровней transaq_quotes. NULL — котировки нет; 0 не подставляется."),
		bondLiquiditySeriesEntry("ask", "Лучший ask облигации", "% номинала",
			"Лучший ask из последнего снимка L2-стакана Transaq (transaq_orderbook_snapshots) за 7 дней; "+
				"без снимка — из последнего состояния уровней transaq_quotes. NULL — котировки нет."),
		bondLiquiditySeriesEntry("mid", "Середина bid/ask облигации", "% номинала",
			"(bid+ask)/2; NULL — нет двусторонней котировки."),
		bondLiquiditySeriesEntry("spread_bp", "Спред bid/ask облигации", "б.п.",
			"(ask−bid)/mid×10000; NULL — нет двусторонней котировки. Широкий спред — "+
				"эвристика исполнения, не торговый сигнал."),
		bondLiquiditySeriesEntry("turnover", "Оборот сделок облигации за день", "валюта выпуска",
			"Σ price×quantity×facevalue/100×lotsize за дату. Для FX-бумаг — в валюте выпуска, "+
				"не в рублях. 0 — сделок не было; NULL — сделки есть, но номинал неизвестен."),
		bondLiquiditySeriesEntry("trade_count", "Число сделок облигации за день", "сделок",
			"Число публичных сделок за дату после дедупликации ключа сделки Transaq."),
		bondLiquiditySeriesEntry("avg_trade_size", "Средний размер сделки облигации", "валюта выпуска",
			"turnover / trade_count; NULL — нет сделок или неизвестен номинал."),
		bondLiquiditySeriesEntry("max_trade_size", "Максимальная сделка облигации", "валюта выпуска",
			"Максимальная сделка дня в валюте выпуска; NULL — нет сделок или неизвестен номинал."),
		bondLiquiditySeriesEntry("last_price", "Последняя цена сделки облигации", "% номинала",
			"Последняя сделка в окне 90 дней; NULL — сделок в окне нет."),
		bondLiquiditySeriesEntry("days_since_last_trade", "Давность последней сделки облигации", "дней",
			"Дней от последней сделки в окне 90 дней до даты расчёта; NULL — сделок в окне нет. "+
				"Для бумаг без сделок это не ноль."),
		bondLiquiditySeriesEntry("quote_age_sec", "Возраст котировки облигации", "секунд",
			"Возраст последней котировки (окно 7 дней) на момент импорта; NULL — котировки нет."),
	}
}

const bondCouponProjectionOrigin = "bonds/bond_coupon_projection: v_bond_cashflow_calendar + bond_index_path " +
	"(v_cbr_macro, keyrate_futures, v_cbr_mt_forecast key_rate_avg, v_events_calendar)"

func bondCouponProjectionSeriesEntry(series, title, unit, description string) util.SeriesMeta {
	return util.SeriesMeta{
		Source:      bondCouponProjectionTable,
		Series:      series,
		Title:       title,
		Unit:        unit,
		Frequency:   "D",
		Origin:      bondCouponProjectionOrigin,
		Description: description,
	}
}

func bondCouponProjectionSeriesMeta() []util.SeriesMeta {
	return []util.SeriesMeta{
		bondCouponProjectionSeriesEntry("projected_amount", "Расчётная сумма купона флоатера", "валюта выпуска",
			"Прогнозная сумма будущего купона на одну облигацию по траектории ключевой ставки/RUONIA "+
				"(фьючерсы MOEX KEYRATE на ближайшие заседания, далее прогноз ЦБ key_rate_avg, подогнанный под "+
				"средние за год) и спреду выпуска, откалиброванному по известным купонам. Только status='ok'; "+
				"это оценка, не гарантия."),
		bondCouponProjectionSeriesEntry("projected_rate_pct", "Расчётная ставка купона флоатера", "% годовых",
			"Средний индекс за окно index_window (период, период со сдвигом на 5/7 рабочих дней или предыдущий "+
				"период; простое или сложное начисление) плюс spread_pp. NULL — купон не спроецирован."),
		bondCouponProjectionSeriesEntry("spread_pp", "Спред флоатера к индексу", "п.п.",
			"Медиана разницы между ставкой известных купонов выпуска и средним индексом выбранного "+
				"периода; для купонов с lag_mode='previous' индекс берётся за предыдущий период. "+
				"Fallback coupon_percent использует ставку снимка доски на дату последнего перечитывания графика (кэш issue_hash до 7 дней)."),
		bondCouponProjectionSeriesEntry("fit_error_pp", "Ошибка калибровки спреда", "п.п.",
			"Медиана абсолютных отклонений спреда от медианы по известным купонам; выше 0.75 п.п. — "+
				"status='high_error', купон не подменяется. NULL — истории недостаточно."),
	}
}
