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
	"transaq_securities / transaq_trades / transaq_quotes / transaq_candles"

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
			"Последняя сделка Transaq, иначе mid/bid/ask котировки, иначе минутный close. "+
				"NULL — no_price; price_source различает источник."),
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
			"(ask − bid) / середина × 10000 из transaq_quotes. NULL — нет двусторонней "+
				"котировки; wide_spread в risk_flags ставится при spread > 200 б.п."),
	}
}
