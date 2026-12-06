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
