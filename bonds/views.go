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
SELECT c.secid, c.isin, c.board, c.short_name, c.sec_name, c.instrument_type, c.currency,
       c.face_value, c.kind, c.cashflow_date AS date, c.period_start, c.amount, c.amount_rub,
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
		"short_name":      "Короткое имя выпуска",
		"sec_name":        "Полное наименование выпуска",
		"instrument_type": "ofz_bond — ОФЗ; corporate_bond — TQCB-выпуск (точная классификация MOEX TYPE — в витрине доходности)",
		"currency":        "Валюта номинала: RUB, USD, CNY, EUR, CHF",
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
