package main

import (
	"github.com/grafana/grafana-foundation-sdk/go/common"
	"github.com/grafana/grafana-foundation-sdk/go/dashboard"
	"github.com/grafana/grafana-foundation-sdk/go/stat"
	"github.com/grafana/grafana-foundation-sdk/go/timeseries"
	"github.com/grafana/grafana-foundation-sdk/go/units"
)

// OfzMacroRegimeUID — uid дашборда «Макрорежим длинного конца ОФЗ» (пункт ofz-market/1.16).
const OfzMacroRegimeUID = "ofz-macro-regime"

// Id рядов вне диапазона панелей 1..15.
const (
	omrPremiumRowID = 20
	omrCurveRowID   = 21
	omrInflRowID    = 22
	omrRateRowID    = 23
	omrSupplyRowID  = 24
)

const omrHorizonAlias = "Последний год прогноза ЦБ"

// omrLatestSQL — снимок: последнее непустое значение колонки витрины без фильтра диапазона.
func omrLatestSQL(column, alias string) string {
	return `SELECT argMaxIf(` + column + `, date, ` + column + ` IS NOT NULL) AS "` + alias + `"
FROM v_ofz_macro_regime
`
}

// omrSeriesSQL — месячный ряд витрины; columns — пары «колонка AS "подпись"» через запятую.
func omrSeriesSQL(columns string) string {
	return `SELECT date AS time,
       ` + columns + `
FROM v_ofz_macro_regime
WHERE $__timeFilter(date)
ORDER BY date
`
}

// NewOfzMacroRegime собирает дашборд макрорежима: 15 панелей в 5 рядах. Только состояние метрик
// на дату — без порогов-светофоров, вердиктов и составного индекса (roadmap ofz-market).
// Строка витрины — месяц; премия за срок есть с 2024-02, остальные ряды — с 2013-09 по мере данных.
func NewOfzMacroRegime() *dashboard.DashboardBuilder {
	return dashboard.NewDashboardBuilder("Макрорежим длинного конца ОФЗ — премия за срок и подтверждения").
		Uid(OfzMacroRegimeUID).
		Tags([]string{"ofz-market", "cbr", "bonds"}).
		Refresh("1h").
		Time("2013-09-01", "now").
		Timezone(common.TimeZoneBrowser).
		WithRow(dashboard.NewRowBuilder("Премия за срок").Id(omrPremiumRowID)).
		WithPanel(omrStatPanel(1, "Премия 10л, п.п.", "term_premium_10y", units.Short,
			"КБД ЦБ 10 лет минус ожидаемая эффективная доходность ключевой ставки на 10 лет по траектории "+
				"на дату (факт, фьючерсы KEYRATE, прогноз ЦБ key_rate_avg, подогнанный под средние за год; "+
				"после горизонта прогноза — середина последнего года). Последний месяц витрины. "+
				"На 2026-12-17 — 8.26 п.п.")).
		WithPanel(omrStatPanel(2, "Изменение за 3 мес., п.п.", "term_premium_10y_chg_3m", units.Short,
			"Премия 10л сейчас минус три месяца назад. Положительное — доходность длинного конца растёт "+
				"сверх изменения ожидаемой ставки, то есть длинный конец дешевеет относительно ожиданий; "+
				"отрицательное — премия сжимается.")).
		WithPanel(omrStatPanel(3, "Перцентиль на дату, %", "term_premium_10y_pctl", units.Percent,
			"Доля месяцев с 2024-02 по текущий, в которых премия 10л была не выше нынешней. Ряд короткий: "+
				"перцентиль появляется с 12-й точки и описывает только историю модели, не «норму».")).
		WithPanel(omrCurveVsExpectedPanel()).
		WithPanel(omrSeriesPanel(5, "Премия за срок 10л / 5л / 2л, п.п.", units.Short,
			`term_premium_10y AS "10 лет", term_premium_5y AS "5 лет", term_premium_2y AS "2 года"`,
			"Премия по трём срокам. Расширение 10л при стоящей 2л — надбавка за длинный срок "+
				"(инфляционный и бюджетный риск), а не ожидание ставки. NULL — КБД старше 10 дней.")).
		WithPanel(omrSeriesPanel(6, "ОФЗ 10л − ключевая ставка (с 2013), п.п.", units.Short,
			`ofz_10y_minus_key_rate_pp AS "ОФЗ 10л − ключ"`,
			"Грубый заменитель премии за срок до 2024 года, когда прогноза ЦБ ещё нет: даёт длинную "+
				"историю для сравнения уровней.")).
		WithRow(dashboard.NewRowBuilder("Кривая").Id(omrCurveRowID)).
		WithPanel(omrSeriesPanel(7, "Наклон КБД 10л − 1г, п.п.", units.Short,
			`slope_10y_1y_pp AS "Наклон 10л − 1г"`,
			"Рост наклона при стоящей короткой ставке — медвежье «укручение»: растёт именно длинный конец.")).
		WithPanel(omrSeriesPanel(8, "Реальная доходность 10л, п.п.", units.Short,
			`real_yield_10y_pp AS "КБД 10л − ИПЦ г/г"`,
			"КБД 10 лет минус ИПЦ г/г, известный на дату публикации. Историческое сравнение уровня "+
				"реальной доходности; перцентиль — в витрине (real_yield_10y_pp_pctl).")).
		WithRow(dashboard.NewRowBuilder("Инфляция").Id(omrInflRowID)).
		WithPanel(omrSeriesPanel(9, "ИПЦ г/г и ожидания населения, %", units.Percent,
			`inflation_yoy AS "ИПЦ г/г", infl_exp_households AS "Ожидания населения на год"`,
			"Фактическая инфляция на дату публикации и инфляционные ожидания населения (опрос ЦБ, "+
				"последний опрос на дату снимка).")).
		WithPanel(omrForecastPanel(10, "Прогноз ЦБ по инфляции на следующий год и пересмотр за 3 мес., %",
			`cbr_cpi_next_year_mid AS "Прогноз ЦБ, середина"`, `cbr_cpi_revision_3m_pp AS "Пересмотр за 3 мес., п.п."`,
			"Середина диапазона cpi_avg на год year(date)+1 из выпуска, доступного на дату, и его изменение "+
				"за 3 месяца для того же года (правая ось). Смена целевого года в январе — новый ряд.")).
		WithRow(dashboard.NewRowBuilder("Ставка").Id(omrRateRowID)).
		WithPanel(omrForecastPanel(11, "Прогноз ЦБ по ставке на следующий год и пересмотр за 3 мес., %",
			`cbr_key_rate_next_year_mid AS "Прогноз ЦБ, середина"`, `cbr_key_rate_revision_3m_pp AS "Пересмотр за 3 мес., п.п."`,
			"Середина диапазона key_rate_avg на следующий год и пересмотр за 3 месяца (правая ось). "+
				"Повышение прогноза ставки поднимает ожидаемую доходность и снижает премию при той же КБД.")).
		WithPanel(omrSeriesPanel(12, "Фьючерсы − прогноз ЦБ (1 год), п.п.", units.Short,
			`futures_vs_forecast_pp AS "Фьючерсы − прогноз ЦБ"`,
			"Ожидаемая доходность ставки на год с фьючерсами KEYRATE минус та же без фьючерсов. Без "+
				"фьючерсов траектория держит текущую ставку до конца текущего года, а прогноз ЦБ входит со "+
				"следующего: на ближнем горизонте это фьючерсы против удержания ставки. Пусто, пока фьючерсов "+
				"нет (до 2026-09).")).
		WithRow(dashboard.NewRowBuilder("Предложение").Id(omrSupplyRowID)).
		WithPanel(omrSeriesPanel(13, "Размещено ОФЗ за месяц, млрд ₽", units.Short,
			`auction_placed_bn AS "Размещено, млрд ₽"`,
			"Все размещения Минфина за месяц, включая ДРПА. Пропуск — месяц без аукционов.")).
		WithPanel(omrSeriesPanel(14, "Спрос / размещено (основные аукционы)", units.Short,
			`auction_demand_to_placed AS "Спрос / размещено"`,
			"Σ спроса / Σ размещения на основных аукционах месяца (без ДРПА). Меньше — Минфин "+
				"забирает большую часть заявок.")).
		WithPanel(omrSeriesPanel(15, "Отсечка − вторичка, ОФЗ-ПД, п.п.", units.Short,
			`auction_cutoff_minus_secondary_pp AS "Отсечка − вторичка"`,
			"Средневзвешенная по объёму разница доходности отсечения и вторичного рынка на основных "+
				"аукционах ОФЗ-ПД. Положительная — Минфин платит премию к рынку за размещение."))
}

func omrStatPanel(id uint32, title, column, unit, description string) *stat.PanelBuilder {
	return statDefaults(stat.NewPanelBuilder()).
		Id(id).
		Title(title).
		Unit(unit).
		Decimals(2).
		Height(4).
		Span(8).
		ColorMode(common.BigValueColorModeNone).
		Thresholds(dashboard.NewThresholdsConfigBuilder().
			Mode(dashboard.ThresholdsModeAbsolute).
			Steps([]dashboard.Threshold{{Value: nil, Color: "text"}})).
		WithTarget(tableQuery("A", omrLatestSQL(column, title))).
		Description(description)
}

// omrPanelDefaults — месячные ряды: линия с точками (точка — снимок месяца), пропуски — разрывы.
func omrPanelDefaults(builder *timeseries.PanelBuilder) *timeseries.PanelBuilder {
	return timeseriesDefaults(builder, "lastNotNull", "min", "max").
		LineInterpolation(common.LineInterpolationLinear).
		ShowPoints(common.VisibilityModeAlways).
		PointSize(4).
		Height(8).
		Span(spanHalf)
}

func omrSeriesPanel(id uint32, title, unit, columns, description string) *timeseries.PanelBuilder {
	return omrPanelDefaults(timeseries.NewPanelBuilder()).
		Id(id).
		Title(title).
		Unit(unit).
		Decimals(2).
		WithTarget(timeseriesQuery("A", omrSeriesSQL(columns))).
		Description(description)
}

// omrForecastPanel — уровень прогноза на левой оси и его пересмотр (п.п.) на правой.
func omrForecastPanel(id uint32, title, level, revision, description string) *timeseries.PanelBuilder {
	return omrPanelDefaults(timeseries.NewPanelBuilder()).
		Id(id).
		Title(title).
		Unit(units.Percent).
		Decimals(2).
		WithTarget(timeseriesQuery("A", omrSeriesSQL(level))).
		WithTarget(timeseriesQuery("B", omrSeriesSQL(revision))).
		OverrideByQuery("B", []dashboard.DynamicConfigValue{
			axisPlacementRightProp(),
			{Id: "unit", Value: units.Short},
		}).
		Description(description)
}

// omrCurveVsExpectedPanel — панель 4: КБД 10л против ожидаемой 10л; последний год прогноза ЦБ —
// ступенькой на правой оси: его смена сдвигает длинный якорь (методический скачок ~1 п.п.).
func omrCurveVsExpectedPanel() *timeseries.PanelBuilder {
	return omrPanelDefaults(timeseries.NewPanelBuilder()).
		Id(4).
		Title("КБД 10л и ожидаемая доходность ставки на 10 лет, %").
		Unit(units.Percent).
		Decimals(2).
		WithTarget(timeseriesQuery("A", omrSeriesSQL(`ofz_10y AS "КБД 10л", expected_10y AS "Ожидаемая 10л"`))).
		WithTarget(timeseriesQuery("B", omrSeriesSQL(`forecast_horizon_year AS "`+omrHorizonAlias+`"`))).
		OverrideByName(omrHorizonAlias, []dashboard.DynamicConfigValue{
			axisPlacementRightProp(),
			{Id: "unit", Value: units.Short},
			{Id: "decimals", Value: 0},
			{Id: "custom.lineInterpolation", Value: "stepAfter"},
			fixedColorProp("gray"),
		}).
		Description("Разрыв между линиями — премия за срок 10л. Серая ступенька (правая ось) — последний год " +
			"выпуска прогноза ЦБ на дату: в месяц её смены ожидаемая 10л прыгает методически (меняется " +
			"якорь «середина последнего года»), а не рыночно. Второй методический скачок — январь: заседания " +
			"текущего года без фьючерсов траектория держит на текущей ставке, а с января прогноз ЦБ действует " +
			"на весь следующий год (~0.2 п.п. на 10 лет). Доля окна за горизонтом — held_share_10y (~0.7).")
}
