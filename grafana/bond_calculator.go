package main

import (
	"strings"

	"github.com/grafana/grafana-foundation-sdk/go/common"
	"github.com/grafana/grafana-foundation-sdk/go/dashboard"
	"github.com/grafana/grafana-foundation-sdk/go/stat"
	"github.com/grafana/grafana-foundation-sdk/go/table"
)

const BondCalculatorUID = "bond-calculator"

const (
	bcHeaderRowID  = 30
	bcMatrixRowID  = 31
	bcHorizonRowID = 32
)

const bcScreenFilters = `AND ('${class}' = 'Все'
        OR ('${class}' = 'ОФЗ' AND instrument_class = 'ofz_bond')
        OR ('${class}' = 'Корпоративные' AND instrument_class = 'corporate_bond')
        OR ('${class}' = 'ВДО-proxy' AND vdo_candidate = 1))
    AND ('${currency}' = 'Все' OR currency = '${currency}')
    AND ('${credit}' = 'Все' OR credit_bucket = '${credit}')
    AND ('${duration}' = 'Все' OR duration_bucket = '${duration}')
    AND ('${structure}' = 'Все' OR structure_bucket = '${structure}')
    AND ('${category}' = 'Все' OR bond_category = '${category}')
    AND ('${quality}' = 'Все' OR quality_bucket = '${quality}'
         OR ('${quality}' = 'not_ok' AND startsWith(quality_bucket, 'not_ok:')))`

// v_bond_calculator несёт те же колонки срезов, что и v_bond_screen.
const bcCalculatorFilters = bcScreenFilters

// bcBudgetLiquidityFilter — для RUB-выпусков: хотя бы один лот помещается в
// свободные средства и среднедневной оборот по дневным свечам Transaq за 7
// завершённых дней не меньше 10% бюджета. FX-выпуски с известной валютой от
// рублёвого бюджета не зависят (как и лоты в бюджет в TOP-N); строки с пустой
// валютой отсекаются.
const bcBudgetLiquidityFilter = `AND ((currency != 'RUB' AND currency != '')
        OR (currency = 'RUB' AND cost_total_per_lot <= toFloat64OrZero('${budget}')
            AND coalesce(avg_daily_turnover_7d, 0) >= toFloat64OrZero('${budget}') * 0.10))`

const bcCoverageSQL = `SELECT
    any(as_of) AS "Дата снимка",
    any(settle_date) AS "Расчёты T+1",
    count() AS "Выпусков",
    countIf(is_screenable = 1) AS "В TOP-срезе",
    round(medianIf(buy_yield_to_put_or_maturity, is_screenable = 1), 2) AS "Медиана, %",
    round(maxIf(buy_yield_to_put_or_maturity, is_screenable = 1), 2) AS "Максимум, %",
    round(countIf(rating IS NOT NULL) * 100.0 / count(), 1) AS "Рейтинг ACRA, %",
    countIf(calculation_status = 'no_price') AS "no_price"
FROM v_bond_screen
WHERE 1 = 1 ` + bcScreenFilters

const bcMatrixSQL = `SELECT
    credit_bucket AS "Кредитный срез",
    duration_bucket AS "Дюрация",
    count() AS "Выпусков",
    countIf(is_screenable = 1) AS "В TOP-срезе",
    round(medianIf(buy_yield_to_put_or_maturity, is_screenable = 1), 2) AS "Медиана доходности, %",
    round(maxIf(buy_yield_to_put_or_maturity, is_screenable = 1), 2) AS "Максимум, %",
    round(maxIf(spread_to_curve_pp, is_screenable = 1), 2) AS "Лучший спред к КБД, п.п."
FROM v_bond_screen
WHERE 1 = 1 ` + bcScreenFilters + `
GROUP BY credit_bucket, duration_bucket
ORDER BY credit_bucket, duration_bucket`

const bcScatterSQL = `SELECT
    buy_duration AS "Дюрация Маколея, лет",
    ${yield_metric} AS "Доходность, %",
    credit_bucket AS "Риск",
    secid AS "Тикер",
    turnover AS "Оборот",
    avg_daily_turnover_7d AS "Среднедневной оборот за 7 дней, валюта выпуска"
FROM v_bond_calculator
WHERE is_screenable = 1 AND is_clean_structure = 1
  AND buy_duration IS NOT NULL AND ${yield_metric} IS NOT NULL
  ` + bcBudgetLiquidityFilter + `
  ` + bcCalculatorFilters

const bcScatterJS = `const s = context.panel.data.series[0];
if (!s) { return {}; }
function column(name) {
  const f = s.fields.find(function (x) { return x.name === name; });
  if (!f) { return null; }
  return f.values && f.values.buffer ? f.values.buffer : f.values;
}
const xs = column('Дюрация Маколея, лет');
const ys = column('Доходность, %');
const risks = column('Риск');
const tickers = column('Тикер');
const turnovers = column('Оборот');
const volumes = column('Среднедневной оборот за 7 дней, валюта выпуска');
if (!xs || !ys || !risks || !tickers) { return {}; }
const groups = {};
for (let i = 0; i < xs.length; i++) {
  if (xs[i] === null || ys[i] === null) { continue; }
  const risk = String(risks[i] || 'н/д');
  if (!groups[risk]) { groups[risk] = []; }
  groups[risk].push([Number(xs[i]), Number(ys[i]), String(tickers[i]), Number(turnovers[i] || 0), Number(volumes ? (volumes[i] || 0) : 0)]);
}
const series = Object.keys(groups).map(function (risk) {
  return { name: risk, type: 'scatter', data: groups[risk], symbolSize: 9 };
});
return {
  tooltip: { formatter: function (p) { const base = p.data[2] + ' · ' + p.data[0].toFixed(2) + ' лет · ' + p.data[1].toFixed(2) + '%'; return p.data[4] ? base + ' · оборот ' + Math.round(p.data[4]).toLocaleString('ru-RU') + ' /день' : base; } },
  legend: { bottom: 0 },
  xAxis: { type: 'value', name: 'Дюрация Маколея, лет' },
  yAxis: { type: 'value', name: 'Доходность, %' },
  series: series
};`

const bcTopSQL = `SELECT
    secid AS "Тикер",
    short_name AS "Выпуск",
    currency AS "Валюта",
    issuer AS "Эмитент",
    rating AS "Рейтинг",
    credit_bucket AS "Кредит",
    duration_bucket AS "Дюрация",
    term_bucket AS "Срок",
    bond_category AS "Категория",
    round(buy_price, 2) AS "Цена, % номинала",
    buy_price_source AS "Источник цены",
    round(cost_total_per_lot, 2) AS "Лот с НКД, валюта выпуска",
    if(currency = 'RUB', toUInt64(floor(toFloat64OrZero('${budget}') / cost_total_per_lot)), CAST(NULL AS Nullable(UInt64))) AS "Лотов в бюджет (RUB)",
    if(currency = 'RUB', round(toFloat64OrZero('${budget}') - floor(toFloat64OrZero('${budget}') / cost_total_per_lot) * cost_total_per_lot, 2), CAST(NULL AS Nullable(Float64))) AS "Остаток бюджета, ₽",
    round(avg_daily_turnover_7d, 2) AS "Среднедневной оборот за 7 дней, валюта выпуска",
    if(currency = 'RUB', round(toFloat64OrZero('${budget}') * 0.10, 2), CAST(NULL AS Nullable(Float64))) AS "Порог 10% бюджета, ₽",
    round(buy_yield_to_put_or_maturity, 2) AS "Доходность к горизонту, %",
    round(buy_ytm, 2) AS "YTM, %",
    round(buy_ytp, 2) AS "YTP, %",
    round(buy_ytw, 2) AS "YTW, %",
    round(current_yield, 2) AS "Текущая купонная доходность, %",
    round(buy_duration, 2) AS "Дюрация, лет",
    multiIf('${horizon}' = '1', coupon_due_1d_per_lot,
            '${horizon}' = '7', coupon_due_7d_per_lot,
            coupon_due_30d_per_lot) AS "Купон в окне на лот",
    coupon_entitlement_status AS "Статус купона",
    liquidity_status AS "Ликвидность",
    round(spread_bp, 1) AS "Спред, б.п.",
    risk_flags AS "Флаги риска",
    calculation_status AS "Статус"
FROM v_bond_calculator
WHERE is_screenable = 1 AND is_clean_structure = 1
  AND buy_price IS NOT NULL AND cost_total_per_lot > 0
  AND ${yield_metric} IS NOT NULL
  ` + bcBudgetLiquidityFilter + `
  ` + bcCalculatorFilters + `
ORDER BY ${yield_metric} DESC NULLS LAST, turnover DESC, trade_count DESC, secid
LIMIT if(toUInt32OrZero('${top_n}') > 0, toUInt32OrZero('${top_n}'), 20)`

const bcHorizonSQL = `SELECT
    secid AS "Тикер",
    short_name AS "Выпуск",
    currency AS "Валюта",
    rating AS "Рейтинг",
    credit_bucket AS "Кредит",
    bond_category AS "Категория",
    round(multiIf('${horizon}' = '1', coupon_due_1d_per_lot,
                  '${horizon}' = '7', coupon_due_7d_per_lot,
                  coupon_due_30d_per_lot), 2) AS "Купон в окне на лот, ₽",
    round(multiIf('${horizon}' = '1', principal_due_1d_per_lot,
                  '${horizon}' = '7', principal_due_7d_per_lot,
                  principal_due_30d_per_lot), 2) AS "Погашение в окне на лот, ₽",
    multiIf('${horizon}' = '1', fits_horizon_1d,
            '${horizon}' = '7', fits_horizon_7d,
            fits_horizon_30d) AS "Возврат в окне",
    round(buy_yield_to_put_or_maturity, 2) AS "Доходность, %",
    coupon_entitlement_status AS "Право на купон",
    next_coupon_date AS "Ближайший купон",
    liquidity_status AS "Ликвидность"
FROM v_bond_calculator
WHERE is_screenable = 1
  AND (coupon_due_1d_per_lot IS NOT NULL OR coupon_due_7d_per_lot IS NOT NULL OR coupon_due_30d_per_lot IS NOT NULL
       OR fits_horizon_1d = 1 OR fits_horizon_7d = 1 OR fits_horizon_30d = 1)
  ` + bcCalculatorFilters + `
ORDER BY buy_yield_to_put_or_maturity DESC, secid
LIMIT 30`

const bcDataQualitySQL = `SELECT
    calculation_status AS "Статус расчёта",
    liquidity_status AS "Ликвидность",
    rating_status AS "Рейтинг",
    count() AS "Выпусков",
    countIf(is_screenable = 1) AS "В TOP-срезе"
FROM v_bond_screen
WHERE 1 = 1 ` + bcScreenFilters + `
GROUP BY calculation_status, liquidity_status, rating_status
ORDER BY count() DESC`

const bcContextSQL = `SELECT
    round((SELECT argMax(value, date) FROM v_cbr_macro WHERE series = 'cbr_key_rate'), 2) AS "Ключевая ставка, %",
    round((SELECT argMax(ofz_1y, date) FROM v_ofz_signal), 2) AS "ОФЗ 1г, %",
    round((SELECT argMax(ofz_10y, date) FROM v_ofz_signal), 2) AS "ОФЗ 10л, %",
    round((SELECT argMax(value, date) FROM v_cbr_macro WHERE series = 'от 181 дня до 1 года'), 2) AS "Вклад 1г, %"
FROM v_cbr_macro
WHERE series = 'cbr_key_rate'
ORDER BY date DESC
LIMIT 1`

func bcCustomVariable(name, label, values, def, description string) *dashboard.CustomVariableBuilder {
	opts := strings.Split(values, ",")
	options := make([]dashboard.VariableOption, 0, len(opts))
	for _, opt := range opts {
		options = append(options, dashboard.VariableOption{
			Text:     dashboard.StringOrArrayOfString{String: ptr(opt)},
			Value:    dashboard.StringOrArrayOfString{String: ptr(opt)},
			Selected: ptr(opt == def),
		})
	}
	return dashboard.NewCustomVariableBuilder(name).
		Label(label).
		Description(description).
		Values(dashboard.StringOrMap{String: ptr(values)}).
		Current(dashboard.VariableOption{
			Text:     dashboard.StringOrArrayOfString{String: ptr(def)},
			Value:    dashboard.StringOrArrayOfString{String: ptr(def)},
			Selected: ptr(true),
		}).
		Options(options)
}

type bcLabeledOption struct {
	label string
	value string
}

// bcLabeledVariable — custom-переменная с разными label и SQL-значением:
// в запрос подставляется value (имя колонки), пользователь видит label.
// Произвольный ввод отключён: value — только из фиксированного списка.
func bcLabeledVariable(name, label, defValue, description string, pairs []bcLabeledOption) *dashboard.CustomVariableBuilder {
	values := make([]string, 0, len(pairs))
	options := make([]dashboard.VariableOption, 0, len(pairs))
	var current dashboard.VariableOption
	for _, pair := range pairs {
		values = append(values, pair.label+" : "+pair.value)
		option := dashboard.VariableOption{
			Text:     dashboard.StringOrArrayOfString{String: ptr(pair.label)},
			Value:    dashboard.StringOrArrayOfString{String: ptr(pair.value)},
			Selected: ptr(pair.value == defValue),
		}
		options = append(options, option)
		if pair.value == defValue {
			current = option
		}
	}
	return dashboard.NewCustomVariableBuilder(name).
		Label(label).
		Description(description).
		Values(dashboard.StringOrMap{String: ptr(strings.Join(values, ", "))}).
		Current(current).
		Options(options).
		AllowCustomValue(false)
}

func bcTableDefaults(builder *table.PanelBuilder) *table.PanelBuilder {
	return builder.Datasource(datasourceRef())
}

func bcStatPanel(id uint32, title, description, sql string) *stat.PanelBuilder {
	return stat.NewPanelBuilder().
		Id(id).
		Title(title).
		Description(description).
		Datasource(datasourceRef()).
		Span(spanFull).
		Height(6).
		ReduceOptions(common.NewReduceDataOptionsBuilder().Calcs([]string{"lastNotNull"}).Values(false)).
		TextMode(common.BigValueTextModeAuto).
		WithTarget(tableQuery("A", sql))
}

func NewBondCalculator() *dashboard.DashboardBuilder {
	builder := dashboard.NewDashboardBuilder("Калькулятор доходности облигаций — ОФЗ, корпоративные, ВДО").
		Uid(BondCalculatorUID).
		Tags([]string{"ofz-market", "bonds", "calculator"}).
		Refresh("30m").
		Time("now-30d", "now").
		Timezone(common.TimeZoneBrowser).
		WithVariable(dashboard.NewTextBoxVariableBuilder("budget").
			Label("Свободные средства, ₽").
			Description("Бюджет для расчёта числа лотов и порога ликвидности 10% (RUB); комиссии и налоги не учитываются").
			DefaultValue(dashboard.StringOrMap{String: ptr("100000")})).
		WithVariable(dashboard.NewTextBoxVariableBuilder("top_n").
			Label("Сколько бумаг в TOP-N").
			Description("Число строк панели TOP-N; 0 или пусто — 20").
			DefaultValue(dashboard.StringOrMap{String: ptr("20")})).
		WithVariable(bcLabeledVariable("yield_metric", "Сортировка по доходности",
			"buy_yield_to_put_or_maturity",
			"Метрика доходности для сортировки TOP-N и оси Y графика: к горизонту (put/погашение), YTM (эффективная, с реинвестированием купонов), YTP, YTW или текущая купонная доходность (без реинвестирования)",
			[]bcLabeledOption{
				{"К горизонту (put/погашение)", "buy_yield_to_put_or_maturity"},
				{"YTM к погашению (с реинвестированием купонов)", "buy_ytm"},
				{"YTP к put-оферте", "buy_ytp"},
				{"YTW (min YTM/YTC)", "buy_ytw"},
				{"Текущая купонная доходность", "current_yield"},
			})).
		WithVariable(bcCustomVariable("horizon", "Горизонт, дней", "1,7,30", "30", "Окно календарных событий: 1=день, 7=неделя, 30=месяц; доходность продажи до погашения не гарантируется")).
		WithVariable(bcCustomVariable("class", "Класс", "Все,ОФЗ,Корпоративные,ВДО-proxy", "Все", "ОФЗ, корпоративные TQCB или proxy ВДО по LISTLEVEL=3")).
		WithVariable(bcCustomVariable("currency", "Валюта", "RUB,USD,CNY,EUR,CHF,Все", "RUB", "Валюта выпуска; FX-выпуски показываются в TOP и горизонтах в валюте выпуска, лоты от рублёвого бюджета считаются только для RUB")).
		WithVariable(bcCustomVariable("credit", "Кредитный срез", "Все,ОФЗ,AAA–AA,A–BBB,BB и ниже,без рейтинга/отозван", "Все", "Кредитный рейтинг ACRA; отсутствие рейтинга не равно высокому риску")).
		WithVariable(bcCustomVariable("duration", "Дюрация", "Все,<=1 года,1–3,3–5,>5,н/д", "Все", "Модифицированная дюрация к выбранному горизонту; смотри duration_basis")).
		WithVariable(bcCustomVariable("structure", "Структура", "Все,fixed,floating,indexed,amortizing,offer_assumed", "Все", "Тип купона и структурные оговорки")).
		WithVariable(bcCustomVariable("category", "Категория выпуска", "Все,Классическая,Линкер,Структурная,Конвертируемая,Бессрочная,Не классифицирована", "Классическая", "Категория по MOEX BONDTYPE/BONDSUBTYPE: классическая — возврат номинала по графику; структурная — выплата зависит от базового актива, номинал не гарантирован; линкер — индексируемый номинал; конвертируемая и бессрочная — без гарантированного возврата номинала в срок; не классифицирована — MOEX тип не указал. По умолчанию показаны только классические выпуски.")).
		WithVariable(bcCustomVariable("quality", "Качество/исполнение", "Все,clean,medium_flags,high_flags,illiquid,not_ok", "Все", "Расчёт, ликвидность и эвристики risk_flags")).
		WithRow(dashboard.NewRowBuilder("Сценарий и покрытие").Id(bcHeaderRowID)).
		WithPanel(bcStatPanel(1, "Сценарий: покрытие данных и ориентиры",
			"Снимок v_bond_screen на глобальном as_of: число выпусков, доля доступных для TOP, медиана и максимум доходности по дневной цене Transaq (transaq_candles period=5, последний завершённый день), покрытие рейтингами ACRA. "+
				"Пустой TOP при отсутствии Transaq-цен — ожидаемое no_price; смотри панель качества данных. Это аналитика до налогов и комиссий, не инвестиционная рекомендация.",
			bcCoverageSQL)).
		WithPanel(bcStatPanel(2, "Альтернативы: ставка, ОФЗ, вклад",
			"Контекст ставок из v_cbr_macro и v_ofz_signal: ключевая ставка, ОФЗ 1г/10л, вклад 181д–1г. Не сигнал покупать/продавать.",
			bcContextSQL)).
		WithRow(dashboard.NewRowBuilder("Риск × дюрация").Id(bcMatrixRowID)).
		WithPanel(bcTableDefaults(table.NewPanelBuilder()).
			Id(3).
			Title("Матрица риск × дюрация").
			Description("Срезы credit_bucket × duration_bucket: число выпусков, доступные для TOP, медиана и максимум доходности, лучший спред к КБД ЦБ. " +
				"Кредитный, структурный и исполнительный риски разведены; фильтры сверху сужают срез. " +
				"Фильтр бюджета и ликвидности действует на панели TOP-N и «Доходность vs дюрация»; матрица считает весь screenable-срез. Аналитика, не рекомендация.").
			Span(spanHalf).
			Height(10).
			WithTarget(tableQuery("A", bcMatrixSQL))).
		WithPanel(echartsPanel(4, "Доходность vs дюрация",
			"Точечный график: x — дюрация Маколея (buy_duration) на дневной цене Transaq, y — выбранная переменной «Сортировка по доходности» метрика, цвет — кредитный срез. "+
				"Только is_screenable и чистая структура; для RUB применён фильтр бюджета: хотя бы один лот помещается в $budget и среднедневной оборот по дневным свечам Transaq за 7 завершённых дней не меньше 10% $budget "+
				"(общий объём, стороны сделки в свечах нет; volume — лоты, дни без свечи = 0; для FX — в валюте выпуска). У флоатеров будущие купоны — расчёт по траектории ключевой ставки и прогнозу ЦБ (флаг floating_coupon_projected); не рекомендация.",
			bcScatterJS,
			tableQuery("A", bcScatterSQL)).
			Span(spanHalf).
			Height(10)).
		WithRow(dashboard.NewRowBuilder("Кандидаты под фильтр и горизонт").Id(bcHorizonRowID)).
		WithPanel(bcTableDefaults(table.NewPanelBuilder()).
			Id(5).
			Title("TOP-N среза: бюджет и ликвидность").
			Description("TOP-N по выбранной переменной метрике доходности внутри выбранных фильтров и категории выпуска. Для RUB оставлены выпуски, где хотя бы один лот помещается в $budget и среднедневной оборот по дневным свечам Transaq за 7 завершённых дней не меньше 10% $budget " +
				"(общий объём, стороны сделки в свечах нет; volume — лоты, дни без свечи = 0; для FX — в валюте выпуска). Лоты и остаток считаются от $budget; купон в окне — календарное событие, " +
				"право на купон зависит от не собранной в данных даты фиксации. У флоатеров будущие купоны — расчёт по траектории ключевой ставки и прогнозу ЦБ (floating_coupon_projected). Доходность и бюджет — до налогов и комиссий; это не рекомендация.").
			Span(spanFull).
			Height(12).
			WithTarget(tableQuery("A", bcTopSQL))).
		WithPanel(bcTableDefaults(table.NewPanelBuilder()).
			Id(6).
			Title("Деньги на 1 / 7 / 30 дней").
			Description("Выпуски с купонными или principal-событиями в выбранном окне. Купоны — не гарантированный доход без даты фиксации; " +
				"досрочный выход до погашения/оферты зависит от рыночной цены и не прогнозируется.").
			Span(spanHalf).
			Height(10).
			WithTarget(tableQuery("A", bcHorizonSQL))).
		WithPanel(bcTableDefaults(table.NewPanelBuilder()).
			Id(7).
			Title("Покрытие и качество данных").
			Description("Почему выпуск не попал в TOP в выбранных фильтрах, включая категорию выпуска: статус расчёта, ликвидность, статус рейтинга. no_price/unknown_coupon не подменяются нулём; у флоатеров с расчётным купоном unknown_coupon заменяется на ok с флагом floating_coupon_projected. " +
				"Панель показывает покрытие до фильтра бюджета и 10%-порога ликвидности.").
			Span(spanHalf).
			Height(10).
			WithTarget(tableQuery("A", bcDataQualitySQL)))
	return builder
}
