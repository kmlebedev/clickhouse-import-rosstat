-- Пользователь MCP-агента и датасорса Grafana: только чтение витрин. readonly = 2 разрешает
-- менять настройки сессии (плагин grafana-clickhouse-datasource 4.14+ выставляет
-- max_execution_time при подключении; при readonly = 1 это падает с READONLY), запись на
-- постоянные таблицы по-прежнему запрещена, гранты выданы только на витрины. ALTER — для уже
-- созданных пользователей: CREATE USER IF NOT EXISTS настройку существующего не меняет.
-- Пароль подставьте вручную (<your-password>) и не коммитьте результат.
-- Запуск: clickhouse-client --multiquery < sql/mcp_kimi_reader.sql

CREATE USER IF NOT EXISTS kimi_reader IDENTIFIED BY '<your-password>' DEFAULT DATABASE default SETTINGS readonly = 2;
ALTER USER kimi_reader SETTINGS readonly = 2;

GRANT SELECT ON default.v_bea_pce TO kimi_reader;
GRANT SELECT ON default.v_series_catalog TO kimi_reader;
GRANT SELECT ON default.v_fred_macro TO kimi_reader;
GRANT SELECT ON default.v_bls_macro TO kimi_reader;
GRANT SELECT ON default.v_cbr_macro TO kimi_reader;
-- Квартальный корпус среднерыночных значений ПСК кредитных организаций (пункт 4.2 №8,
-- issue #119, импортёр cbr_psk): законодательный кап по ч. 11 ст. 6 353-ФЗ, своя семантика и
-- широкая форма, поэтому отдельная витрина, а не v_cbr_macro. Сырая cbr_psk агенту не выдана —
-- только витрина с комментариями таблицы и колонок.
GRANT SELECT ON default.v_cbr_psk TO kimi_reader;
GRANT SELECT ON default.v_rosstat_macro TO kimi_reader;
-- ИЦП: сырые ряды по ВЭД, товарам/ОКПД2, веса и производный SA-слой (T5 #280).
-- Сырые rosstat_ppi_ved/product/weights и ppi_sa агенту не выданы — только витрина.
GRANT SELECT ON default.v_rosstat_ppi TO kimi_reader;
-- Месячная структура расходов и индексы ИПЦ по позициям (P0.4a #569): сырая
-- rosstat_cpi_spr агенту не выдана — только витрина.
GRANT SELECT ON default.v_rosstat_cpi_spr TO kimi_reader;
-- Веса ИПЦ из книг Росстата (P0.4 #479): сырая rosstat_cpi_weights агенту не выдана —
-- только витрина с комментариями таблицы и колонок.
GRANT SELECT ON default.v_rosstat_cpi_weights TO kimi_reader;
-- Недельный SA-агрегат ИПЦ (пункт key-rate/phase-4-weekly-sa-aggregate, #353):
-- производный ряд weekly_cpi_sa; сырая таблица агенту не выдана — только витрина.
GRANT SELECT ON default.v_weekly_cpi_sa TO kimi_reader;
-- Винтажи недельного SA-агрегата (пункт key-rate/phase-4-weekly-cpi-sa-vintages, #630):
-- полная история и срез «как было известно на дату»; сырая weekly_cpi_sa закрыта.
GRANT SELECT ON default.v_weekly_cpi_sa_vintage TO kimi_reader;
GRANT SELECT ON default.v_weekly_cpi_sa_asof TO kimi_reader;
-- Квартальные метрики ЦБ по ИПЦ (пункт key-rate/phase-4-cpi-quarterly-metrics, #542):
-- производные витрины над cbr_dip_bulletin, cbr_indicators_cpd и weekly_cpi_sa — квартальный
-- SAAR ДИП по выпускам, квартальный SAAR базовой инфляции, квартал к дате недельного агрегата и
-- 3-месячный скользящий SAAR. Сырые таблицы агенту не выданы — только витрины с комментариями
-- таблицы и колонок.
GRANT SELECT ON default.v_cbr_dip_quarterly TO kimi_reader;
GRANT SELECT ON default.v_cbr_core_quarterly TO kimi_reader;
GRANT SELECT ON default.v_weekly_cpi_quarterly TO kimi_reader;
GRANT SELECT ON default.v_weekly_cpi_rolling3m TO kimi_reader;
-- ЕМИСС 37426: недельные средние потребительские цены (импортёр fedstat_weekly_prices)
GRANT SELECT ON default.v_fedstat_weekly_prices TO kimi_reader;
-- ЕМИСС макро-блоки: ИПП, розница, сельхоз, инвестиции, ИПЦ 31074 (импортёры fedstat_ipp,
-- fedstat_retail, fedstat_agri, fedstat_investment, fedstat_ipc)
GRANT SELECT ON default.v_fedstat_ipp TO kimi_reader;
GRANT SELECT ON default.v_fedstat_retail TO kimi_reader;
GRANT SELECT ON default.v_fedstat_agri TO kimi_reader;
GRANT SELECT ON default.v_fedstat_investment TO kimi_reader;
GRANT SELECT ON default.v_fedstat_ipc TO kimi_reader;
GRANT SELECT ON default.v_minfin_budget TO kimi_reader;
GRANT SELECT ON default.v_gold_prices TO kimi_reader;
GRANT SELECT ON default.v_stock_prices TO kimi_reader;
GRANT SELECT ON default.v_ofz_curve TO kimi_reader;
GRANT SELECT ON default.v_events_calendar TO kimi_reader;
GRANT SELECT ON default.v_model_inputs TO kimi_reader;
GRANT SELECT ON default.v_gold_dashboard TO kimi_reader;
GRANT SELECT ON default.v_forecast_accuracy TO kimi_reader;
GRANT SELECT ON default.v_company_financials TO kimi_reader;
GRANT SELECT ON default.v_company_metric_sources TO kimi_reader;
GRANT SELECT ON default.v_company_operating TO kimi_reader;
GRANT SELECT ON default.v_dcf_assumptions TO kimi_reader;
GRANT SELECT ON default.v_imf_macro TO kimi_reader;
GRANT SELECT ON default.v_eia_petroleum TO kimi_reader;
GRANT SELECT ON default.v_gold_forecasts TO kimi_reader;
GRANT SELECT ON default.v_gold_etf_flows TO kimi_reader;
GRANT SELECT ON default.v_cb_gold_dynamics TO kimi_reader;
GRANT SELECT ON default.v_gold_etf_flows_daily TO kimi_reader;
GRANT SELECT ON default.v_gold_etf_funds_daily TO kimi_reader;
GRANT SELECT ON default.v_news_events TO kimi_reader;
GRANT SELECT ON default.v_news_flash TO kimi_reader;
GRANT SELECT ON default.v_news_message_versions TO kimi_reader;
GRANT SELECT ON default.v_news_tags TO kimi_reader;
GRANT SELECT ON default.v_gost_vehicle_safety_certificate TO kimi_reader;
GRANT SELECT ON default.v_gost_vehicle_safety_daily TO kimi_reader;
GRANT SELECT ON default.v_keyrate_expectations TO kimi_reader;
-- Сводный дашборд контура ключевой ставки (пункт key-rate/phase-4-dashboard, #128):
-- витрина читает сырой forecast_log как DEFINER, но агенту выдан только этот срез.
GRANT SELECT ON default.v_key_rate_dashboard TO kimi_reader;
GRANT SELECT ON default.v_cbr_survey TO kimi_reader;
GRANT SELECT ON default.v_cbr_mo_br TO kimi_reader;
GRANT SELECT ON default.v_cbr_mp_summary TO kimi_reader;
GRANT SELECT ON default.v_cbr_mp_summary_blocks TO kimi_reader;
GRANT SELECT ON default.v_cbr_mp_summary_channels TO kimi_reader;
-- Контур пресс-релизов по ключевой ставке (пункт key-rate/phase-4-cbr-key-rate-press, #368):
-- три витрины — шапка релиза, абзацы и квартальные блоки; сырые таблицы агенту закрыты.
GRANT SELECT ON default.v_cbr_key_rate_press TO kimi_reader;
GRANT SELECT ON default.v_cbr_key_rate_press_blocks TO kimi_reader;
GRANT SELECT ON default.v_cbr_key_rate_press_quarters TO kimi_reader;
-- Контур стенограмм пресс-конференций по ключевой ставке (пункт
-- key-rate/phase-4-cbr-key-rate-pressconf, #370): три витрины — шапка, реплики с
-- таймкодами и полный текст; сырые таблицы агенту закрыты.
GRANT SELECT ON default.v_cbr_key_rate_pressconf TO kimi_reader;
GRANT SELECT ON default.v_cbr_key_rate_pressconf_cues TO kimi_reader;
GRANT SELECT ON default.v_cbr_key_rate_pressconf_text TO kimi_reader;
GRANT SELECT ON default.v_bank_sber_spending TO kimi_reader;
GRANT SELECT ON default.v_bank_macro TO kimi_reader;
GRANT SELECT ON default.v_cbr_bop TO kimi_reader;
GRANT SELECT ON default.v_cbr_dip_bulletin TO kimi_reader;
GRANT SELECT ON default.v_point_in_time TO kimi_reader;
GRANT SELECT ON default.v_point_in_time_asof TO kimi_reader;
GRANT SELECT ON default.v_point_in_time_version TO kimi_reader;
GRANT SELECT ON default.v_cbr_mt_forecast TO kimi_reader;
-- График публикаций ЦБ и исторические published_at (пункт key-rate/phase-4-cbr-publication-calendar, #299).
GRANT SELECT ON default.v_cbr_publication_calendar TO kimi_reader;
GRANT SELECT ON default.v_series_publication TO kimi_reader;
GRANT SELECT ON default.v_bank_loan_portfolio_forward TO kimi_reader;
GRANT SELECT ON default.v_cbr_form101 TO kimi_reader;
GRANT SELECT ON default.v_cbr_form101_loans TO kimi_reader;
GRANT SELECT ON default.v_ofz_curve_compare TO kimi_reader;
GRANT SELECT ON default.v_ofz_signal TO kimi_reader;
GRANT SELECT ON default.v_ofz_stress TO kimi_reader;
GRANT SELECT ON default.v_ofz_issue_analytics TO kimi_reader;
-- Календарь купонов, амортизации и оферт MOEX (пункт ofz-market/1.4, issue #379):
-- официальный bondization; сырая moex_bond_cashflows агенту не выдана.
GRANT SELECT ON default.v_bond_cashflow_calendar TO kimi_reader;
-- Фактическая доходность облигаций и топ валютных корпоративных бумаг (пункт
-- ofz-market/1.11, issue #635): цена/валюта из Transaq, график из MOEX bondization.
-- Сырые transaq_* и bond_yield_daily агенту не выданы.
GRANT SELECT ON default.v_bond_yield TO kimi_reader;
GRANT SELECT ON default.v_corporate_fx_bond_yield TO kimi_reader;
GRANT SELECT ON default.v_corporate_fx_bond_top TO kimi_reader;
-- Ликвидность и исполнение облигаций (пункт ofz-market/1.3, issue #378):
-- bid/ask/спред из стакана Transaq, оборот и сделки из ленты. Сырая
-- bond_liquidity_daily и transaq_* агенту не выданы.
GRANT SELECT ON default.v_bond_liquidity TO kimi_reader;
-- Экран ОФЗ/корпоративных/ВДО, TOP по срезам и калькулятор (пункт ofz-market/1.12, #642):
-- строятся из снимка доходности, ликвидности, графика и рейтингов; сырые таблицы закрыты.
GRANT SELECT ON default.v_bond_screen TO kimi_reader;
GRANT SELECT ON default.v_bond_top TO kimi_reader;
GRANT SELECT ON default.v_bond_calculator TO kimi_reader;
-- Расчётные купоны флоатеров (пункт ofz-market/1.14, issue #654):
-- прогноз будущих купонов по траектории ключевой ставки и v_cbr_mt_forecast;
-- сырая bond_coupon_projection агенту не выдана.
GRANT SELECT ON default.v_bond_coupon_projection TO kimi_reader;
-- Траектория индексов флоатеров (пункт ofz-market/1.15): фьючерсы KEYRATE → прогноз ЦБ,
-- подогнанный под средние за год; сырая bond_index_path агенту не выдана.
GRANT SELECT ON default.v_bond_index_path TO kimi_reader;
GRANT SELECT ON default.v_ofz_macro_regime TO kimi_reader;
-- Рейтинги ACRA и вселенная ВДО (пункт ofz-market/1.2 phase 1, issue #377):
-- минимальный набор полей с атрибуцией; сырая acra_ratings агенту не выдана.
GRANT SELECT ON default.v_acra_ratings TO kimi_reader;
GRANT SELECT ON default.v_vdo_issuer TO kimi_reader;
-- Макропруденциальные требования (пункт key-rate/phase-2-ccyb, #115): АЦН-индикаторы,
-- матрицы надбавок и МПЛ. Сырые cbr_ccyb_indicators/cbr_risk_weight_addons/cbr_mpl
-- агенту не выданы — только витрины.
GRANT SELECT ON default.v_cbr_ccyb_indicators TO kimi_reader;
GRANT SELECT ON default.v_cbr_risk_weight_addons TO kimi_reader;
GRANT SELECT ON default.v_cbr_mpl TO kimi_reader;
-- ФАО: индекс продовольственных цен (пункт infra/1.6, issue #225).
GRANT SELECT ON default.v_fao_food_price TO kimi_reader;

-- Реестр ML-экспериментов (infra/4.1): агенту выданы только витрины.
-- Сырые ml_runs/ml_predictions закрыты: паспорт прогона и fold-предсказания
-- читаются через v_ml_runs, v_ml_leaderboard и v_ml_error_by_fold.
GRANT SELECT ON default.v_ml_runs TO kimi_reader;
GRANT SELECT ON default.v_ml_leaderboard TO kimi_reader;
GRANT SELECT ON default.v_ml_error_by_fold TO kimi_reader;
-- Live-точность контура ставки (infra/4.3): витрина читает сырой forecast_log
-- как DEFINER, агенту выдан только срез с треком/стадией и error_bp.
GRANT SELECT ON default.v_ml_live_accuracy TO kimi_reader;

-- Task 7 (#248): публичный классификатор ОКВЭД2 и кроссворд 87 BSU-кодов на отраслевые
-- листы mp_survey_data.xlsx. Сырые rosstat_okved2 и cbr_mp_bsu_map закрыты: агенту
-- выданы витрины с названиями и публичная панель.
GRANT SELECT ON default.v_rosstat_okved2 TO kimi_reader;
GRANT SELECT ON default.v_cbr_mp_bsu_map TO kimi_reader;
GRANT SELECT ON default.v_cbr_mp_public_panel TO kimi_reader;
-- Контур ключевой ставки (2026-11-14): ставки денежного рынка по срокам, ликвидность
-- банковского сектора и винтажные прогнозы ЦБ из ОНДКП. Сырые cbr_mirac/cbr_liquidity/
-- cbr_ondkp_forecast агенту не выданы — только витрины с комментариями.
GRANT SELECT ON default.v_cbr_mirac TO kimi_reader;
GRANT SELECT ON default.v_cbr_liquidity TO kimi_reader;
GRANT SELECT ON default.v_cbr_ondkp_forecast TO kimi_reader;

-- Рыночные ряды MOEX (пункт key-rate/phase-2-brent, #113): Brent-фронт-месяц.
-- Сырая moex_market агенту не выдана — только витрина.
GRANT SELECT ON default.v_moex_market TO kimi_reader;

-- e-disclosure (dcf-polyus/phase-3, #182): документы карточек PLZL/SBER/CHMF.
-- Сырая edisclosure_documents агенту не выдана — только витрина с версией и архивом.
GRANT SELECT ON default.v_edisclosure_documents TO kimi_reader;

-- Контур недвижимости (пункт real-estate/1.1): рынок ипотеки ДОМ.РФ и индекс цен первички.
-- Сырые domrf_mortgage_market, domrf_mortgage_weekly и domrf_price_index агенту не выданы —
-- только витрины с комментариями колонок.
GRANT SELECT ON default.v_domrf_mortgage TO kimi_reader;
GRANT SELECT ON default.v_domrf_price_index TO kimi_reader;

-- Нетто-объёмы сделок MOEX (пункт ofz-market/1.5, issue #414): минутные и дневные
-- buy/sell/net из ленты transaq_trades. Сырые transaq_* и transaq_net_flows агенту
-- не выданы — только витрины с комментариями единиц и оговоркой про FORTS.
GRANT SELECT ON default.v_transaq_net_flows TO kimi_reader;
GRANT SELECT ON default.v_transaq_net_flows_daily TO kimi_reader;

-- Средняя за отчётный месяц цена нефти сорта «Юралс» Минэкономразвития
-- (пункт key-rate/phase-2-urals, issue #509): ряд macro_series
-- (source='minec', series='urals_avg_price', 2018-01 … 2026-10, пропуск
-- 2018-06/07 в источнике). Сырая macro_series агенту не выдана — только
-- витрина с комментариями таблицы и колонок.
GRANT SELECT ON default.v_minec_macro TO kimi_reader;

-- Поступления налогов и сборов по форме № 1-НМ (пункт rosstat/1.11, issue #498):
-- вид налога × уровень бюджета × территория (РФ, 8 федеральных округов, 85 субъектов),
-- месячно, тыс. руб. Накопленное с начала года отдаёт v_fns_budget_revenue, помесячное —
-- v_fns_budget_revenue_monthly (разность накопленных; NULL там, где у источника нет
-- предыдущего месяца). Сырая fns_budget_revenue агенту не выдана — только витрины.
GRANT SELECT ON default.v_fns_budget_revenue TO kimi_reader;
GRANT SELECT ON default.v_fns_budget_revenue_monthly TO kimi_reader;

GRANT SELECT ON default.v_fedstat_labour_hours TO kimi_reader;

GRANT SELECT ON default.v_rosstat_census_2020 TO kimi_reader;
