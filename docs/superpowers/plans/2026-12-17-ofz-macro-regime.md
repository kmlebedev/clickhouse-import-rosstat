# Макрорежим длинного конца ОФЗ: план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** месячный ряд премии за срок КБД (траектория ставки модели 1.15 на данных «на дату»), витрина `v_ofz_macro_regime` с подтверждающими метриками и дашборд `ofz-macro-regime`.

**Architecture:** Go-импортёр `ofz_term_premium` (пакет `bonds`) на каждый месяц с 2024-02 строит две траектории `buildIndexPath` (с фьючерсами и без), считает ожидаемую эффективную доходность по тенорам и премию к КБД, пишет батчем в `ofz_term_premium` (ключ — месяц). SQL-витрина собирает месячную сетку с 2013-09, подтягивает кривую, инфляцию, прогноз ЦБ и аукционы, считает изменение за 3 месяца и перцентиль на дату. Дашборд собирается кодом в `grafana/`.

**Tech Stack:** Go, clickhouse-go/v2, ClickHouse SQL, Grafana Foundation SDK (cog), dagu.

**Spec:** `docs/superpowers/specs/2026-12-17-ofz-macro-regime-design.md` (читать вместе с планом; модель траектории — спека 1.15 `docs/superpowers/specs/2026-12-17-bond-index-path-sql-projection-design.md`).

**Рабочая копия:** `.worktrees/ofz-market-1.16`, ветка `feat/ofz-market-1.16` от `main`.

## Global Constraints

- Никаких данных из будущего: входы траектории строго `≤ calc` (факт `date ≤ calc`, прогноз ЦБ `release_date ≤ calc`, фьючерсы — последний торговый день `≤ calc`); перцентили — только по точкам `≤ date`; ИПЦ — на дату публикации.
- Модель ожиданий одна: траектория строится `buildIndexPath` без изменений (правила 1.15, включая «после горизонта — середина последнего года»).
- Снимки: последний будний день каждого месяца `≤ сегодня (МСК)` с 2024-02 плюс текущая дата; ключ строки — `month = toStartOfMonth(date)`.
- Теноры: 1, 2, 5, 7, 10 лет.
- `expected_T = (exp((cum_log_key(e) − cum_log_key(s)) · 365 / D) − 1) · 100`, `s = calc + 1 день`, `e = s + T лет`, `D = e − s`; `term_premium_T = zcyc_T − expected_T`.
- Свежесть: значение КБД старше 10 дней до даты снимка → NULL (и в таблице, и во всех колонках кривой витрины).
- Пересмотры прогноза ЦБ — за 3 месяца по одному целевому году `year(date) + 1`.
- Аукционы: `auction_placed_bn` — все размещения (включая ДРПА), млн руб. / 1000; `auction_demand_to_placed` = Σ`demand` / Σ`placed` только `format = 'Аукцион'`; `auction_cutoff_minus_secondary_pp` — средневзвешенная по `placed` только `format = 'Аукцион' AND paper_type = 'ОФЗ-ПД'`.
- Никаких вердиктов, светофоров «покупать», составного индекса; дашборд — только `v_*`, `$__timeFilter`, без заливки пропусков нулями.
- Комментарии таблиц и всех колонок, гранты только на витрины, коммиты и PR без строк `Co-Authored-By` и упоминаний Claude/AI.

## Review Focus

1. **Месяц, в котором КБД не обновлялась (сбой импорта, конец месяца на праздниках)** — премия и колонки кривой этого месяца NULL, а не значение многодневной давности. Тесты: Task 2 (`TestTermPremiumRowsStaleZcycIsNull`), Task 3 (живая проверка свежести).
2. **Снимок раньше первого выпуска прогноза ЦБ или без него** — снимка нет (а не траектория-удержание), импорт не падает. Тест: Task 1 (`TestTermPremiumSnapshotsSkipWithoutForecast`).
3. **Конец месяца на выходном и текущий незакрытый месяц** — снимок на пятницу, текущий месяц — на сегодня, повторный прогон заменяет строку месяца, а не добавляет. Тесты: Task 1 (`TestTermPremiumSnapshotDates`), Task 2 (DDL `ORDER BY (month, tenor)`), Task 5 (живой повтор).
4. **Перцентиль на коротком ряду и при совпадающих значениях** — NULL, пока у метрики меньше 12 месячных точек; равные значения входят в «≤». Тест: Task 3 (`TestMacroRegimeViewContract` + живая проверка первых строк).
5. **Две выпуска прогноза ЦБ на одно заседание** — пересмотр за 3 месяца не мигает нулём через месяц. Тест: Task 3 (живая проверка: пересмотры 2026-10 и 2026-11 одного знака).

---

## Файлы

| Файл | Ответственность |
|---|---|
| `bonds/index_path_import.go` (modify) | `readIndexPathInputs` — входы траектории на дату; `buildIndexPathFromDB` через него |
| `bonds/term_premium.go` (new) | даты снимков, ожидаемая доходность, доля удержания, строки премии |
| `bonds/term_premium_test.go` (new) | юнит-тесты расчёта |
| `bonds/term_premium_import.go` (new) | DDL, чтение КБД, импортёр, публикация витрины и каталога |
| `bonds/term_premium_import_test.go` (new) | DDL, запросы, каталог |
| `bonds/macro_regime_view.go` (new) | SQL витрины `v_ofz_macro_regime` и комментарии колонок |
| `bonds/macro_regime_view_test.go` (new) | контракт SQL + живая проверка инвариантов |
| `bonds/importers.go`, `dagu/bonds.yaml` (modify) | регистрация и шаг DAG |
| `grafana/ofz_macro_regime.go`, `grafana/ofz_macro_regime_test.go` (new), `grafana/main.go`, `Makefile` (modify), `dashboard/ofz-macro-regime.json` (generated) | дашборд |
| `sql/mcp_kimi_reader.sql`, `scripts/mcp_check.py`, `ARCHITECTURE.md`, `docs/IMPORTERS.md`, `README.md`, `docs/GRAFANA.md`, `docs/ROADMAP_OFZ_MARKET.md`, `docs/ROADMAP_INDEX.md` (modify) | грант, проверки, документация |

---

### Task 1: Расчёт премии за срок (Go, без базы)

**Files:**
- Modify: `bonds/index_path_import.go`
- Create: `bonds/term_premium.go`, `bonds/term_premium_test.go`

**Interfaces:**
- Consumes: 1.15 — `buildIndexPath(indexPathInput) (*indexPath, error)`, `indexPathInput`, `keyRateForecast`, `forecastHorizon(*keyRateForecast) (int, float64, bool)`, `(*indexPath).dayIndex/day/windowConflict`, `indexPathSummary(*indexPath) (int, []int)`, `selectLatestKeyRateForecast`.
- Produces:
  - `readIndexPathInputs(ctx context.Context, conn driver.Conn, calc time.Time) (indexPathInput, error)` — всё, кроме `End`; `buildIndexPathFromDB` = он + `readIndexPathEnd`, поведение не меняется.
  - `termPremiumTenors = []int{1, 2, 5, 7, 10}`, `termPremiumStart = 2024-02-01`, `termPremiumMaxZcycAgeDays = 10`.
  - `termPremiumSnapshotDates(from, today time.Time) []time.Time` — последний будний день каждого месяца `[from, today)` и `today` (если будний; иначе предыдущий будний).
  - `(p *indexPath) expectedEffectiveYield(start, end time.Time) (float64, bool)` — формула Global Constraints по `CumLogKey`.
  - `termPremiumHeldShare(calc time.Time, years int, horizonYear int) float64` — доля дней окна `[calc+1, calc+1+years)` с годом `> horizonYear`.
  - `type zcycPoint struct{ Tenor int; Date time.Time; Yield float64 }`
  - `type termPremiumRow struct{ Month, Date time.Time; Tenor uint8; ZcycYield *float64; ZcycDate *time.Time; ExpectedYield, ExpectedYieldCBR float64; TermPremium *float64; HeldShare float64; CurrentKeyRate float64; ForecastRelease time.Time; ForecastHorizonYear uint16; FuturesUsed uint16; PathConflict bool }`
  - `termPremiumRows(calc time.Time, withFutures, cbrOnly *indexPath, forecast *keyRateForecast, zcyc map[int]zcycPoint) []termPremiumRow` — по строке на тенор; `zcyc` — последнее значение `≤ calc` по тенору.

- [ ] **Step 1: Тесты** в `bonds/term_premium_test.go`:
  - `TestTermPremiumSnapshotDates`: `from=2024-02-01`, `today=2024-06-12` → `[2024-02-29, 2024-03-29, 2024-04-30, 2024-05-31, 2024-06-12]` (2024-03-31 — воскресенье → пятница 29-го); `today=2024-06-15` (суббота) → последний элемент `2024-06-14`.
  - `TestExpectedEffectiveYieldConstantRate`: траектория на постоянной ключевой 16% → `expectedEffectiveYield(s, s+10 лет)` = `(math.Pow(1+0.16/365, 365) − 1)·100` с допуском `1e-9`; окно за концом траектории → `ok=false`.
  - `TestTermPremiumHeldShare`: `calc=2026-12-16`, `years=10`, `horizonYear=2029` → `(D − дней до 2030-01-01) / D` с допуском `1e-12`; `years=1` → `0`.
  - `TestTermPremiumRowsStaleZcycIsNull`: КБД 10л датой `calc − 11 дней` → `ZcycYield == nil`, `TermPremium == nil`, `ZcycDate` заполнена; датой `calc − 10 дней` → премия = `zcyc − expected`.
  - `TestTermPremiumRowsFuturesVsCBR`: траектория с фьючерсом 13.0 на ближайшее заседание при прогнозе-середине 15.0 → у тенора 1 `ExpectedYield < ExpectedYieldCBR`, `FuturesUsed ≥ 1`; без фьючерсов — равны, `FuturesUsed == 0`.
  - `TestTermPremiumSnapshotsSkipWithoutForecast`: `selectLatestKeyRateForecast(rows, 2024-01-31)` при первом выпуске 2024-02-16 → `nil`, и `termPremiumRows` с `forecast == nil` возвращает пустой срез.
  - Отдельный тест на `readIndexPathInputs` не пишется: эквивалентность `buildIndexPathFromDB` покрывают тесты 1.15 (`go test ./bonds` без изменений).

- [ ] **Step 2: Запуск, падение.** `go test ./bonds -run 'TermPremium|ExpectedEffective' -v` → FAIL (не определены).

- [ ] **Step 3: Реализация** функций из Interfaces в `bonds/term_premium.go`; `readIndexPathInputs` — вынести тело `buildIndexPathFromDB` без `readIndexPathEnd`. `ForecastHorizonYear` — из `forecastHorizon`; `PathConflict` — `withFutures.windowConflict(s, e)`; `FuturesUsed` — из `indexPathSummary(withFutures)`.

- [ ] **Step 4: Запуск.** `go test ./bonds` → PASS (включая все тесты 1.15).

- [ ] **Step 5: Commit** `feat(bonds): term premium math over the index path`.

### Task 2: Таблица и импортёр `ofz_term_premium`

**Files:**
- Create: `bonds/term_premium_import.go`, `bonds/term_premium_import_test.go`
- Modify: `bonds/importers.go`, `dagu/bonds.yaml`

**Interfaces:**
- Consumes: Task 1.
- Produces:
  - `ofzTermPremiumTable = "ofz_term_premium"`, `ofzTermPremiumDdl` (колонки — `termPremiumRow` в snake_case: `month Date, date Date, tenor UInt8, zcyc_yield Nullable(Float64), zcyc_date Nullable(Date), expected_yield Float64, expected_yield_cbr Float64, term_premium_pp Nullable(Float64), held_share Float64, current_key_rate Float64, forecast_release_date Date, forecast_horizon_year UInt16, futures_used UInt16, path_conflict UInt8, updated_at DateTime('Europe/Moscow')`), `ReplacingMergeTree(updated_at) ORDER BY (month, tenor)`, комментарии таблицы и всех колонок; в комментарии таблицы — оговорка спеки §5.2: календарь заседаний читается без as-of фильтра.
  - `zcycAsOfQuery` и `readZcycAsOf(ctx, conn, calc time.Time) (map[int]zcycPoint, error)` — по тенорам `'1','2','5','7','10'` из `cbr_zcyc FINAL`: `argMax(yield, date)`, `max(date)` при `date <= calc`.
  - `type ofzTermPremium struct{}` — `chimport.ImportStat` (`Name() = "ofz_term_premium"`): для каждой даты `termPremiumSnapshotDates(termPremiumStart, today)` — `readIndexPathInputs(calc)`, `End = calc + 10 лет + 1 день`; пропуск даты, если `Forecast == nil`; две траектории (`Futures` как есть и `nil`); `termPremiumRows`; одна батч-вставка всех строк; затем `publish` (каталог + витрина Task 3).
  - `ofzTermPremiumSeriesMeta() []util.SeriesMeta` — ряды `term_premium_10y`, `term_premium_2y`, `expected_yield_10y` с источником `ofz_term_premium`.

- [ ] **Step 1: Тесты** `TestOfzTermPremiumDDL` (содержит `ORDER BY (month, tenor)`, `ReplacingMergeTree(updated_at)`, все 15 колонок с `COMMENT`), `TestZcycAsOfQuery` (`date <= ?`, `FINAL`, теноры `'1','2','5','7','10'`, `argMax(yield, date)`), `TestOfzTermPremiumRegistered` (в `bondImporters` есть `ofz_term_premium`), `TestOfzTermPremiumSeriesMeta` (3 ряда, источник `ofz_term_premium`), `TestBondsDagRunsTermPremiumAfterProjection` (в `dagu/bonds.yaml` шаг `ofz_term_premium` идёт после `bond_coupon_projection`, `continue_on.failure: true`).
- [ ] **Step 2: Запуск, падение.** `go test ./bonds -run 'OfzTermPremium|ZcycAsOf|TermPremiumAfter' -v` → FAIL.
- [ ] **Step 3: Реализация** из Interfaces; лог импортёра: число снимков, пропущенных без прогноза, строк, последняя премия 10л.
- [ ] **Step 4: Запуск.** `go test ./bonds` → PASS; `go vet ./bonds` → ok.
- [ ] **Step 5: Commit** `feat(bonds): ofz_term_premium importer with monthly as-of snapshots`.

### Task 3: Витрина `v_ofz_macro_regime`

**Files:**
- Create: `bonds/macro_regime_view.go`, `bonds/macro_regime_view_test.go`
- Modify: `bonds/term_premium_import.go` (публикация витрины), `sql/mcp_kimi_reader.sql`, `scripts/mcp_check.py`

**Interfaces:**
- Consumes: Task 2 (`ofz_term_premium`), `v_ofz_signal`, `cbr_infl_exp`, `v_cbr_mt_forecast`, `v_ofz_stress`.
- Produces: `vOfzMacroRegime util.View` (`Name: "v_ofz_macro_regime"`) с колонками спеки §5.5:
  `month, date, term_premium_10y, term_premium_5y, term_premium_2y, expected_10y, ofz_10y, held_share_10y, forecast_horizon_year, ofz_1y, slope_10y_1y_pp, ofz_10y_minus_key_rate_pp, real_yield_10y_pp, key_rate, inflation_yoy, infl_exp_households, cbr_cpi_next_year_mid, cbr_cpi_revision_3m_pp, cbr_key_rate_next_year_mid, cbr_key_rate_revision_3m_pp, futures_vs_forecast_pp, auction_placed_bn, auction_demand_to_placed, auction_cutoff_minus_secondary_pp`, и для `term_premium_10y, slope_10y_1y_pp, real_yield_10y_pp, inflation_yoy, infl_exp_households, auction_cutoff_minus_secondary_pp` — `<name>_chg_3m` и `<name>_pctl`.

Правила SQL (решения плана):
- Сетка: `arrayJoin` месяцев от `2013-09-01` до `toStartOfMonth(today())`; `date` = `least(today(), toLastDayOfMonth(month))`, суббота/воскресенье → пятница.
- Кривая: ASOF из `v_ofz_signal` по `date ≤ m.date`; если `m.date − signal.date > 10` → все колонки кривой NULL. `inflation_yoy` берётся из той же ASOF-строки без правила свежести (оно уже «на дату публикации»).
- `infl_exp_households`: ASOF `cbr_infl_exp FINAL` где `name = 'ожидаемая инфляция'`, `date ≤ m.date`.
- Прогноз ЦБ: середина `(lo + hi) / 2` года `year(date) + 1` из `argMax` по `release_date ≤ date`; пересмотр — минус то же по `release_date ≤ addMonths(date, −3)`.
- `futures_vs_forecast_pp` = `expected_yield − expected_yield_cbr` тенора 1 при `futures_used > 0`, иначе NULL.
- `*_chg_3m` = значение − `lagInFrame(значение, 3)` по сетке (`ORDER BY month`); NULL, если любое из двух NULL.
- `*_pctl` = `100 · countIf(x ≤ v) / count(x)` по не-NULL точкам окна `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`; NULL, если не-NULL точек меньше 12 или `v` NULL.

- [ ] **Step 1: Тесты.**
  - `TestMacroRegimeViewContract`: SQL содержит `toDate('2013-09-01')`, `ofz_term_premium FINAL`, `v_ofz_signal`, `name = 'ожидаемая инфляция'`, `format = 'Аукцион'`, `paper_type = 'ОФЗ-ПД'`, `addMonths(`, `lagInFrame(`, `UNBOUNDED PRECEDING AND CURRENT ROW`, `>= 12`, `> 10`; не содержит `UNBOUNDED FOLLOWING` (заглядывание вперёд); комментарии заданы для всех колонок из Interfaces.
  - `TestMacroRegimeViewLive` (флаг `OFZ_REGIME_LIVE=1`, `CLICKHOUSE_URL`, только чтение витрины на рабочей базе): месяцы уникальны и идут без пропусков с 2013-09; `term_premium_10y` NULL до 2024-02 и заполнен после; `*_pctl` в `[0, 100]` и NULL в первых 11 непустых точках метрики; `slope_10y_1y_pp_chg_3m` на 2026-11 = значение 2026-11 − значение 2026-08 (`1e-9`); строки, где КБД старше 10 дней, имеют NULL во всех колонках кривой; `cbr_key_rate_revision_3m_pp` на 2026-11 и 2026-10 оба ненулевые или оба нулевые.
- [ ] **Step 2: Запуск, падение.** `go test ./bonds -run MacroRegime -v` → FAIL.
- [ ] **Step 3: Реализация** витрины; публикация в `ofzTermPremium.publish` после каталога; `GRANT SELECT ON default.v_ofz_macro_regime TO kimi_reader;` в `sql/mcp_kimi_reader.sql`; в `scripts/mcp_check.py` — витрина читается, `ofz_term_premium` закрыта.
- [ ] **Step 4: Запуск.** `go test ./bonds` → PASS; `python3 -m py_compile scripts/mcp_check.py`.
- [ ] **Step 5: Commit** `feat(bonds): v_ofz_macro_regime monthly view with 3m change and as-of percentiles`.

### Task 4: Дашборд `ofz-macro-regime`

**Files:**
- Create: `grafana/ofz_macro_regime.go`, `grafana/ofz_macro_regime_test.go`, `dashboard/ofz-macro-regime.json` (генерируется)
- Modify: `grafana/main.go`, `Makefile` (`DASHBOARDS`)

**Interfaces:**
- Consumes: Task 3 (`v_ofz_macro_regime`), helpers `grafana/shared.go` (`timeseriesQuery`, `timeseriesDefaults`, `statDefaults`, `axisPlacementRightProp`).
- Produces: `OfzMacroRegimeUID = "ofz-macro-regime"`, `NewOfzMacroRegime() *dashboard.DashboardBuilder`.

Состав (15 панелей в 5 рядах):
1. «Премия за срок»: стат «Премия 10л, п.п.», «Изменение за 3 мес., п.п.», «Перцентиль на дату, %»; графики «КБД 10л и ожидаемая 10л» (+ `forecast_horizon_year` ступенькой на правой оси — отметка методических скачков якоря; аннотаций в коде дашбордов репо нет), «Премия 10л / 5л / 2л», «ОФЗ 10л − ключ (с 2013)».
2. «Кривая»: «Наклон 10л − 1г», «Реальная доходность 10л».
3. «Инфляция»: «ИПЦ г/г и ожидания населения», «Прогноз ЦБ по инфляции на следующий год и пересмотр за 3 мес.».
4. «Ставка»: «Прогноз ЦБ по ставке на следующий год и пересмотр за 3 мес.», «Фьючерсы − прогноз ЦБ (1 год)».
5. «Предложение»: «Размещено, млрд ₽», «Спрос / размещено», «Отсечка − вторичка, п.п.».

- [ ] **Step 1: Тесты** по образцу `bond_attractiveness_test.go`: `TestOfzMacroRegimeHasFifteenPanels`, `TestOfzMacroRegimeRows` (5 рядов с названиями выше по порядку), `TestOfzMacroRegimeOnlyView` (каждый SQL читает только `v_ofz_macro_regime`), `TestOfzMacroRegimeTimeFilter` (каждый timeseries содержит `$__timeFilter(date)`), `TestOfzMacroRegimeNoVerdicts` (нет value mapping и порогов с цветом, кроме базового; ни одного текста «покупать/продавать/дно»).
- [ ] **Step 2: Запуск, падение.** `cd grafana && go test ./... -run OfzMacroRegime` → FAIL.
- [ ] **Step 3: Реализация**, регистрация в `main.go` после `BondCalculatorUID`, `ofz-macro-regime` в `DASHBOARDS`; `make grafana-build` пишет `dashboard/ofz-macro-regime.json`.
- [ ] **Step 4: Запуск.** `make grafana-validate`, повторный `make grafana-build` без diff → PASS.
- [ ] **Step 5: Commit** `feat(grafana): ofz-macro-regime dashboard`.

### Task 5: Документация, живая приёмка, PR

**Files:**
- Modify: `ARCHITECTURE.md`, `docs/IMPORTERS.md`, `README.md`, `docs/GRAFANA.md`, `docs/ROADMAP_OFZ_MARKET.md` (пункт `ofz-market/1.16`, статус `🔶 In Review`, сводная таблица), `docs/ROADMAP_INDEX.md` (`1.1`–`1.16`)

- [ ] **Step 1: Документация** по образцу записей 1.8 и 1.15 (DDL `ofz_term_premium` и описание витрины в `ARCHITECTURE.md`; строка импортёра; дашборд). `make docs-check` → exit 0.
- [ ] **Step 2: Живой прогон**
  ```bash
  make import STAT=cbr_zcyc
  make import STAT=keyrate_futures
  make import STAT=ofz_term_premium
  make import STAT=ofz_term_premium   # повтор: те же строки, без роста count()
  OFZ_REGIME_LIVE=1 go test ./bonds -run 'MacroRegime' -v
  ```
  Записать в протокол: число снимков и строк; премия 10л/5л/2л на 2026-05 и 2026-11 (ожидание: 10л растёт); ожидаемая 10л на текущую дату против средней траектории 1.15 за 10 лет; даты смены `forecast_horizon_year`; `count()` после повтора; `make mcp-check` (если локальный `kimi_reader` настроен, иначе — в PR как непроверенное).
- [ ] **Step 3: Полные проверки** `make all`, `make grafana-validate`, `make docs-check` → exit 0.
- [ ] **Step 4: Commit** `docs: ofz-market/1.16 macro regime`.
- [ ] **Step 5: PR** — спросить владельца, затем push и PR в `main` с протоколом и deferred items; без строк об авторстве ИИ.
