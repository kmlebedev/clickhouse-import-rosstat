# Рыночная траектория ставки и SQL-расчёт купонов флоатеров: план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** заменить траекторию 1.14 на рыночную (фьючерсы KEYRATE → прогноз ЦБ, подогнанный под средние за год), сохранить её в `bond_index_path` и считать купоны флоатеров в ClickHouse одной формулой через накопленный индекс.

**Architecture:** Go строит дневную траекторию (ступенчатая ключевая ставка, RUONIA, рабочие дни, накопленные индексы) и пишет её батчем. Калибровка спреда и проекция — один `INSERT … SELECT` в `bond_coupon_projection`. Go-код 1.14 становится эталоном (оракулом) и сверяется с SQL тестом на одноразовой базе по образцу `TestBondYieldSQLParityLive`.

**Tech Stack:** Go, clickhouse-go/v2, ClickHouse SQL, dagu.

**Spec:** `docs/superpowers/specs/2026-12-17-bond-index-path-sql-projection-design.md` (читать вместе с планом; спека 1.14 — `docs/superpowers/specs/2026-12-16-bond-floating-coupon-projection-design.md`).

**Рабочая копия:** `.worktrees/ofz-market-1.15`, ветка `feat/ofz-market-1.15` поверх `feat/ofz-market-1.14`.

## Global Constraints

- Никаких данных из будущего: факт `date ≤ date`; фьючерсы — котировка последнего торгового дня `≤ date`; прогноз ЦБ — винтаж `release_date ≤ date`; заседания — `event_date ≥ date` (заседание в дату расчёта учитывается через истекающую серию).
- Фьючерс: цена — `settle`, `LAST`/`close` не использовать; серия пропускается, если `openposition = 0` в её последний торговый день `≤ date`.
- Решение ЦБ вступает в силу на следующий рабочий день (пн–пт) после даты заседания.
- Хвост подгоняется только для годов `y > year(date)`; остаток года `< 25%` дней → `δ = 0`, `path_conflict = 1`; проверка конфликта (знак `δ` против `последний settle − текущая ставка`, если `|…| ≥ 0.01`) — только в первом подгоняемом году.
- Начало траектории — `2013-09-13`; конец — максимальная `cashflow_date` флоатеров + 1 день.
- Накопленные индексы на начало дня: `cum(d) = Σ_{t<d} r(t)/100/365`, `cum_log(d) = Σ_{t<d} ln(1 + r(t)/100/365)`.
- Окна: `same_0`, `same_5`, `same_7`, `previous`; начисление: `simple`, `compound` (кандидат только если `coupon_details` содержит «индекс», без учёта регистра).
- Калибровка: до 8 последних известных периодов; `fit_error > 0.75` → `high_error`; допуск выбора кандидата `0.005` п.п.; порядок простоты: `simple` < `compound`, `same_0` < `same_5` < `same_7` < `previous`, больше периодов, порядок баз `projectionBases`.
- RUONIA после `date` = ключ + медиана (RUONIA − ключ) за последние 60 наблюдений.
- Значения `source`: `actual`, `futures`, `cbr_forecast`, `hold`, `synthetic_meeting`.
- Контракт `bond_yield` не меняется; `bonds/yield_calc.go` не трогать.
- Коммиты и PR без строк `Co-Authored-By`, без упоминаний Claude/AI.
- Комментарии таблиц и всех колонок, миграции `ADD COLUMN IF NOT EXISTS … AFTER`, гранты только на витрины.

## Review Focus

1. **Пустая или отсутствующая `keyrate_futures`** (свежая база, сбой DAG moex) — траектория строится из удержания и прогноза ЦБ, импорт не падает. Тесты: Task 1 (`TestKeyRateStepsNoFutures`), Task 3 (`TestIndexPathReadersToleratesMissingFutures`).
2. **Календарь без расписания следующего года или пустой** — синтетические заседания; при пустом календаре ставка держится, проекции строятся. Тест: Task 1 (`TestFutureMeetingsSynthetic`, `TestKeyRateStepsEmptyCalendar`).
3. **Серия фьючерса без совпадающего заседания** (внеочередное заседание, календарь отстал) — серия игнорируется с предупреждением, не создаёт ступень. Тест: Task 1 (`TestKeyRateStepsIgnoresUnmatchedFuture`).
4. **Купонное окно за границами траектории** (выпуски до 2013-09-13, сдвиг на 7 рабочих дней от начала ряда) — период исключается из калибровки, без паники. Тест: Task 4 (`TestOracleSkipsWindowsOutsidePath`).
5. **Медиана по чётному числу периодов** в SQL совпадает с Go (среднее двух средних). Тест: фикстура паритета Task 5 содержит выпуск с 4 известными периодами.

---

## Файлы

| Файл | Ответственность |
|---|---|
| `bonds/index_path.go` (new) | расписание заседаний, ступени ставки, подгонка хвоста, дневная траектория, накопленные индексы, ставка окна |
| `bonds/index_path_test.go` (new) | юнит-тесты построителя |
| `bonds/index_path_import.go` (new) | DDL `bond_index_path`, чтение входов, запись батчем, витрина `v_bond_index_path` |
| `bonds/index_path_import_test.go` (new) | DDL/витрина/читатели |
| `bonds/coupon_projection.go` (modify) | оракул на `indexPath`, новые кандидаты; удаление `keyRatePath` |
| `bonds/coupon_projection_legacy_test.go` (new) | старый `computeKeyRatePath` 1.14 — только для сравнения качества траектории |
| `bonds/coupon_projection_sql.go` (new) | SQL `INSERT … SELECT` калибровки и проекции |
| `bonds/coupon_projection_sql_test.go` (new) | контракт SQL + паритет SQL ↔ оракул на одноразовой базе |
| `bonds/coupon_projection_import.go` (modify) | импортёр: траектория → SQL; миграции колонок |
| `bonds/coupon_projection_live_test.go` (new) | backtest и качество траектории на живой базе (под флагами) |
| `bonds/views.go`, `bonds/series_meta.go`, `sql/mcp_kimi_reader.sql`, `scripts/mcp_check.py`, `ARCHITECTURE.md`, `docs/IMPORTERS.md`, `README.md`, `docs/ROADMAP_OFZ_MARKET.md`, `docs/ROADMAP_INDEX.md` (modify) | витрины, каталог, гранты, проверки, документация |

---

### Task 1: Расписание заседаний и ступени ключевой ставки

**Files:**
- Create: `bonds/index_path.go`, `bonds/index_path_test.go`

**Interfaces:**
- Consumes: `projectionPoint`, `keyRateForecast`, `dateOnly`, `daysBetween` (есть в пакете).
- Produces:
  ```go
  type keyRateFutureQuote struct {
      SecID        string
      DecisionDate time.Time // = дата заседания
      TradeDate    time.Time // последний торговый день ≤ calcDate
      Settle       float64
      OpenPosition uint64
  }
  type keyRateMeeting struct { Date time.Time; Synthetic bool }
  type keyRateStep struct {
      Effective time.Time // первый день действия уровня
      Level     float64
      Source    string    // futures | cbr_forecast | hold | synthetic_meeting
      Conflict  bool
  }
  func futureMeetings(calcDate time.Time, canonical []time.Time, until time.Time) []keyRateMeeting
  func keyRateSteps(calcDate time.Time, currentKey float64, meetings []keyRateMeeting,
      futures []keyRateFutureQuote, forecast *keyRateForecast, until time.Time) []keyRateStep
  func nextWeekday(day time.Time) time.Time // следующий пн–пт строго после day
  ```

- [ ] **Step 1: Тесты расписания** в `bonds/index_path_test.go`:

  ```go
  func TestNextWeekday(t *testing.T)
  // 2026-12-18 (пт) → 2026-12-21; 2026-12-16 (ср) → 2026-12-17
  func TestFutureMeetingsSynthetic(t *testing.T)
  // canonical: 2026-10-23, 2026-12-18 и 8 дат 2027 (02-12, 03-19, 04-30, 06-11, 07-23, 09-10, 10-22, 12-17)
  // calcDate 2026-12-17, until 2029-06-30:
  //  - первой идёт 2026-12-18 (event_date ≥ calcDate), 2026-10-23 отсутствует;
  //  - даты 2027 — Synthetic=false;
  //  - 2028: 8 дат, Synthetic=true, каждая — пятница, |дата − (шаблон+1 год)| ≤ 3 дня;
  //  - 2029: только даты ≤ 2029-06-30.
  func TestFutureMeetingsIncludesCalcDate(t *testing.T)
  // calcDate = 2026-12-18 и заседание 2026-12-18 → оно первое в результате
  ```

- [ ] **Step 2: Тесты ступеней:**

  ```go
  func TestKeyRateStepsFuturesThenForecastFit(t *testing.T)
  // calc 2026-12-17, currentKey 16; расписание из TestFutureMeetingsSynthetic;
  // futures: 2026-12-18 settle 15.5 OI 10; 2027-02-12 settle 15.0 OI 5; 2027-03-19 settle 14.5 OI 0;
  // forecast Years {2027: 13.0, 2028: 10.0}; until 2030-12-31. Проверить:
  //  - ступень Effective 2026-12-21 Level 15.5 Source futures; Effective 2027-02-15 Level 15.0 futures;
  //  - серия 2027-03-19 пропущена (OI 0): ступень на 2027-03-22 имеет Source cbr_forecast и Level < 15.0;
  //  - средняя ставка по дням 2027 (через stepLevelOn ниже) = 13.0 ± 0.01;
  //  - средняя по дням 2028 (366 дней) = 10.0 ± 0.01;
  //  - в 2029–2030 уровень постоянен (= последнему уровню 2028), Source hold;
  //  - ни одна ступень не Conflict.
  func TestKeyRateStepsConflictFirstYearOnly(t *testing.T)
  // как выше, но futures 2026-12-18 settle 13.0, 2027-02-12 settle 12.0 (направление −4),
  // forecast {2027: 14.0, 2028: 10.0}: все ступени 2027 после 2027-02-15 — Level 12.0, Conflict=true;
  // 2028 подогнан: средняя 10.0 ± 0.01, Conflict=false.
  func TestKeyRateStepsShortRemainder(t *testing.T)
  // futures покрывают все заседания 2027 кроме 2027-12-17 (OI>0, settle по убыванию от 15.5 шагом 0.25):
  // остаток 2027 < 25% → ступень 2027-12-20 Level = предыдущему, Conflict=true.
  func TestKeyRateStepsCurrentYearHolds(t *testing.T)
  // calc 2026-11-02, заседания 2026-12-18 без фьючерса: ступень 2026-12-21 Level = currentKey, Source hold.
  func TestKeyRateStepsNoFutures(t *testing.T)
  // futures nil: заседания 2026 — hold; 2027 и 2028 подогнаны к прогнозу (средние ± 0.01).
  func TestKeyRateStepsIgnoresUnmatchedFuture(t *testing.T)
  // серия с DecisionDate 2027-01-15 (нет заседания) не даёт ступени на 2027-01-18.
  func TestKeyRateStepsEmptyCalendar(t *testing.T)
  // meetings пусты → шагов нет (ставка держится на currentKey).
  func TestKeyRateStepsNoForecast(t *testing.T)
  // forecast nil: после фьючерсного участка все ступени hold.
  ```

  Вспомогательная для тестов (в `index_path.go`, нужна и Task 2): `func stepLevelOn(steps []keyRateStep, currentKey float64, day time.Time) (float64, keyRateStep, bool)` — уровень последней ступени с `Effective ≤ day`, иначе `currentKey` и `false`.

- [ ] **Step 3: Запустить — должны упасть**

  Run: `go test ./bonds -run 'TestNextWeekday|TestFutureMeetings|TestKeyRateSteps' -v`
  Expected: FAIL (`undefined: futureMeetings` и т.п.)

- [ ] **Step 4: Реализовать `futureMeetings`, `keyRateSteps`, `nextWeekday`, `stepLevelOn`**

  - Шаблон синтетики: последний год, в котором у `canonical` ≥ 6 дат; для каждого года `y` > максимального года `canonical` — даты шаблона с годом `y` (29 февраля → 28), сдвинутые к ближайшей пятнице: сб −1, вс −2, пн −3, вт +3, ср +2, чт +1.
  - Подгонка года `y` (алгоритм, который сигнатура не задаёт):
    ```text
    N   = число дней года y
    e_k = nextWeekday(m_k) для непокрытых заседаний года y, k = 1..n, по возрастанию
    w_k = число дней года y в [e_k, e_{k+1}), для k = n — до 31.12 включительно
    W   = Σ w_k;  F = сумма уровней по дням года y до e_1 (по уже построенным ступеням)
    δ   = (mid_y·N − F − L0·W) / Σ k·w_k,  L_k = L0 + k·δ
    W/N < 0.25 → δ = 0, Conflict
    первый подгоняемый год и |dir| ≥ 0.01 и sign(δ) = −sign(dir) → δ = 0, Conflict
    ```
    `dir` = последний использованный `settle` − `currentKey` (если фьючерсов нет — проверки нет).
  - Покрытые заседания (есть серия с `DecisionDate == m.Date` и `OpenPosition > 0`) дают ступень `futures`. Непокрытые в годах `≤ year(calcDate)`, после последнего года прогноза и в годах без строки прогноза — ступень `hold` с текущим уровнем. Подогнанные — `cbr_forecast`, а у синтетического заседания всегда `synthetic_meeting`.
  - Серии без совпадающего заседания — `log.Warnf` и пропуск.

- [ ] **Step 5: Запустить — должны пройти**

  Run: `go test ./bonds -run 'TestNextWeekday|TestFutureMeetings|TestKeyRateSteps' -v`
  Expected: PASS

- [ ] **Step 6: Commit**

  ```bash
  git add bonds/index_path.go bonds/index_path_test.go
  git commit -m "feat(bonds): key-rate steps from KEYRATE futures and CBR annual averages"
  ```

### Task 2: Дневная траектория и накопленные индексы

**Files:**
- Modify: `bonds/index_path.go`, `bonds/index_path_test.go`

**Interfaces:**
- Consumes: Task 1 (`keyRateSteps`, `futureMeetings`, `stepLevelOn`), `trailingRuoniaSpread`, `normalizeProjectionPoints` (1.14).
- Produces:
  ```go
  const indexPathSourceActual = "actual" // и остальные значения source как константы
  var indexPathStart = time.Date(2013, time.September, 13, 0, 0, 0, 0, time.UTC)
  type indexPathInput struct {
      CalcDate  time.Time
      KeyRate   []projectionPoint
      Ruonia    []projectionPoint
      Meetings  []time.Time        // все канонические даты заседаний
      Futures   []keyRateFutureQuote
      Forecast  *keyRateForecast   // nil — нет прогноза
      End       time.Time          // последний день траектории включительно
  }
  type indexPathDay struct {
      Day            time.Time
      KeyRate        float64
      Ruonia         float64
      Source         string
      PathConflict   bool
      IsBusinessDay  bool
      BDIndex        uint32
      CumKey, CumRuonia, CumLogKey, CumLogRuonia float64
  }
  type indexPath struct {
      CalcDate        time.Time
      ForecastRelease time.Time // zero — прогноза нет
      CurrentKeyRate  *float64
      NextMeeting     time.Time // первое заседание > CalcDate (для колонки next_meeting_date)
      Days            []indexPathDay // непрерывно по дням от старта до End
  }
  func buildIndexPath(in indexPathInput) (*indexPath, error) // ошибка: нет ни одной точки ключевой ставки
  func (p *indexPath) day(d time.Time) (indexPathDay, bool)
  func (p *indexPath) shiftBusinessDays(d time.Time, n int) (time.Time, bool) // n=0 → d
  func (p *indexPath) windowRate(base, accrual string, start, end time.Time) (float64, bool)
  func (p *indexPath) windowConflict(start, end time.Time) bool
  ```

- [ ] **Step 1: Тесты**

  ```go
  func TestBuildIndexPathActualThenSteps(t *testing.T)
  // старт = max(2013-09-13, первая точка ключа, первая точка RUONIA); дни непрерывны;
  // день ≤ calc: KeyRate = forward-fill факта, Source actual; день > calc: уровень ступени, её Source.
  func TestBuildIndexPathRuoniaFuture(t *testing.T)
  // после calc Ruonia = KeyRate + trailingRuoniaSpread(…, 60) (факт: RUONIA = ключ − 0.2 → спред −0.2).
  func TestBuildIndexPathBusinessDays(t *testing.T)
  // ≤ calc: рабочий = есть точка RUONIA в этот день; > calc: пн–пт;
  // BDIndex растёт на 1 на каждом рабочем дне, нерабочий день несёт индекс предыдущего рабочего;
  // shiftBusinessDays(вс, 5) = рабочий день на 5 раньше пятницы перед ним.
  func TestBuildIndexPathCumulative(t *testing.T)
  // постоянные 10% на 30 дней: CumKey(d+30) − CumKey(d) = 30·0.10/365 (1e-12);
  // windowRate("key_rate","simple",d,d+30) = 10 (1e-9);
  // windowRate("key_rate","compound",d,d+30) = ((1+0.1/365)^30 − 1)·365/30·100 (1e-9).
  func TestIndexPathWindowOutside(t *testing.T)
  // окно со стартом до первого дня или концом после End+1 → ok=false.
  func TestBuildIndexPathConflictPropagates(t *testing.T)
  // дни ступеней с Conflict имеют PathConflict=true; windowConflict задевающего окна = true.
  ```

- [ ] **Step 2: Запустить — должны упасть**

  Run: `go test ./bonds -run 'TestBuildIndexPath|TestIndexPathWindow' -v`
  Expected: FAIL (`undefined: buildIndexPath`)

- [ ] **Step 3: Реализовать**

  Накопленные значения на начало дня: `Cum*` первого дня = 0, для следующего дня прибавляется ставка предыдущего. Чтобы окно с концом `End + 1` было вычислимо, траектория хранит дни до `End + 1` включительно. `windowRate`: простое начисление — `(cum(e) − cum(s))·365/D·100`, сложное — `(exp(cumLog(e) − cumLog(s)) − 1)·365/D·100`, `D = e − s` в днях, база `key_rate` или `ruonia`.

- [ ] **Step 4: Запустить — должны пройти**

  Run: `go test ./bonds -run 'TestBuildIndexPath|TestIndexPathWindow|TestKeyRateSteps' -v`
  Expected: PASS

- [ ] **Step 5: Commit**

  ```bash
  git add bonds/index_path.go bonds/index_path_test.go
  git commit -m "feat(bonds): daily index path with business days and cumulative indexes"
  ```

### Task 3: Таблица `bond_index_path`, чтение входов, витрина

**Files:**
- Create: `bonds/index_path_import.go`, `bonds/index_path_import_test.go`
- Modify: `bonds/series_meta.go`, `sql/mcp_kimi_reader.sql`, `scripts/mcp_check.py`

**Interfaces:**
- Consumes: Task 2 (`indexPathInput`, `buildIndexPath`, `indexPath`), 1.14 `readProjectionMacro`, `readKeyRateForecastRows`, `selectLatestKeyRateForecast`, `transaqTableExists` (`bonds/yield.go`).
- Produces:
  ```go
  const bondIndexPathTable = "bond_index_path"
  const bondIndexPathDdl = `CREATE TABLE IF NOT EXISTS %s (…)` // схема — спека §5.2, дословно
  func readKeyRateMeetings(ctx context.Context, conn driver.Conn) ([]time.Time, error)
  func readKeyRateFutures(ctx context.Context, conn driver.Conn, calcDate time.Time) ([]keyRateFutureQuote, error)
  func readIndexPathEnd(ctx context.Context, conn driver.Conn) (time.Time, error) // max(date) флоатеров из v_bond_cashflow_calendar + 1 день
  func buildIndexPathFromDB(ctx context.Context, conn driver.Conn, calcDate time.Time) (*indexPath, error)
  func writeIndexPath(ctx context.Context, conn driver.Conn, p *indexPath, updatedAt time.Time) (int64, error)
  var vBondIndexPath util.View // "v_bond_index_path": последний снимок, комментарии таблицы и всех колонок
  func bondIndexPathSeriesMeta() []util.SeriesMeta // key_rate, ruonia; source = bond_index_path
  ```

- [ ] **Step 1: Тесты** (по образцу `bonds/coupon_projection_import_test.go`)

  ```go
  func TestBondIndexPathDDL(t *testing.T)            // колонки и типы спеки §5.2, ORDER BY (date, day), ReplacingMergeTree(updated_at)
  func TestBondIndexPathView(t *testing.T)           // Name v_bond_index_path; все колонки таблицы с комментарием; max(date)
  func TestBondIndexPathSeriesCatalog(t *testing.T)  // 2 метрики, source bond_index_path
  func TestKeyRateFuturesQueryAsOf(t *testing.T)     // текст запроса: "last_trade >= ", "date <= ", "settle", нет "close"/"LAST"
  func TestKeyRateMeetingsQuery(t *testing.T)        // category = 'cbr' и positionCaseInsensitive(title, 'ключевой ставке') > 0, без фильтра по дате
  func TestIndexPathReadersToleratesMissingFutures(t *testing.T)
  // вынести выбор запроса в func keyRateFuturesQuery(has bool) string: при has=false — пустой SELECT … WHERE 0
  ```

- [ ] **Step 2: Запустить — должны упасть**

  Run: `go test ./bonds -run 'TestBondIndexPath|TestKeyRateFutures|TestKeyRateMeetings|TestIndexPathReaders' -v`
  Expected: FAIL

- [ ] **Step 3: Реализовать**

  `readKeyRateFutures`: `keyrate_futures AS f FINAL` + `keyrate_contract AS c FINAL` (алиас до `FINAL`, см. `moex/keyrate.go`). На каждую серию с `c.last_trade >= calcDate` — строка с `argMax` по `f.date` среди `f.date <= calcDate`. Если таблиц нет (`transaqTableExists`), возвращается пусто. Вставка — `PrepareBatch` по образцу `coupon_projection_import.go`. Грант `GRANT SELECT ON default.v_bond_index_path TO kimi_reader;` (сырая таблица закрыта). В `mcp_check.py` — блок по образцу проверки `v_bond_coupon_projection`: витрина читается, каталог из 2 метрик, сырая таблица закрыта.

- [ ] **Step 4: Запустить — должны пройти**

  Run: `go test ./bonds -v -run 'TestBondIndexPath|TestKeyRate|TestIndexPath' && make lint`
  Expected: PASS, lint чистый

- [ ] **Step 5: Commit**

  ```bash
  git add bonds/index_path_import.go bonds/index_path_import_test.go bonds/series_meta.go sql/mcp_kimi_reader.sql scripts/mcp_check.py
  git commit -m "feat(bonds): bond_index_path table, readers and view"
  ```

### Task 4: Оракул на новой траектории и новых кандидатах

**Files:**
- Modify: `bonds/coupon_projection.go`, `bonds/coupon_projection_test.go`
- Create: `bonds/coupon_projection_legacy_test.go`

**Interfaces:**
- Consumes: Task 2 (`indexPath.windowRate`, `shiftBusinessDays`, `windowConflict`, `CurrentKeyRate`, `NextMeeting`, `ForecastRelease`).
- Produces:
  ```go
  const (
      projectionWindowSame0 = "same_0"; projectionWindowSame5 = "same_5"
      projectionWindowSame7 = "same_7"; projectionWindowPrevious = "previous"
      projectionAccrualSimple = "simple"; projectionAccrualCompound = "compound"
      projectionTieTolerancePP = 0.005
  )
  type projectionCandidate struct { Base, Window, Accrual string }
  func projectionCandidates(details string, extended bool) []projectionCandidate // extended=false → набор 1.14: same_0/previous × simple
  // couponProjectionInput меняется:
  type couponProjectionInput struct {
      CalcDate   time.Time
      Bonds      []projectionBond
      Path       *indexPath
      HasForecast bool
      Extended   bool // true в проде; false — модель 1.14 для сравнения в backtest
  }
  // bondCouponProjectionRow получает поля Window, Accrual string; PathConflict bool
  func projectFloatingCoupons(input couponProjectionInput, updatedAt time.Time) []bondCouponProjectionRow
  ```
  `LagMode` = `same` для `same_N`, `previous` для `previous`.

- [ ] **Step 1: Перенести старую траекторию**: `keyRatePath`, `computeKeyRatePath`, `projectionAnchor`, `projectionIndex`, `newProjectionIndex` и `TestCouponProjectionKeyRatePath` — в `bonds/coupon_projection_legacy_test.go` без изменений (нужны Task 7 для сравнения).

- [ ] **Step 2: Перевести тесты 1.14 на `indexPath`.** Хелпер `testIndexPath(t, calc, key, ruonia []projectionPoint, steps …)` строит путь через `buildIndexPath`. Ожидаемые значения в существующих тестах не меняются там, где ставка после `calc` постоянна. Новые тесты:

  ```go
  func TestOracleSelectsSame7ForLookbackCoupon(t *testing.T)
  // RUONIA меняется ступенями; купоны сгенерированы формулой со сдвигом 7 рабочих дней + 0.5:
  // выбран window same_7, spread 0.5 ± 1e-9, fit_error 0.
  func TestOracleSelectsCompoundForIndexRuonia(t *testing.T)
  // coupon_details "Индекс RUONIA", купоны со сложным процентом: accrual compound, spread ± 1e-9.
  func TestOracleNoCompoundWithoutIndexWord(t *testing.T)
  // те же купоны, coupon_details "Ставка RUONIA": accrual simple.
  func TestOracleTieBreakPrefersSimpler(t *testing.T)
  // постоянная ставка — все кандидаты с fit_error ≈ 0: выбран simple/same_0.
  func TestOracleSkipsWindowsOutsidePath(t *testing.T)
  // выпуск с купонами 2012–2014: периоды до старта пути не входят в history_periods, паники нет.
  func TestOraclePathConflictFlag(t *testing.T)
  // окно будущего купона задевает дни с PathConflict → row.PathConflict = true.
  func TestOracleExtendedFalseMatches114Candidates(t *testing.T)
  // projectionCandidates(details, false) = {same_0, previous} × {simple} × bases.
  ```

- [ ] **Step 3: Запустить — должны упасть**

  Run: `go test ./bonds -run 'TestOracle|TestProjectFloatingCoupons' -v`
  Expected: FAIL

- [ ] **Step 4: Реализовать.** Заменить `idx.average` на `Path.windowRate` с окнами кандидата. Для `same_N`: `s′ = shiftBusinessDays(s, N)`, `e′ = shiftBusinessDays(e, N)`. `previous` — как в 1.14 (`period.prev` / `projectionPreviousWindow`, без предыдущего — откат на `same_0`). Выбор — по правилу допуска из Global Constraints. `!HasForecast` → `no_forecast` (как в 1.14). Ветки 0 и 1 периода — как в 1.14 (`same_0`, `simple`).

- [ ] **Step 5: Запустить — должны пройти**

  Run: `go test ./bonds -v`
  Expected: PASS (весь пакет, включая legacy-тест)

- [ ] **Step 6: Commit**

  ```bash
  git add bonds/coupon_projection.go bonds/coupon_projection_test.go bonds/coupon_projection_legacy_test.go
  git commit -m "feat(bonds): projection oracle on index path with lookback and compound candidates"
  ```

### Task 5: SQL калибровки и проекции + паритет с оракулом

**Files:**
- Create: `bonds/coupon_projection_sql.go`, `bonds/coupon_projection_sql_test.go`

**Interfaces:**
- Consumes: Task 3 (схема `bond_index_path`), Task 4 (оракул, константы окон/начисления, `projectionCandidates`).
- Produces:
  ```go
  type couponProjectionQueryMeta struct {
      CalcDate       time.Time
      UpdatedAt      time.Time
      CurrentKeyRate *float64
      NextMeeting    time.Time
  }
  func couponProjectionInsertQuery(meta couponProjectionQueryMeta) string
  // INSERT INTO bond_coupon_projection (<все колонки, включая index_window, accrual, path_conflict>) SELECT …
  // FROM v_bond_cashflow_calendar (coupon_type='floating') и bond_index_path FINAL (date = CalcDate)
  ```

- [ ] **Step 1: Контрактный тест текста**

  ```go
  func TestCouponProjectionQueryContract(t *testing.T)
  // содержит: "INSERT INTO bond_coupon_projection", "FROM bond_index_path FINAL", "toDate('2026-12-17')",
  // "quantileExactInclusive(0.5)", "same_7", "compound", "bd_index", "high_error", "insufficient_history",
  // "unsupported_base", "no_forecast", "0.75", "0.005";
  // не содержит "median(" (приблизительная медиана ClickHouse).
  ```

- [ ] **Step 2: Тест паритета** `TestCouponProjectionSQLParityLive` (флаг `BOND_SQL_PARITY=1`, `CLICKHOUSE_URL`, одноразовая база — как `TestBondYieldSQLParityLive`). Фикстура строится в Go: путь `buildIndexPath` на синтетических рядах со ступенями, поверх него таблица `v_bond_cashflow_calendar` (колонки `secid, face_value, coupon_details, coupon_percent, coupon_type, kind, date, period_start, amount`) с выпусками:
  - ключ, `same_0`;
  - RUONIA со сдвигом 7 рабочих дней;
  - `previous`;
  - «Индекс RUONIA» со сложным процентом;
  - амортизация;
  - ровно 4 известных периода (чётная медиана);
  - 1 известный период;
  - 0 периодов и `coupon_percent`;
  - ИПЦ;
  - высокий разброс спредов;
  - начавшийся купон с известной суммой.

  Путь пишется в `bond_index_path` через `writeIndexPath`, затем выполняется SQL. Сравнение с `projectFloatingCoupons(Extended: true)` по ключу `(secid, cashflow_date)`:
  - `status`, `base_index`, `index_window`, `accrual`, `lag_mode`, `history_periods` — равенство;
  - `spread_pp`, `projected_rate_pct`, `projected_amount`, `fit_error_pp` — относительная разница ≤ 1e-6.

  Плюс прогон с `forecast_release_date IS NULL` в пути: все строки `no_forecast`.

- [ ] **Step 3: Запустить — должны упасть**

  Run: `go test ./bonds -run TestCouponProjectionQueryContract -v`, затем `BOND_SQL_PARITY=1 CLICKHOUSE_URL=… go test ./bonds -run TestCouponProjectionSQLParityLive -v`
  Expected: FAIL

- [ ] **Step 4: Реализовать SQL.** Цепочка CTE: известные периоды (последние 8) с номиналом по амортизациям → `arrayJoin` кандидатов → границы окна (для `same_N` join по `bd_index` и `is_business_day = 1`) → `cum`/`cum_log` на границах → `groupArray` спредов по `(secid, candidate)` → медиана и MAD через `arrayReduce('quantileExactInclusive(0.5)', …)` → выбор по `fit_error` с допуском и порядком простоты → будущие купоны → `rate`, `amount`, статусы. Дату и мету подставлять литералами (`toDate('…')`), как в `yield_sql.go`.

- [ ] **Step 5: Запустить — должны пройти** (команды Step 3). Expected: PASS.

- [ ] **Step 6: Commit**

  ```bash
  git add bonds/coupon_projection_sql.go bonds/coupon_projection_sql_test.go
  git commit -m "feat(bonds): SQL floater coupon projection via cumulative index"
  ```

### Task 6: Импортёр на SQL, миграции, витрина, документация

**Files:**
- Modify: `bonds/coupon_projection_import.go`, `bonds/coupon_projection_import_test.go`, `bonds/views.go`, `bonds/series_meta.go`, `ARCHITECTURE.md`, `docs/IMPORTERS.md`, `README.md`, `docs/ROADMAP_OFZ_MARKET.md`, `docs/ROADMAP_INDEX.md`

**Interfaces:**
- Consumes: Task 3 (`buildIndexPathFromDB`, `writeIndexPath`, `vBondIndexPath`, `bondIndexPathDdl`), Task 5 (`couponProjectionInsertQuery`).
- Produces: `bondCouponProjectionMigrations []string` — `ALTER TABLE bond_coupon_projection ADD COLUMN IF NOT EXISTS index_window LowCardinality(String) AFTER lag_mode`, затем `accrual … AFTER index_window`, `path_conflict UInt8 … AFTER accrual`. DDL для новых установок содержит эти колонки в том же порядке.

- [ ] **Step 1: Тесты**

  ```go
  func TestBondCouponProjectionDDL(t *testing.T)        // обновить: index_window, accrual, path_conflict после lag_mode
  func TestBondCouponProjectionMigrations(t *testing.T) // три ALTER, IF NOT EXISTS, порядок AFTER
  func TestBondCouponProjectionView(t *testing.T)       // обновить: новые колонки с комментариями
  func TestDaguOrdersCouponProjectionBetweenCashflowsAndYield(t *testing.T) // без изменений — должен остаться зелёным
  ```

- [ ] **Step 2: Запустить — должны упасть.** Run: `go test ./bonds -run 'TestBondCouponProjection' -v`. Expected: FAIL.

- [ ] **Step 3: Переписать `Import`.** Порядок:
  1. DDL обеих таблиц и миграции.
  2. `buildIndexPathFromDB(calcDate)` и `writeIndexPath`.
  3. Если в `v_bond_cashflow_calendar` нет флоатеров — no-op с предупреждением, как в 1.14.
  4. `conn.Exec(couponProjectionInsertQuery)`.
  5. `count` и статусы через `SELECT status, count() FROM bond_coupon_projection FINAL WHERE date = … GROUP BY status`.
  6. Публикация обеих витрин и каталогов.

  В лог пишутся: `path_days`, `futures_used`, `conflict_years`, `forecast_release`, `next_meeting`. Описания в `series_meta.go` и комментарии витрины переписать: траектория = фьючерсы KEYRATE → прогноз ЦБ, подогнанный под средние за год.

- [ ] **Step 4: Документация.**
  - Пункт `ofz-market/1.15` в `docs/ROADMAP_OFZ_MARKET.md` (по образцу 1.14) и в `docs/ROADMAP_INDEX.md`.
  - `ARCHITECTURE.md`: строка `bonds/`, блок `v_bond_coupon_projection`, новый блок `v_bond_index_path`.
  - `docs/IMPORTERS.md`, `README.md`.

- [ ] **Step 5: Проверки.** Run: `make all && make docs-check && make grafana-validate`. Expected: всё зелёное.

- [ ] **Step 6: Commit**

  ```bash
  git add bonds/ ARCHITECTURE.md docs/IMPORTERS.md README.md docs/ROADMAP_OFZ_MARKET.md docs/ROADMAP_INDEX.md
  git commit -m "feat(bonds): coupon projection importer runs SQL over bond_index_path"
  ```

### Task 7: Живая приёмка: backtest, качество траектории, протокол

**Files:**
- Create: `bonds/coupon_projection_live_test.go`

**Interfaces:**
- Consumes: Task 3 (`buildIndexPathFromDB`), Task 4 (`projectFloatingCoupons`, `Extended`), legacy `computeKeyRatePath` (Task 4 Step 1), 1.14 `readProjectionBonds`.

- [ ] **Step 1: Тест backtest'а** `TestCouponProjectionBacktestLive` (флаг `BOND_PROJECTION_LIVE=1`, `CLICKHOUSE_URL`).
  - Для каждого флоатера с ≥ 3 известными купонами последний известный купон убирается из калибровки и предсказывается по фактическому индексу.
  - Ошибка — `|прогноз − факт|` ставки, п.п.
  - Запустить дважды: с `Extended: true` и с `Extended: false` (модель 1.14).
  - Проверки: медиана для `Extended: true` ≤ 0.25 и не больше медианы для `false`; 29023, 29024, 29010 ≤ 0.1.
  - `t.Logf`: медиана, p90, максимум и число выпусков для обоих вариантов.

- [ ] **Step 2: Тест качества траектории** `TestIndexPathQualityLive` (тот же флаг, без порога).
  - Даты расчёта: первые рабочие дни месяцев с первой даты `keyrate_futures`, до `today − 6 месяцев`.
  - Для каждой даты: средняя ставка новой траектории (`buildIndexPathFromDB(calcDate)`) и траектории 1.14 (`computeKeyRatePath`) за следующие 3 и 6 месяцев против факта `cbr_key_rate`.
  - `t.Logf`: средняя абсолютная ошибка обеих траекторий.

- [ ] **Step 3: Прогон на локальной ClickHouse**
  ```bash
  make import STAT=keyrate_futures
  make import STAT=moex_bond_cashflows
  make import STAT=bond_coupon_projection
  make import STAT=bond_yield
  make import STAT=bond_screen_views
  BOND_PROJECTION_LIVE=1 CLICKHOUSE_URL=… go test ./bonds -run 'Live' -v
  BOND_SQL_PARITY=1 CLICKHOUSE_URL=… go test ./bonds -run 'Parity' -v
  ```
  Проверить запросами и записать в протокол:
  - фьючерсные дни `v_bond_index_path` (`source='futures'`) совпадают с `settle` из `v_keyrate_expectations`;
  - `avg(key_rate)` по годам с `source='cbr_forecast'` без `path_conflict` = середина диапазона ± 0.01;
  - статусы `bond_coupon_projection` против 1.14 (`ok` ≥ 549 выпусков);
  - `bond_yield`: `unknown_coupon` не вырос; повторный прогон идемпотентен;
  - `make mcp-check`.

- [ ] **Step 4: Commit**

  ```bash
  git add bonds/coupon_projection_live_test.go
  git commit -m "test(bonds): live backtest and path quality for floater projection"
  ```

- [ ] **Step 5: PR.** Push ветки и PR в `kmlebedev/clickhouse-import-rosstat` (base — `main` после слияния #655, иначе `feat/ofz-market-1.14`). В описание — протокол живой приёмки из Step 3 и числа из Step 1–2. Без строк об авторстве ИИ.
