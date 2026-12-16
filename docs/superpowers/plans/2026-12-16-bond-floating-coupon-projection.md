# План: расчётный купон флоатеров (ofz-market/1.14)

**Пункт:** `ofz-market/1.14`, issue [#654](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/654).
**Спека:** [2026-12-16-bond-floating-coupon-projection-design.md](../specs/2026-12-16-bond-floating-coupon-projection-design.md).
**Ветка:** `feat/ofz-market-1.14`, worktree `.worktrees/ofz-market-1.14`.

## Шаг 1. Метаданные MOEX (TDD)

1. Тест парсера: `coupon_details` и `coupon_percent` в `boardSecurity`/`cashflowRow`,
   NULL для отсутствующего `COUPONPERCENT`, версия хэша `7`, чувствительность
   `issueHash` к `coupon_details`.
2. DDL/миграции: `coupon_details`, `coupon_percent` в `moex_bond_cashflows` и
   `v_bond_cashflow_calendar`; тесты порядка колонок и комментариев.

## Шаг 2. Импортёр `bond_coupon_projection`

1. Тесты алгоритма (фикстуры):
   - выбор винтажа прогноза: последний `release_date <= date`, будущие не видны;
   - траектория: факт + удержание до следующего заседания + линейные якоря `1 июля`;
   - RUONIA-траектория = ключевая + медианный спред;
   - same-lag (29023/29024), previous-lag (29010), key-rate с амортизацией;
   - `unsupported_base` (ИПЦ), `insufficient_history`, `high_error`, `no_forecast`;
   - подмена только `amount IS NULL` или `period_start >= date`; факт не трогаем;
   - формула ACT/365 и номинал с амортизациями.
2. Реализация `bonds/coupon_projection.go` + `bonds/coupon_projection_import.go`:
   чтение входов, расчёт, `bond_coupon_projection` DDL, батч, `v_bond_coupon_projection`
   с комментариями, `series_catalog`, регистрация в `bonds/importers.go`, шаг в
   `dagu/bonds.yaml` между `moex_bond_cashflows` и `bond_yield`.
3. Грант `sql/mcp_kimi_reader.sql`, проверка `scripts/mcp_check.py`.

## Шаг 3. Интеграция в `bond_yield` и витрины

1. SQL-контракт-тесты: `bondYieldCalcSQL` читает `bond_coupon_projection` на `calc_date`,
   пустой CTE при отсутствии таблицы, `floating_coupon_projected` в medium, статус
   `unknown_coupon` не ставится при известных потоках.
2. `bonds/yield_sql.go`: CTE проекции, подмена `amount`, `estimated_coupon_dates`;
   `bonds/yield.go`: проверка наличия таблицы и подстановка пустого CTE.
3. `views/bond_screen_views.go`: `is_clean_structure` не исключает
   `floating_coupon_projected`; тесты витрин; комментарии.
4. Дашборд: описание в `grafana/bond_calculator.go`, перегенерировать
   `dashboard/bond-calculator.json`.

## Шаг 4. Документация и приёмка

1. `ARCHITECTURE.md` §6.2/§6.3, список импортёров/расписание; `docs/IMPORTERS.md`;
   `README.md`; `docs/ROADMAP_OFZ_MARKET.md` (пункт 1.14 + статус),
   `docs/ROADMAP_INDEX.md` (`1.1`–`1.14`).
2. `make all`, `make docs-check`; по возможности живые прогоны импортов и запросы
   витрин; backtest-числа в протокол.
3. Коммиты, push, PR (`Closes #654`), протокол в комментарии; ревью
   `qwencloud/qwen3.8-flash`, исправить замечания, повторить проверки.
