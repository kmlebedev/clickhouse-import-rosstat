# Ликвидность под бюджет в `bond-calculator`: план

**Пункт:** `ofz-market/1.17`, issue [#664](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/664). **Спека:** [design](../specs/2026-12-22-bond-calculator-liquidity-filter-design.md).

1. **Роадмап и трекер.** Добавить пункт `ofz-market/1.17` в
   `docs/ROADMAP_OFZ_MARKET.md`, диапазон в `docs/ROADMAP_INDEX.md`; завести issue
   `[ofz-market/1.17] …`.
2. **SQL-расчёт.** `bonds/yield_sql.go`: в `bondCandlesCTE` добавить `week_volume_lots`
   и `week_price_qty` (`sumIf` за 7 завершённых дней), в `m1a`/`m1b` вычислить
   `avg_daily_turnover_7d`; вывести в финальный SELECT. `bonds/yield.go`: DDL и
   идемпотентная миграция колонки, поле `bondYieldRow`, scan, batch Append.
   `bonds/series_meta.go`: ряд каталога и origin.
3. **Витрины.** `bonds/views.go`: `avg_daily_turnover_7d` в `v_bond_yield` и
   `v_corporate_fx_bond_yield`, комментарий. `views/bond_screen_views.go`: колонка в
   `v_bond_screen`/`v_bond_calculator`; `current_yield` в `v_bond_calculator`;
   комментарии.
4. **Дашборд.** `grafana/bond_calculator.go`: переменные `top_n` и `yield_metric`
   (label→value), общий фильтр `bcBudgetLiquidityFilter`, фильтр и сортировка в
   TOP-N, scatter на `v_bond_calculator` с выбранной доходностью и фильтром; описания
   панелей; пересобрать `dashboard/bond-calculator.json`.
5. **Тесты.** Обновить `bonds/yield_sql_test.go` (контракт, окно 7 дней, parity-формула),
   `bonds/importers_test.go` (DDL, view, каталог 18), `views/bond_screen_views_test.go`,
   `grafana/bond_calculator_test.go` (11 переменных, TOP/scatter SQL, label/value).
6. **Документация.** `ARCHITECTURE.md` §6.2/§6.3/§6.7, `README.md`,
   `docs/IMPORTERS.md`, `docs/CONFIGURATION.md` при необходимости, `scripts/mcp_check.py`
   (каталог 18, читаемость новых колонок).
7. **Проверка.** `make all`, `make docs-check`, `make grafana-build`,
   `make grafana-validate`, `make import STAT=bond_yield`,
   `make import STAT=bond_screen_views`, `make mcp-check`; живая проверка на staging —
   owner-assisted.
