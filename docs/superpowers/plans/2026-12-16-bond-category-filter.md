# Категоризация облигаций и фильтр неклассических выпусков: план

**Пункт:** `ofz-market/1.13`, issue #652. **Спека:** [design](../specs/2026-12-16-bond-category-filter-design.md).

1. **Подготовка.** Добавить пункт `ofz-market/1.13` в `docs/ROADMAP_OFZ_MARKET.md`;
   спека и план — первыми коммитами ветки `feat/ofz-market-1.13`.
2. **Календарь MOEX.** В `bonds/cashflows.go` добавить `BondType`/`BondSubtype` в
   `cashflowRow` и заполнять из `boardSecurity` в `parseBondization`; поднять
   `cashflowParserVersion` до `"6"`. В `bonds/cashflows_import.go` добавить колонки
   `bond_type`/`bond_subtype` в DDL и идемпотентные миграции; в
   `bonds/views.go` вывести их в `v_bond_cashflow_calendar` с комментариями.
3. **Витрины.** В `views/bond_screen_views.go` взять `bond_type`/`bond_subtype` из
   `cf` CTE, вычислить `bond_category` в `b2` по таблице маппинга, добавить поля в
   `v_bond_screen` и `v_bond_calculator`, комментарии колонок.
4. **Дашборд.** В `grafana/bond_calculator.go` добавить переменную `category`
   («Категория выпуска», default «Классическая»), фильтр в `bcScreenFilters`,
   колонку «Категория» в таблицах TOP и горизонтов; пересобрать
   `dashboard/bond-calculator.json`.
5. **Тесты.** Обновить `bonds/cashflows_test.go`, `bonds/importers_test.go`,
   `views/bond_screen_views_test.go`, `grafana/bond_calculator_test.go`: парсинг
   классификатора, DDL/миграции, маппинг категорий, 9-я переменная и SQL-контракт.
6. **Документация.** Обновить `ARCHITECTURE.md` (§6.1, §6.3, §6.7), `README.md`,
   `docs/IMPORTERS.md`, `scripts/mcp_check.py`.
7. **Проверка и PR.** `make all`, `make docs-check`, `make grafana-validate`,
   `make grafana-build`, `make mcp-check`; импорт цепочки и живая проверка
   `RU000A10EYK9`; PR с `Closes #652` и протоколом приёмки; финальное ревью ветки
   на `qwencloud/qwen3.8-flash`.
