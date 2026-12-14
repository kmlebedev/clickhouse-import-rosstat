# SQL-калькулятор доходности облигаций и TOP-срезы: план

**Пункт:** `ofz-market/1.12`, issue #642. **Спека:** [design](../specs/2026-12-14-bond-yield-sql-calculator-design.md).

1. **Подготовка.** Исправить статус `ofz-market/1.11` (PR #636 merged) и добавить пункт
   `1.12` в `docs/ROADMAP_OFZ_MARKET.md`; спека и план — первыми коммитами ветки.
2. **SQL-ядро.** Перенести расчёт доходности/НКД/дюрации/статусов/флагов из
   `bonds/yield_calc.go` в SQL-запрос (`bonds/yield_sql.go`), исполняемый импортёром
   `bond_yield`; результат пишется батчем (`PrepareBatch`) в `bond_yield_daily`. Добавить
   миграции `settle_date`, `lot_size`, `buy_*`, горизонтных фактов и `coupon/principal
   due` колонок. Go-функции `yield_calc.go` остаются тестовым оракулом и для golden-
   фикстур, в прод-пути не вызываются.
3. **Витрины.** `v_bond_screen`, `v_bond_top`, `v_bond_calculator` (пакет `views/` или
   `bonds/views.go`), view-only импортёр `bond_screen_views` в `views/` после
   `acra_ratings`; `v_vdo_issuer` — TQCB-фильтр поверх `v_bond_screen`; гранты в
   `sql/mcp_kimi_reader.sql`, комментарии колонок, каталог новых рядов `buy_*`.
4. **Дашборд.** `grafana/bond_calculator.go`: панели покрытия, матрица риск × дюрация,
   scatter, TOP-N с бюджетом, горизонты 1/7/30 дней, контекст; custom-переменные с
   fallback на фиксированные бюджеты; регистрация в `grafana/main.go`, `Makefile`,
   `.github/workflows/dashboards.yml`, `scripts/mcp_check.py`, артефакт
   `dashboard/bond-calculator.json`.
5. **Тесты.** Golden-фикстуры `bonds/testdata/` (YTM/YTP/YTW/дюрация/статусы);
   SQL-parity тест с env-гейтом; тесты SQL-контракта витрин, бакетов, top-ранга,
   отсутствия сырых таблиц в Grafana.
6. **Документация и приёмка.** `ARCHITECTURE.md`, `README.md`, `docs/GRAFANA.md`,
   `docs/IMPORTERS.md`, `docs/ROADMAP_OFZ_MARKET.md`; `make all`, `make docs-check`,
   `make grafana-validate`, `make grafana-build`, `make mcp-check`; живой SQL на
   доступных данных, протокол в PR.
