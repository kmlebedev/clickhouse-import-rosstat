# План: микроструктура ОФЗ/ВДО (`ofz-market/1.3`)

**Спека:** [2026-12-07-bond-liquidity-design.md](../specs/2026-12-07-bond-liquidity-design.md). **Ветка:** `feat/ofz-market-1.3`. **Issue:** [#378](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/378).

## Task 1: спека, план, роадмап, issue

- Записать спеку/план; добавить `ofz-market/1.3` в `ROADMAP_OFZ_MARKET.md` со статусом `In Progress`.
- Claim issue #378; Project V2 Status `In Progress`.
- Коммит `docs: spec and plan for bond liquidity`.

## Task 2: RED — тесты импортёра и расчёта

- `bonds/liquidity_test.go`: DDL, `Name()`, реестр, витрина, каталог, DAG, расчёт оборота/avg/max/spread/quote age/days since.
- `go test ./bonds` — падает.

## Task 3: GREEN — импортёр и витрина

- `bonds/liquidity.go`: чтение `transaq_securities`, `transaq_securities_info`, `transaq_trades`, `transaq_quotes`; расчёт; `bond_liquidity_daily`; `v_bond_liquidity`.
- `bonds/importers.go`, `bonds/views.go`, `bonds/series_meta.go`, `dagu/bonds.yaml`, grant.
- `go test ./bonds` — зелёный.

## Task 4: документация и проверки

- `ARCHITECTURE.md` §6.1/§6.2/§6.3/§7, `docs/IMPORTERS.md`, `README.md`, `scripts/mcp_check.py`.
- `make all`, `make docs-check`, `dagu validate dagu/bonds.yaml`.

## Task 5: живая приёмка

- `make import STAT=bond_liquidity`; строки, крайние даты, повтор; при пустых trades/quotes — 0/NULL.
- `make mcp-check`; grant и комментарии.
- Живые bid/ask/оборот — staging/owner-assisted.

## Task 6: PR

- Один PR с `Closes #378` (вне backticks), протокол комментарием, статус роадмапа `In Review`.

## Риски

- Локальная лента Transaq пуста: `trade_count=0`, bid/ask NULL — не ошибка.
- `transaq_securities.currency` заполнится после сеанса экспортёра; без неё `currency` пустая и FX-срез неполон.
- Точная вселенная ВДО — после `ofz-market/1.2`; здесь только `instrument_type`/`board`.
