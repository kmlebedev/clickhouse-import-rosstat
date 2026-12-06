# План: фактическая доходность и топ FX-облигаций (`ofz-market/1.11`)

**Спека:** [2026-12-06-corporate-fx-bond-yield-design.md](../specs/2026-12-06-corporate-fx-bond-yield-design.md). **Ветка:** `feat/ofz-market-1.11`.

## Task 1: спека, план, роадмап, issue

- Записать спеку/план; добавить `ofz-market/1.11` в `ROADMAP_OFZ_MARKET.md` со статусом `In Progress`.
- Создать issue с заголовком `[ofz-market/1.11] Фактическая доходность валютных корпоративных облигаций MOEX`, labels `roadmap:ofz-market`, `role:go`; claim-комментарий.
- Коммит `docs: spec and plan for corporate fx bond yield`.

## Task 2: RED — pure calc

- `bonds/yield_calc_test.go`: effective yield на простом потоке, put truncation, amortization, FX accrued, unknown coupon, top rank.
- `go test ./bonds` — падает.

## Task 3: GREEN — calc

- `bonds/yield_calc.go`: `cashflow`, `accruedFromSchedule`, `effectiveYield`, `macaulayDuration`, `buildYield`, `riskFlags`.
- `go test ./bonds` — зелёный.

## Task 4: RED — importer/views

- Тесты на `bond_yield` DDL/name/registry, витрины только `v_*`, top SQL, dagu step.
- `go test ./bonds` — падает.

## Task 5: GREEN — importer

- `bonds/yield.go`: чтение `v_bond_cashflow_calendar`, `transaq_securities`, `transaq_trades`, `transaq_quotes`, `transaq_candles`, `transaq_securities_info`; расчёт, `bond_yield_daily`, витрины.
- `bonds/importers.go`, `bonds/views.go`, `bonds/series_meta.go`, DAG step, grant.
- `go test ./bonds` — зелёный.

## Task 6: документация и проверки

- `ARCHITECTURE.md` §6.1/§6.2/§6.3/§7, `docs/IMPORTERS.md`, `README.md`, `scripts/mcp_check.py`.
- `make all`, `make docs-check`, `dagu validate dagu/bonds.yaml`.

## Task 7: живая приёмка

- `make import STAT=bond_yield`; статусы, top-20, 5 сверок с MOEX effective.
- Если Transaq-цены пусты — `no_price` и «не проверено» для top; staging owner-assisted.

## Риски

- Локальная Transaq-цена пуста: top не проверить; состояние `no_price` не ошибка.
- `currency` в `transaq_securities` заполнится только после сеанса экспортёра; fallback — MOEX cashflow.
- Put/call-классификация оферт: обновить `parseBondization` и `issueHash` (parser version), затем переимпорт графика.
