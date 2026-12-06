# План: календарь купонов и амортизации MOEX (`ofz-market/1.4`)

**Спека:** [2026-12-06-moex-bond-cashflows-design.md](../specs/2026-12-06-moex-bond-cashflows-design.md). **Issue:** [#379](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/379). **Ветка:** `feat/ofz-market-1.4`.

## Task 1: спека, план, роадмап

- Записать спеку и этот план.
- В `docs/ROADMAP_OFZ_MARKET.md` у `ofz-market/1.4` добавить `Issue #379`, ссылки на спеку/план, статус `🔶 In Progress`.
- Коммит `docs: spec and plan for moex bond cashflows`.

## Task 2: RED — тесты разбора

- `bonds/cashflows_test.go`: тесты `parseBoardSecurities`, `parseBondization`, `issueHash`, `shouldFetchSchedule`.
- Фикстуры `bonds/testdata/`: снимок TQCB/TQOB и `bondization` для 3 бумаг.
- `go test ./bonds` — падает, потому что функций нет.

## Task 3: GREEN — разбор и HTTP

- `bonds/cashflows.go`: типы, `fetchBoard`, `fetchBondization`, `parseBoardSecurities`, `parseBondization`, `issueHash`.
- `bonds/cashflows_test.go`: добавить `httptest` тест URL/статуса.
- `go test ./bonds` — зелёный.

## Task 4: RED — DDL, реестр, витрина

- Тесты на DDL-контракт, имя импортёра, единственную регистрацию, витрину только `v_*`, dagu.
- `go test ./bonds` — падает.

## Task 5: GREEN — импортёр, DDL, витрина, каталог

- `bonds/importers.go`, `bonds/views.go`, `bonds/series_meta.go`.
- `moex_bond_cashflows` DDL, батч, кэш, `v_bond_cashflow_calendar`, `series_catalog`.
- `go test ./bonds` — зелёный.

## Task 6: интеграция

- `main.go` blank import `bonds`.
- `dagu/bonds.yaml` (20:17 МСК).
- `sql/mcp_kimi_reader.sql` — grant на витрину.
- `docs/IMPORTERS.md`, `README.md`, `ARCHITECTURE.md` §6.1/§6.2/§6.3.
- `scripts/mcp_check.py` — блок `v_bond_cashflow_calendar` (купоны, maturity/amortization, оферты, каталог, закрытая сырая таблица).
- `make all`, `make docs-check`, `dagu validate dagu/bonds.yaml`.

## Task 7: живая приёмка

- `make import STAT=moex_bond_cashflows` — строки, `uniqExact(secid)`, даты.
- Повтор — no-op.
- 3–5 платежей сверить с MOEX/брокером.
- `make mcp-check`.
- Протокол — комментарием в PR; без живого ClickHouse PR не получает `Done`.

## Риски

- ~3 тыс. запросов `bondization` на первом прогоне: конкурентность 4–8, backoff, кэш 7 дней.
- `ACCRUEDINT` в рублях не используется в этом PR; календарь хранит `amount_rub` отдельно.
- TQCB `SECTYPE=3` — суверенный/внешний долг; исключается из корпоративного покрытия, но TQOB идёт отдельно.
