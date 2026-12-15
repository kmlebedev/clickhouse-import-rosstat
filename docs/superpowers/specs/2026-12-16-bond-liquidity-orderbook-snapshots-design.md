# `bond_liquidity`: bid/ask из снимков L2-стакана — design

**Дата:** 2026-12-16. **Пункт:** продолжение `ofz-market/1.3` (issue [#378](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/378)); отдельный пункт роадмапа и issue заводит владелец. **Роль:** `role:go`.
**Ветка:** `feat/bond-liquidity-orderbook-snapshots`. **Worktree:** `.worktrees/bond-liquidity-orderbook`.
**Зависимость:** `transaq-clickhouse-exporter` PR [#23](https://github.com/kmlebedev/transaq-clickhouse-exporter/pull/23) (L2-стакан облигаций, таблица `transaq_orderbook_snapshots`).

## 1. Задача

`bond_liquidity` берёт bid/ask облигаций TQCB/TQOB из `transaq_quotes`. Эта legacy-таблица:

- хранит последнее значение по ключу `(sec_code, board, price, source)` без времени и сессии: уровень, исчезнувший за время реконнекта, остаётся навсегда (фантомный bid/ask);
- обрезает данные: `price Float32`, объём `Int16` (максимум 32767), доходность `Int8`;
- до PR #23 экспортёра вообще не заполнялась (подписка `quotes` не отправлялась), поэтому сейчас bid/ask = NULL.

PR #23 добавляет `transaq_orderbook_snapshots`: агрегированный по источникам снимок книги (`bid_px`/`ask_px` — `Array(Float64)`, биды по убыванию, аски по возрастанию), с `session_id`, `source_seq`, `quality` (`ok`/`empty`/`one_sided`/`crossed`) и новым полным снимком после каждого реконнекта.

Цель — брать bid/ask из снимков, а `transaq_quotes` оставить только запасным источником, чтобы экспортёр позже мог отключить legacy-запись без потери витрины.

## 2. Источник и правило выбора

- Основной: `transaq_orderbook_snapshots`, последний снимок по `(sec_code, board)` за 7 дней (`argMax` по `(observed_at, source_seq)`), `bid = bid_px[1]`, `ask = ask_px[1]`, `quote_time = max(observed_at)` в МСК. Без `FINAL`: дубли ReplacingMergeTree побайтно равны и `argMax` их не различает.
- Запасной: прежний запрос к `transaq_quotes` — только для `(sec_code, board)`, у которых снимка нет (бумага вне L2-подписки или таблицы снимков ещё нет).
- Если снимок есть, он авторитетен целиком, даже пустой (`empty`/`one_sided`): legacy-строки по этой бумаге не подмешиваются, иначе вернулись бы фантомные уровни.
- Отсутствие любой из таблиц — warning и пустой источник; ошибка чтения существующей таблицы — ошибка импорта.
- `crossed` (bid ≥ ask) обрабатывается как раньше: bid/ask сохраняются, при `ask < bid` mid/spread = NULL.

Схема `bond_liquidity_daily` и витрина `v_bond_liquidity` не меняются; колонка источника котировки не добавляется (лог импорта показывает число бумаг из каждого источника).

## 3. План

1. `bonds/liquidity.go`: запрос `readLiquiditySnapshotsQuery`, общий сканер строк котировок, чистая функция `mergeLiquidityQuotes(primary, fallback)`; `readLiquidityQuotes` читает снимки, затем legacy и сливает.
2. Тесты: SQL-контракт запроса снимков, приоритет снимка (включая пустой) над legacy, fallback для бумаг без снимка.
3. Документация: `ARCHITECTURE.md` (§6.2 комментарий DDL, §6.3 `v_bond_liquidity`), `docs/IMPORTERS.md`, `origin` в `series_catalog`.
4. `make all`.

## 4. Вне объёма

- Отключение legacy-записи `transaq_quotes` в экспортёре — после того, как у таблицы не останется читателей (гранты `treasury-autopilot`).
- Колонка `quote_source` в `bond_liquidity_daily`.
