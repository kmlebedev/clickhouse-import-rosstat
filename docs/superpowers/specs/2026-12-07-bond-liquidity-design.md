# Микроструктура рынка ОФЗ/ВДО: `v_bond_liquidity` — design

**Дата:** 2026-12-07. **Пункт:** `ofz-market/1.3`. **Роль:** `role:go`.
**Ветка:** `feat/ofz-market-1.3`. **Worktree:** `.worktrees/ofz-market-1.3`.
**Issue:** [#378](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/378).

## 1. Задача

Дать дневную витрину ликвидности и исполнения по облигациям MOEX: bid/ask, спред, оборот, число и размер сделок, давность последней сделки и котировки. Срез — режим торгов и тип инструмента (ОФЗ `TQOB`, корпоративные `TQCB`). Точная вселенная ВДО (рейтинг, эмитент, дефолты) — отдельный research-first пункт `ofz-market/1.2`; здесь TQCB не выдаётся за ВДО и не фильтруется по догадке.

## 2. Источники

Все — таблицы внешнего сервиса `transaq-clickhouse-exporter`; сетевых вызовов и парсинга файлов нет.

- `transaq_securities` — вселенная: `seccode`, `board`, `sectype='BOND'`, `lotsize`, `currency` (валюта номинала). `currencyid` не используется: это валюта расчётов, у FX-бумаг RUB.
- `transaq_securities_info` — `facevalue` на текущую дату; нужен для перевода `price × quantity` в валютный оборот.
- `transaq_trades` — сделки за дату расчёта (МСК) и последняя сделка в окне 90 дней: число, `sum(price × quantity)`, `max(price × quantity)`, `argMax(price, time)`, `max(time)`.
- `transaq_quotes` — лучший bid (`maxIf(price, buy > 0)`) и ask (`minIf(price, Sell > 0)`) из последнего состояния уровней за последние 7 дней, `max(time)`. Окно 7 дней, а не 1: иначе после выходных/праздников котировки пропадали бы, а `quote_age_sec` не показывал бы возраст.

Пустые `transaq_trades`/`transaq_quotes` — штатное состояние вне сессии/без подписки: витрина публикует вселенную с `trade_count=0` и NULL-метриками, а не падает. Отсутствие таблицы — warning и пустой источник; ошибка чтения существующей таблицы — ошибка импорта (правило 6 AGENTS.md).

## 3. Поток

`transaq_securities` + `transaq_securities_info` + `transaq_trades` + `transaq_quotes`
→ импортёр `bond_liquidity`
→ `bond_liquidity_daily` (`ReplacingMergeTree(updated_at)`, ключ `(date, sec_code, board)`)
→ `v_bond_liquidity`.

## 4. Метрики

- `date` — дата расчёта (МСК).
- `sec_code`, `board`, `instrument_type` (`ofz_bond` для TQOB, `corporate_bond` для TQCB), `currency` — валюта номинала.
- `bid`, `ask`, `mid`, `spread_bp` — в % номинала; `mid=(bid+ask)/2`, `spread_bp=(ask−bid)/mid×10000`; NULL, если нет двусторонней котировки или стакан пересечён (`ask < bid`): bid/ask сохраняются для диагностики, mid/spread не считаются.
- `turnover` — `Σ price × quantity × facevalue / 100 × lotsize` за `date`, в валюте выпуска; NULL, если есть сделки, но неизвестен номинал.
- `trade_count` — число сделок за `date` (после `FINAL`-дедупликации ключа сделки).
- `avg_trade_size = turnover / trade_count`; `max_trade_size` — максимальная сделка дня в валюте выпуска; NULL без номинала/сделок.
- `last_price`, `last_trade_time` — последняя сделка в окне 90 дней; `days_since_last_trade` — дней от неё до `date`; NULL, если сделок в окне нет.
- `quote_time`, `quote_age_sec` — время последней котировки (окно 7 дней) и её возраст на момент расчёта; NULL без котировки.
- `updated_at` — версия строки (МСК).

Цены — в % номинала, как в Transaq. Для FX-бумаг `turnover`/`avg_trade_size`/`max_trade_size` — в валюте выпуска, без пересчёта в рубли и без прогноза курса.

## 5. Схема

`bond_liquidity_daily` (`ReplacingMergeTree(updated_at)`, `ORDER BY (date, sec_code, board)`):

`date`, `sec_code`, `board`, `instrument_type`, `currency`, `bid`, `ask`, `mid`, `spread_bp`, `turnover`, `trade_count`, `avg_trade_size`, `max_trade_size`, `last_price`, `last_trade_time`, `days_since_last_trade`, `quote_time`, `quote_age_sec`, `updated_at`.

Витрина `v_bond_liquidity` — последняя `date` по каждому `(sec_code, board)`, все TQCB/TQOB; комментарии таблицы и колонок; `GRANT SELECT` в `sql/mcp_kimi_reader.sql`; сырая `bond_liquidity_daily` и `transaq_*` агенту не выдаются.

## 6. Каталог и расписание

`series_catalog` (source `bond_liquidity_daily`, frequency `D`): `bid`, `ask`, `mid`, `spread_bp`, `turnover`, `trade_count`, `avg_trade_size`, `max_trade_size`, `last_price`, `days_since_last_trade`, `quote_age_sec`.

`dagu/bonds.yaml` — третий шаг `bond_liquidity` после `moex_bond_cashflows` и `bond_yield` (расписание 20:17 МСК). Шаг не зависит от графика/доходности, но стоит в хвосте цепочки.

## 7. Ограничения

- TQCB corporate — не точная вселенная ВДО; рейтинг/эмитент/дефолты появятся в `ofz-market/1.2`, здесь `instrument_type` и `board` — честный срез, без подмены.
- Нет торговых сигналов, рекомендаций и оценки «покупать/не покупать».
- Локальная лента Transaq может быть пуста: `trade_count=0`, bid/ask NULL — ожидаемо; живые метрики — staging/owner-assisted.
- `quote_age_sec` — возраст на момент импорта, не на момент чтения витрины.

## 8. Приёмка

- Unit: DDL, реестр/имя, SQL витрины, каталог, DAG, расчёт оборота/среднего/максимума/спреда/давности.
- `make all`, `make docs-check`, `dagu validate dagu/bonds.yaml`.
- `make import STAT=bond_liquidity`: число строк, крайние даты, повтор идемпотентен; при пустых trades/quotes — 0/NULL без ошибки.
- `make mcp-check`: `v_bond_liquidity` читается, покрытие, каталог, сырая таблица закрыта; grant `kimi_reader`.
- Живые bid/ask/оборот — staging/owner-assisted; локально фиксируется отсутствие сделок/котировок.
