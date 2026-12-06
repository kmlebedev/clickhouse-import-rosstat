# Календарь купонов и амортизации MOEX: design

**Дата:** 2026-12-06. **Пункт:** [`ofz-market/1.4`](../../ROADMAP_OFZ_MARKET.md), issue [#379](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/379). **Роль:** `role:go`.
**Ветка:** `feat/ofz-market-1.4`. **Worktree:** `.worktrees/ofz-market-1.4`.

## 1. Проблема и место в роадмапе

`ofz-market/1.4` требует единый календарь купонов, амортизации, погашения и оферт для ОФЗ и ВДО. Сейчас полного графика нет: `transaq_securities_info` содержит только следующий купон, `ofz_issue_analytics` предполагает постоянный купон и не читает амортизацию/оферты. Без календаря нельзя честно считать доходность к погашению или оферте.

**Отклонение от буквы issue.** Issue называет источником `transaq_securities_info`. Фактически Transaq не отдаёт полный график, поэтому основным источником становится официальный MOEX ISS `bondization`; Transaq остаётся для сверки. Это записывается в протоколе приёмки, а не замалчивается.

## 2. Источник

MOEX ISS:

- снимок доски: `/iss/engines/stock/markets/bonds/boards/{TQCB,TQOB}/securities.json?iss.meta=off&iss.only=securities`;
- график выпуска: `/iss/securities/<secid>/bondization.json?iss.meta=off`, блоки `coupons`, `amortizations`, `offers`;
- классификация: `TYPE` из `/iss/securities/<secid>.json?iss.meta=off` (`corporate_bond`, `exchange_bond`, `ofz_bond`) — используется в PR2; в PR1 для TQCB достаточно `SECTYPE != 3`, TQOB — все выпуски.

Все запросы — `util.GetJSON` (национальный TLS, ротация UA, проверка статуса, дедлайн). Сеть — только внутри `Import()`, не в `init()`.

### 2.1. Отбор

- `STATUS = 'A'`;
- `MATDATE` парсится и не раньше даты расчёта; при `MATDATE=0000-00-00` бумага включается только если `BONDSUBTYPE` содержит «Бессроч»;
- TQCB: `SECTYPE != '3'` (суверенный/внешний долг); TQOB: все;
- валюта нормализуется: `FACEUNIT=SUR` → `RUB`, остальные как есть.

### 2.2. Кэш и инкремент

График выпуска меняется редко. У каждой строки есть `issue_hash` (sha256 от `secid`, `isin`, `board`, `currency`, `face_value`, `matdate`, `coupon_details`, `bond_type`, `bond_subtype`, `sectype`, `offer_date`, `put_option_date`, `call_option_date`, `buyback_date`). Перед загрузкой импортёр читает по `moex_bond_cashflows FINAL`:

- `argMax(issue_hash, updated_at)` и `max(updated_at)` по `secid`;
- если hash совпал и `updated_at` моложе 7 дней — график не перечитывается;
- иначе — полный `bondization` по этой бумаге. Если график вернулся пустым или без будущих дат — warn и счётчик `no_future`; пустой график для бумаги с погашением — ошибка этой бумаги, а не тихий успех.

Первый прогон — полный обход активной вселенной. Ошибка одной бумаги — `log.Warnf` и продолжение; если ни одна бумага не загружена — ошибка до батча. Конкурентность 4–8, повтор на 429/5xx с backoff.

## 3. Схема

Канонический DDL — `ARCHITECTURE.md` §6.2.

```sql
CREATE TABLE IF NOT EXISTS moex_bond_cashflows (
    secid LowCardinality(String),
    isin String,
    board LowCardinality(String),
    short_name String,
    sec_name String,
    instrument_type LowCardinality(String),
    currency LowCardinality(String),
    face_value Float64,
    kind LowCardinality(String),          -- coupon | amortization | maturity | put | call | offer
    cashflow_date Date,
    period_start Nullable(Date),          -- начало купонного периода
    amount Nullable(Float64),             -- в валюте выпуска
    amount_rub Nullable(Float64),         -- как отдал MOEX
    price Nullable(Float64),              -- цена оферты, % номинала
    offer_type LowCardinality(String),
    issue_hash String,
    source LowCardinality(String),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (secid, kind, cashflow_date, offer_type)
```

Правила:

- `coupons.value` — сумма купона в валюте; `value_rub` — рублёвая оценка MOEX;
- `amortizations.value` — сумма амортизации/погашения в валюте; `data_source=maturity` даёт `kind=maturity`;
- `offers` с валидной датой: `kind=put/call/offer`, `price` — цена оферты, `amount` пустой (остаток номинала считается в PR2);
- `amount`/`amount_rub`/`price` — `Nullable`, отсутствие не превращается в ноль;
- `source = 'moex_iss_bondization'`.

## 4. Витрина

`v_bond_cashflow_calendar`:

```sql
WITH latest AS (
    SELECT secid,
           argMax(issue_hash, updated_at) AS issue_hash,
           max(updated_at) AS latest_updated_at
    FROM moex_bond_cashflows FINAL
    GROUP BY secid
)
SELECT c.secid, c.isin, c.board, c.short_name, c.instrument_type, c.currency,
       c.kind, c.cashflow_date AS date, c.amount, c.amount_rub, c.price, c.offer_type,
       c.source, c.updated_at
FROM moex_bond_cashflows AS c FINAL
INNER JOIN latest AS l
    ON c.secid = l.secid
   AND c.issue_hash = l.issue_hash
   AND c.updated_at = l.latest_updated_at
```

Витрина фильтрует только последнюю загрузку графика: `max(updated_at)` и
`argMax(issue_hash, updated_at)` по `secid`. Одного хеша недостаточно: если
расписание изменилось, а метаданные выпуска — нет, `issue_hash` совпадёт, и
исчезнувшие даты остались бы видны после `ReplacingMergeTree`.
Комментарии таблицы и колонок — в `bonds/views.go`; `GRANT SELECT` — `sql/mcp_kimi_reader.sql`. Сырая `moex_bond_cashflows` агенту не выдаётся.

Каталог `series_catalog`:

- `coupon_amount` — сумма купона в валюте;
- `amortization_amount` — сумма амортизации/погашения;
- `offer_price` — цена оферты, % номинала;
- `face_value` — номинал выпуска на дату снимка.

## 5. Ошибки и идемпотентность

- DDL — до сети.
- Один `PrepareBatch` на прогон; `Append`/`Send` с проверкой; на ошибке — `Abort`.
- Повторный прогон при неизменных графиках — `Imported 0 rows`, `count()` не меняется.
- Пустой `bondization` — `warn`, не строка с нулём.
- Ошибка одной бумаги не роняет остальные; полный ноль — ошибка.
- `updated_at` — версия `ReplacingMergeTree`; повтор заменяет строки, а не плодит дубли.

## 6. Тесты

- Разбор `securities` и `bondization` на фикстурах реальных ответов MOEX (3–5 бумаг).
- HTTP-слой на `httptest`, без сети.
- DDL drift: обязательные колонки и ключ.
- Реестр: `moex_bond_cashflows` ровно один раз в `chimport.Stats`.
- Витрина: только `v_*`, без сырых таблиц.
- Dagu: шаг и `CLICKHOUSE_IMPORT_STAT` совпадают с `Name()`.
- Живая приёмка: 3–5 платежей вручную сверить с MOEX/брокером; повтор — no-op.

## 7. Не делать

- Не считать доходность в этом PR: это `ofz-market/1.11`.
- Не выдавать рекомендации.
- Не читать сырые `transaq_*` агенту.
- Не заводить отдельную таблицу под каждую доску.
