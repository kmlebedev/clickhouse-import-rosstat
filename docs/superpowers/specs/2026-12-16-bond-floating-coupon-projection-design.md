# Расчётный купон флоатеров по траектории ключевой ставки: design

**Дата:** 2026-12-16. **Пункт:** `ofz-market/1.14`. **Роль:** `role:go`.
**Зависит от:** `ofz-market/1.12` (PR #643, merged), `ofz-market/1.13` (PR #653, merged).

## 1. Задача

На дашборде `bond-calculator` длинные ОФЗ-ПК (290xx) и большинство корпоративных
флоатеров не видны или видны с плоской проекцией купона MOEX:

- у 19 из 23 ОФЗ-флоатеров `calculation_status = unknown_coupon`;
- у части выпусков MOEX заполняет будущие купоны плоской проекцией по текущей ставке
  (`floating_coupon_assumed`), и `is_clean_structure` исключает их из экрана;
- в `v_bond_screen` 637 флоатеров (614 корпоративных + 23 ОФЗ), у 607 будущие купоны
  без суммы, у 608 есть история известных купонов для калибровки.

Нужно для флоатеров самим считать будущие купоны по ключевой ставке: текущая ставка
известна минимум до следующего заседания ЦБ, а среднесрочный прогноз ЦБ уже лежит в
базе (`v_cbr_mt_forecast`). Заменить `unknown_coupon` и плоскую проекцию MOEX
расчётным купоном, не трогая фактические известные купоны.

## 2. Источники

| Источник | Что берём |
|---|---|
| `v_bond_cashflow_calendar` | купоны (дата, `period_start`, `amount`), амортизации, текущий `face_value`, `coupon_type`, `coupon_details` (после п.3) |
| `v_cbr_macro` | дневные `cbr_key_rate` и `cbr_ruania_ruo` |
| `v_cbr_mt_forecast` | `indicator='key_rate_avg'`: год, `lo`/`hi`, `release_date`, `meeting_date` |
| `v_events_calendar` | даты заседаний ЦБ: `category='cbr'`, title про заседание по ключевой ставке, `event_date > date` |
| снимок доски MOEX | `COUPON_DETAILS` (база купона), `COUPONPERCENT` (текущая ставка — fallback при отсутствии истории) |

Прогноз ЦБ — только винтаж, доступный на дату расчёта: `release_date <= date`.
Никаких данных из будущего (key rate/RUONIA/события — тоже `date <= date`).

## 3. Метаданные формулы купона MOEX

- `moex_bond_cashflows`: новые `coupon_details LowCardinality(String)`,
  `coupon_percent Nullable(Float64)`; идемпотентные `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ... AFTER`,
  порядок колонок = DDL и порядок `Append`.
- `parseBoardSecurities` уже читает `COUPON_DETAILS`; добавляет чтение `COUPONPERCENT`
  (число или NULL). `cashflowParserVersion = "7"` — разовый перезапрос bondization
  (~3000 выпусков), как в 1.11/1.13; `issueHash` меняется.
- `v_bond_cashflow_calendar` отдаёт `coupon_details`, `coupon_percent` с комментариями.

Базовый индекс по `coupon_details`:

| `coupon_details` | `base_index` |
|---|---|
| «Ключевая ставка» | `key_rate` |
| «Ставка RUONIA», «Срочная ставка RUONIA …», «Индекс RUONIA» | `ruonia` |
| «ИПЦ» | не рассчитывается (`unsupported_base`) |
| пусто или иная подпись без «ИПЦ»/«ключев»/«RUONIA» | эмпирический выбор `key_rate`/`ruonia` по истории и порогу ошибки; иначе `unsupported_base` |

## 4. Алгоритм прогноза

### 4.1 Траектория ключевой ставки

1. Факт: дневной `cbr_key_rate` до `date` включительно (последнее значение на день,
   forward-fill на календарные дни).
2. После `date` до следующего заседания ЦБ (`v_events_calendar`, `event_date > date`
   включительно до даты заседания) — текущая ключевая ставка.
3. После ближайшего заседания — кусочно-линейная интерполяция через якоря `1 июля`
   каждого будущего года `y > year(date)` из последнего выпуска `v_cbr_mt_forecast`
   с `release_date <= date` (максимум `release_date`; при равенстве — максимум
   `meeting_date`), значение = `(lo + hi) / 2` для `indicator='key_rate_avg'`.
   После последнего прогнозного года — константа.
4. Если выпуска прогноза на `date` нет или нет строк `key_rate_avg` — статус
   `no_forecast`, проекции не строятся (старое поведение `bond_yield` сохраняется).

RUONIA-траектория: факт `cbr_ruania_ruo` до `date`, далее траектория ключевой ставки
+ медианный спред RUONIA−ключ за последние 60 торговых дней (≤ `date`).

### 4.2 Калибровка по выпуску

По известным прошлым купонам (`kind='coupon'`, `amount > 0`, `period_start` заполнен,
дата ≤ `date`; до 8 последних периодов):

- ставка купона периода = `amount / face_at_period_start * 365 / period_days * 100`;
- `face_at_period_start` восстанавливается из текущего `face_value` и амортизаций:
  для прошлого периода `face = face_value + Σ амортизаций с date в (period_start, date]`;
  для будущего — `face_value − Σ амортизаций с date в (date, period_start]` (амортизация
  в дату начала уже уменьшает номинал; амортизация в дату конца купона — нет);
- средний индекс периода — среднее по календарным дням `[period_start, period_end)`
  (последнее значение на день; будущие дни — траектория);
- кандидаты: `base` из `coupon_details` (или оба при пустом), `lag_mode`:
  `same` — средний индекс текущего периода, `previous` — предыдущего известного периода;
- для каждого кандидата `spread_i = coupon_rate_i − index_avg_i`;
  `spread_pp` = медиана, `fit_error_pp` = медиана `|spread_i − median|`;
- выбирается кандидат с минимальным `fit_error_pp`; при ≥2 периодах — выбор модели,
  при 1 периоде — `same` и спред по нему (`history_periods=1`); при 0 периодов —
  fallback по `coupon_percent` (`spread = coupon_percent − index_avg` последнего/
  текущего периода), если `coupon_percent` есть, иначе `insufficient_history`;
- `fit_error_pp` выше порога (калибруется backtest'ом, ориентир 0.5–0.75 п.п.) →
  `high_error` (без подмены купона); неположительная расчётная ставка/сумма
  (`rate <= 0` / `amount <= 0`, например при аномальном однопериодном спреде) тоже
  даёт `high_error`, а в SQL-джойн идут только `projected_amount > 0`.

### 4.3 Прогноз и формула

Для будущих купонных дат `coupon_date > date`:

- проекция строится, если `amount IS NULL` **или** `period_start >= date`
  (плоская проекция MOEX); известный купон с уже начавшимся периодом и заполненной
  суммой не перезаписывается;
- `index_avg_pct` — средний индекс выбранного окна (`same`/`previous`), с учётом
  фактических дней до `date` и траектории после;
- `projected_rate_pct = index_avg_pct + spread_pp`;
- `projected_amount = face_at_period_start * projected_rate_pct / 100 * period_days / 365`;
- запись пишется в таблицу для всех будущих купонов флоатеров с `status='ok'` и для
  причин пропуска (`unsupported_base`, `insufficient_history`, `high_error`, `no_forecast`)
  с пустыми ставкой/суммой; в расчёт `bond_yield` идут только `status='ok'`.

Backtest (hold-out последнего известного купона у флоатеров с историей): приёмка —
медиана ошибки ставки ≤ 0.25 п.п.; контрольные 29023/29024/29010 — ≤ 0.1 п.п.

## 5. Схема и витрина

Таблица `bond_coupon_projection`:

```sql
CREATE TABLE IF NOT EXISTS bond_coupon_projection (
    date Date,
    secid LowCardinality(String),
    cashflow_date Date,
    period_start Nullable(Date),
    period_end Date,
    face_value Float64,
    base_index LowCardinality(String),
    lag_mode LowCardinality(String),
    spread_pp Nullable(Float64),
    index_avg_pct Nullable(Float64),
    projected_rate_pct Nullable(Float64),
    projected_amount Nullable(Float64),
    history_periods UInt8,
    fit_error_pp Nullable(Float64),
    status LowCardinality(String),
    method LowCardinality(String),
    forecast_release_date Nullable(Date),
    current_key_rate Nullable(Float64),
    next_meeting_date Nullable(Date),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (date, secid, cashflow_date)
```

`date` — дата расчёта (снимка), не дата купона. Импортёр `bond_coupon_projection`
(`Name() = bond_coupon_projection`, пакет `bonds`) пишет снимок за текущую дату
батчем; повторный прогон в тот же день идемпотентен. Витрина
`v_bond_coupon_projection` — последний снимок (глобальный `max(date)`), с комментариями
таблицы и всех колонок. Каталог `series_catalog`: `projected_amount`,
`projected_rate_pct`, `spread_pp`, `fit_error_pp` (source = `bond_coupon_projection`).

Дописать `v_bond_cashflow_calendar` двумя колонками и комментариями.

## 6. Интеграция в расчёт доходности

- `bonds/yield_sql.go`: в `cf` добавить CTE `coupon_projection` (при отсутствии таблицы —
  пустая, как `SECMETA_CTE`/`CANDLES_CTE`): `status='ok'` и `date = calc_date`.
  Для купона с совпадающим `(secid, cashflow_date)` заменить `amount` на
  `projected_amount`, `amount_is_null = 0`; собрать `estimated_coupon_dates` из
  проекций (для флага).
- Risk flags: новый `floating_coupon_projected` — medium; ставится, если в горизонт
  выбранной доходности попал хотя бы один расчётный купон. `floating_coupon_assumed`
  остаётся для плоской проекции MOEX там, где нашей проекции нет.
- `calculation_status`: `unknown_coupon` уходит у флоатеров с `status='ok'` (все потоки
  стали известны); у ИПЦ/без истории остаётся.
- `views/bond_screen_views.go`: `is_clean_structure` по-прежнему исключает
  `floating_coupon_assumed`/`indexed_nominal`/`offer_price_assumed`, но не
  `floating_coupon_projected`; `structure_bucket='floating'`, `quality_bucket`
  `medium_flags`, `is_screenable` проходит. Длинные ОФЗ-ПК и корпоративные флоатеры
  становятся видны в `v_bond_screen`/`v_bond_calculator`.
- Комментарии колонок `risk_flags`/`calculation_status`/`coupon_type` обновить;
  в `grafana/bond_calculator.go` — описание про расчётный купон; перегенерировать
  `dashboard/bond-calculator.json`.

## 7. Поток

```text
MOEX board snapshot (coupon_details, coupon_percent) + bondization
  → moex_bond_cashflows → v_bond_cashflow_calendar
v_cbr_macro (key rate, RUONIA) + v_cbr_mt_forecast + v_events_calendar
  → bond_coupon_projection (Go, батч) → v_bond_coupon_projection
  → bond_yield (SQL: подмена будущих купонов, флаг floating_coupon_projected)
  → bond_yield_daily → v_bond_yield → v_bond_screen/v_bond_calculator → дашборд
```

Порядок в `dagu/bonds.yaml`: `moex_bond_cashflows` → `bond_coupon_projection` →
`bond_yield` → `bond_liquidity`.

## 8. Ограничения и границы

- Не подменять ИПЦ-флоатеры и «Индекс RUONIA»/«Срочная ставка RUONIA» без
  подтверждённой базы: для «ИПЦ» — `unsupported_base`; для RUONIA-производных база
  `ruonia` с эмпирической ошибкой и порогом.
- Не переписывать известные прошлые и уже начавшиеся купоны.
- Прогноз ЦБ — годовые средние, поэтому траектория между годами — линейная
  интерполяция через середину диапазона; это оценка, не рекомендация.
- Не менять Go-оракул `bonds/yield_calc.go` (заморожен для parity-фикстур).

## 9. Критерии приёмки

- `make import STAT=moex_bond_cashflows` заполняет `coupon_details`/`coupon_percent`
  у флоатеров; повторный прогон — no-op по кэшу.
- `make import STAT=bond_coupon_projection` строит проекции; 29023/29024/29010 —
  `ok` с расхождением ≤ 0.1 п.п. с последним известным купоном; ИПЦ —
  `unsupported_base`; backtest медиана ≤ 0.25 п.п.
- `make import STAT=bond_yield` снимает `unknown_coupon` у флоатеров с `ok`, ставит
  `floating_coupon_projected`; повтор идемпотентен.
- В `v_bond_screen` флоатеры с `is_screenable=1`, `is_clean_structure=1`,
  `structure_bucket='floating'`, включая длинные ОФЗ-ПК > 7 лет.
- `v_bond_coupon_projection`: грант `kimi_reader`, комментарии, каталог, `make mcp-check`.
- `make all`, `make docs-check`; синхронизированы `ARCHITECTURE.md`, `IMPORTERS.md`,
  `README.md`.
- В PR — протокол живой приёмки и ревью второй моделью (`qwen3.8-flash`).
