# SQL-калькулятор доходности облигаций и TOP-срезы: design

**Дата:** 2026-12-14. **Пункт:** `ofz-market/1.12`. **Роль:** `role:go`.
**Зависит от:** `ofz-market/1.11` (PR #636, merged 2026-12-06).

## 1. Задача

Единый слой аналитики ОФЗ, корпоративных облигаций и ВДО: фактическая доходность,
дюрация, риск-срезы, TOP внутри среза, калькулятор свободных средств. Расчёт доходности
переносится в ClickHouse SQL (26.10: `arrayFold`, `arrayMap`, `pow`, `dateDiff`); Go
загружает источники, исполняет SQL и пишет результат батчем. Grafana читает только `v_*`.

## 2. Источники и поток

- `v_bond_cashflow_calendar` — график купонов/амортизации/погашения/оферт;
- Transaq (`transaq_securities`, `transaq_candles`) — цена только из дневной истории
  (`period=5`, `argMax(close,date)`, последний завершённый день), валюта, `lotsize`;
  `transaq_trades`/`transaq_quotes` в цене не участвуют, `liquidity_status = daily`.
- `v_bond_liquidity` — оборот, сделки, давность, возраст котировки;
- `v_acra_ratings` — рейтинг ACRA (если таблица есть; пустая — `rating_status=missing`).

Поток:
`источники → SQL-расчёт (SELECT) → bond_yield_daily (Go PrepareBatch) → v_bond_yield →
v_bond_screen / v_bond_top / v_bond_calculator`.
`v_bond_screen` строится из `v_bond_yield`/`bond_yield_daily`, `v_bond_liquidity`,
`v_bond_cashflow_calendar`/снимка и `v_acra_ratings`; `v_vdo_issuer` — тонкий TQCB-фильтр
поверх `v_bond_screen`. Публикация экранных витрин и `v_vdo_issuer` — view-only шаг
`bond_screen_views` (пакет `views/`) после `acra_ratings`.

## 3. SQL-расчёт

- Потоки собираются в массивы по `secid`, сортировка `(date, kind)`; суммы/признаки
  отсутствия — отдельными массивами, чтобы `Nullable` не обнулял массив.
- `settle_date` — следующий будний день после `as_of` (МСК); праздники не моделируются.
- Эффективная доходность ACT/365: NPV по массивам, бисекция `arrayFold` по `range(60)`,
  скоупа `[-0.99, 1e9]`, `years_i` предвычислены; `isFinite`-проверки; `no_solution` при
  отсутствии корня.
- НКД — `coupon.amount × elapsed / period` из текущего периода MOEX; dirty price —
  `clean × face/100 + accrued`.
- YTM/YTP/YTC/YTW, `yield_to_put_or_maturity` (put, иначе погашение), Macaulay/modified
  duration к выбранному горизонту; put — опцион держателя, call — отдельный `ytc`;
  `ytw = min(ytm, ytc)`. Амортизация вычитается из остатка, оферта обрезает график и
  добавляет остаток × цену (по умолчанию 100, `offer_price_assumed`).
- Статусы: `ok`, `no_price`, `missing_schedule`, `unknown_coupon`, `missing_accrued`,
  `no_solution`, `unsupported_perpetual`; разрыв графика > 1.5 купонного периода —
  `missing_schedule`; неизвестный купон блокирует только свой горизонт.
- Цена: trade → quote(mid, пересечённый стакан пропускается) → candle; исполнительная
  `buy_*` — второй проход на `ask`, иначе `clean_price` с `buy_price_source`.
- Risk flags/level — те же эвристики; кредитный рейтинг не является risk-level.
- Цепочка CTE линейна: каждая CTE читается ровно один раз. ClickHouse подставляет
  CTE при каждом упоминании, поэтому горизонты (погашение/put/call) и сценарии
  (clean/ask) считаются массивами внутри строки, а не `UNION ALL` + обратный `JOIN`;
  бисекция идёт только по валидным сценариям. На живых данных staging (26.11) расчёт —
  ~1 с против 17 с у ветвящейся версии (на 26.2 она не укладывалась в 300 с).

## 4. Снимок и витрины

`bond_yield_daily` дополняется: `settle_date`, `lot_size Nullable(UInt32)`, `buy_*`,
`coupon_due_1d/7d/30d`, `principal_due_1d/7d/30d`, `fits_horizon_1d/7d/30d`,
`next_coupon_date`, `days_to_next_coupon`. Миграции `ADD COLUMN IF NOT EXISTS`.

`v_bond_screen`: одна строка на выпуск на глобальном `as_of = max(date)`; бакеты
`credit_bucket` (ОФЗ / AAA–AA / A–BBB / BB и ниже / без рейтинга), `duration_bucket`
(<1, 1–3, 3–5, >5 лет, н/д) с `duration_basis`, `term_bucket` (≤30, 31–90, 91–365, >365
дней), `structure_bucket`, `quality_bucket`, `is_screenable`, `is_clean_structure`,
`spread_to_curve_pp` к КБД ЦБ.
`v_bond_top`: `row_number()` внутри `(credit_bucket, duration_bucket)` по
`buy_yield_to_put_or_maturity DESC, turnover DESC, trade_count DESC, secid`, только
`is_screenable`.
`v_bond_calculator`: RUB, стоимость лота с НКД, горизонтные события, `lots_affordable` и
`cash_left`; купоны в окне — события с `coupon_entitlement_status='record_date_not_collected'`,
не гарантированный доход.

## 5. Дашборд `bond-calculator`

Панели: покрытие/свежесть; матрица риск × дюрация; scatter доходность vs дюрация; TOP-N
среза с бюджетом; «деньги на 1/7/30 дней»; контекст ставок. Переменные `$budget`,
`$horizon`, фильтры срезов; fallback — фиксированные бюджетные колонки. Никаких
рекомендаций «покупай/продавай».

## 6. Проверка

Parity SQL против golden-фикстур Go-движка (допуск |Δ| доходности ≤ 1e-6 п.п., дюрации
≤ 1e-9), env-гейт без требования ClickHouse в CI; `make all`, `make docs-check`,
`make grafana-validate`, `make grafana-build`, `make mcp-check`; локально без Transaq-цен
TOP пуст и показывает `no_price`/coverage — ожидаемо.

## 7. Не делать

- Не выдавать инвестиционные рекомендации и сигналы.
- Не смешивать FX с рублёвым бюджетом и не прогнозировать курс.
- Не считать купоны в окне гарантированным доходом без даты фиксации.
- Не подменять отсутствующий рейтинг оценкой риска.
