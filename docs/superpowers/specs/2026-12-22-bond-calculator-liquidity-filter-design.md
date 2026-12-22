# Ликвидность под бюджет в `bond-calculator` и выбор доходности: design

**Дата:** 2026-12-22. **Пункт:** `ofz-market/1.17`. **Роль:** `role:go`.
**Issue:** [#664](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/664).
**Зависит от:** `ofz-market/1.12` (PR #643), `ofz-market/1.13` (PR #653) — merged.

## 1. Задача

В дашборде `bond-calculator` есть фильтр «Свободные средства, ₽» (`$budget`). Нужно,
чтобы кандидаты на покупку (панель TOP-N и график «Доходность vs дюрация») проходили
проверку ликвидности: среднедневной объём торгов за последнюю неделю не меньше 10%
свободных средств. Дополнительно нужны переменные «сколько бумаг выводить в TOP-N» и
«по какой доходности сортировать» (в том числе YTM к погашению с реинвестированием
купонов, текущая купонная доходность и др.).

## 2. Источник метрики

Используются уже собираемые дневные свечи `transaq_candles` (`period =
BOND_DAILY_CANDLE_PERIOD`, дефолт 5), которые `bond_yield` уже читает для дневной цены.
Никаких новых источников и детального сбора по `transaq_trades` нет.

В свечах OHLCV есть только общий `volume` (лоты), стороны сделки нет — это принятое
упрощение: метрика является прокси ликвидности (общий объём торгов), а не отдельным
объёмом продаж. Формула:

```
avg_daily_turnover_7d = Σ(close × volume × face_value / 100 × lot_size) / 7
```

по свечам за 7 завершённых календарных дней до `date` расчёта (`date >= calc_date −
7 дней AND date < calc_date`). `volume` — лоты; `face_value` и `lot_size` — из текущего
снимка. Дни без свечи дают 0; нет ни одной свечи, номинала или лота → NULL. Оценка по
`close` (последняя сделка дня, не WAP), в валюте выпуска.

## 3. Поток

`transaq_candles` → `bond_yield` SQL (`bonds/yield_sql.go`) → `bond_yield_daily`
(новая колонка `avg_daily_turnover_7d Nullable(Float64)`) → `v_bond_yield` →
`v_bond_screen` → `v_bond_calculator` → панели дашборда.

В `v_bond_calculator` также добавляется `current_yield` (уже есть в `v_bond_screen`).

## 4. Дашборд

- Переменные:
  - `top_n` — textbox «Сколько бумаг в TOP-N», default `20`; `LIMIT
    if(toUInt32OrZero('${top_n}') > 0, toUInt32OrZero('${top_n}'), 20)`.
  - `yield_metric` — custom «Сортировка по доходности»: «К горизонту (put/погашение)» →
    `buy_yield_to_put_or_maturity` (default), «YTM к погашению (с реинвестированием
    купонов)» → `buy_ytm`, «YTP к put-оферте» → `buy_ytp`, «YTW (min YTM/YTC)» →
    `buy_ytw`, «Текущая купонная доходность» → `current_yield`. Произвольный ввод
    отключён; подставляется только значение из фиксированного списка.
- Единый фильтр для RUB-строк в TOP-N и scatter:
  `cost_total_per_lot <= $budget` и `coalesce(avg_daily_turnover_7d, 0) >= $budget * 0.10`.
  Для FX условия бюджета/ликвидности не применяются (метрика в валюте выпуска).
- TOP-N: `ORDER BY ${yield_metric} DESC NULLS LAST, turnover DESC, trade_count DESC,
  secid`, `AND ${yield_metric} IS NOT NULL`; колонки оборота, порога, YTM, YTP и текущей
  купонной доходности.
- «Доходность vs дюрация» читает `v_bond_calculator`, ось Y — `${yield_metric}`, тот же
  фильтр бюджета и ликвидности; оборот добавлен в tooltip.

## 5. Проверка

Юнит-тесты SQL-контракта `bond_yield`, DDL/миграции, каталога (18 рядов), витрин и
панелей (11 переменных, фильтр в TOP-N и scatter, `LIMIT` от `top_n`, сортировка от
`yield_metric`); `make all`, `make docs-check`, `make grafana-build`,
`make grafana-validate`, `make mcp-check`; живая проверка `bond_yield` → `bond_screen_views`
и сверка `avg_daily_turnover_7d` с `transaq_candles` на staging/owner-assisted.

## 6. Не делать

- Не добавлять новый сбор по `transaq_trades` и не считать сторону buy/sell по свечам.
- Не выдавать аналитику за рекомендацию; не смешивать FX с рублёвым бюджетом.
- Не менять расчёт доходности и дюрации в этом пункте.
