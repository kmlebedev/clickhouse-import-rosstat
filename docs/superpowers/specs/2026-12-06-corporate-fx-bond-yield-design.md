# Фактическая доходность облигаций: Transaq + MOEX cashflow — design

**Дата:** 2026-12-06. **Пункт:** `ofz-market/1.11`. **Роль:** `role:go`.
**Ветка:** `feat/ofz-market-1.11`. **Worktree:** `.worktrees/ofz-market-1.11`.

## 1. Задача

Дать фактическую доходность по облигациям и ОФЗ и топ валютных корпоративных бумаг MOEX. Источник цен и текущего состояния — Transaq (`txmlconnector-native` → `transaq-clickhouse-exporter`); полный график купонов/амортизации/оферт — MOEX `bondization`, потому что Transaq отдаёт только следующий купон. Это явный гибрид, а не «MOEX вместо всего».

## 2. Почему гибрид

Проверка 2026-12-06:

- `transaq_securities_info` — 4 074 строки; в native-пути есть `coupon_date`, `coupon_value`, `coupon_period`, `mat_date`, `facevalue`, но нет полного графика, амортизации и цепочки оферт.
- `accruedint`, `buyback*`, `put_call` в native-пути нулевые/не восстановлены.
- `transaq_securities` после PR [transaq-clickhouse-exporter#20](https://github.com/kmlebedev/transaq-clickhouse-exporter/pull/20) хранит `currency` (валюта номинала) и `currencyid` (валюта расчётов); в локальной БД колонки уже созданы, но заполнятся следующим сеансом экспортёра. Для валюты номинала используется только `currency`: `currencyid` у FX-бумаг приходит как RUB.
- `transaq_trades`/`transaq_quotes` локально пусты (нет рыночной подписки); на staging/рабочем контуре они должны быть непустыми.

Отсюда: Transaq — вселенная, цена, bid/ask, валюта и текущий купон; MOEX `bondization` — статический график. Если Transaq-цены нет, бумага получает `no_price`, а не выдуманную цену.

## 3. Поток

`moex_bond_cashflows` (PR #634) → `bond_yield` (этот пункт) → `v_bond_yield` / `v_corporate_fx_bond_yield` / `v_corporate_fx_bond_top`.

`bond_yield` читает:

- `v_bond_cashflow_calendar` — график, `face_value`, `currency`, `board`, `instrument_type`, `maturity`/`amortization`/`put`/`call`/`coupon`;
- `transaq_securities` — `currency` (валюта номинала), `shortname`, `lotsize`; `currency` приоритетнее MOEX-валюты, пустая — fallback на cashflow; `currencyid` — валюта расчётов режима (у FX-бумаг RUB) и для валюты номинала не используется;
- `transaq_trades` — последняя сделка (`argMax(price, time)`), число сделок за день;
- `transaq_quotes` — лучший bid/ask по уровням (`maxIf(price, buy > 0)`, `minIf(price, Sell > 0)`), если сделки нет;
- `transaq_candles` — последний дневной close как последний fallback;
- `transaq_securities_info` — текущий купон/погашение/номинал для контроля и `no_price`-диагностики; НКД считается из MOEX-графика, а не из нулевого Transaq `accruedint`.

## 4. Расчёт

- Settlement — дата запуска (МСК), `Date`.
- Clean price — `transaq_trades.last` → `transaq_quotes` mid → `transaq_candles.close`; `price_source` фиксируется.
- НКД в валюте — из текущего купонного периода MOEX: `coupon.amount × elapsed / period`; `period_start` и следующая `coupon.date`.
- Dirty price — `clean_price × face_value / 100 + accrued`.
- Купоны/амортизация/погашение — будущие строки графика. Если для будущего купона `amount IS NULL` — `unknown_coupon`, число не считается.
- `bondization.json` запрашивается с `limit=unlimited`: без него ISS отдаёт не больше 20 строк на блок, и у длинных выпусков пропадает хвост купонов/амортизаций (именно это давало большую часть заниженных 1–4% и `missing_schedule`; у ОФЗ 26235 терялся последний купон, и проверка разрыва этого не ловила). `cashflowParserVersion = "3"` перезапрашивает графики.
- Доходность и НКД считаются на дату расчётов T+1 (следующий будний день, как `SETTLEDATE` MOEX); `date` строки — дата расчёта. Сверка с `YIELDATPREVWAPRICE` на 138 бумагах: медиана |Δ| 0,005 п.п. против 0,024 п.п. при T+0.
- `ytw` — минимум YTM/YTC: put — опцион держателя. `duration` — к горизонту `yield_to_put_or_maturity`.
- `coupon_type` (`fixed`/`floating`/`indexed`) классифицируется по `BONDTYPE`/`COUPON_DETAILS` снимка доски и пишется в `moex_bond_cashflows` и `bond_yield_daily` (ALTER ADD COLUMN IF NOT EXISTS ... AFTER currency, `cashflowParserVersion = "4"`). Флоатер, у которого в горизонт выбранной доходности попало больше одного известного будущего купона (проекция MOEX, ОФЗ-ПК), получает `floating_coupon_assumed`; линкер — `indexed_nominal`. Оба флага — risk `medium`, статус `ok` не меняется.
- График считается полным, только если между будущими купонами и от последнего купона до ближайшего погашения/амортизации нет разрыва больше 1.5 купонных периодов; иначе `missing_schedule`, число не считается. MOEX bondization для части флоатеров публикует только известные купоны: без этой проверки YTM молча считался бы по неполному графику (например, 1–4% вместо 9–11%).
- Неизвестный купон (`amount IS NULL`) блокирует только доходность к горизонту, в который он попадает. Если купоны известны до put, а дальше неизвестны, YTP считается по графику до оферты, YTM остаётся NULL, статус `ok`; обратное — тоже ошибка, а не повод выдумывать сумму.
- Контрольная сверка 2026-12-06: `RU000A1056U0` с полным графиком — наш YTM 8.049% против MOEX `YIELDATPREVWAPRICE` 7.99% (расхождение 0.06 п.п.); `RU000A10BGH8`, `RU000A10BRM5`, `RU000A10DBZ7`, `RU000A10EAM5` с обрывом купонов — `missing_schedule`, а не выдуманный YTM.
- Put: ближайшая будущая `put`-оферта; потоки обрезаются датой оферты, добавляется остаток номинала × цена оферты (по умолчанию 100, флаг `offer_price_assumed`). Call — отдельный `ytc`; в рейтинг по умолчанию не идёт.
- `yield_to_put_or_maturity` — к ближайшей put, иначе к погашению; `ytm`, `ytp`, `ytc`, `ytw` — отдельно.
- Effective yield — ACT/365, бисекция; `current_yield` — текущий купон, аннуализированный к clean price.
- Дюрация — Macaulay/modified по тем же потокам.
- `calculation_status`: `ok`, `no_price`, `missing_schedule`, `unknown_coupon`, `missing_accrued`, `no_solution`, `unsupported_perpetual`.
- `risk_flags`: `high_yield_gt_40`, `very_high_yield_gt_80`, `no_bid`, `no_trades`, `low_turnover`, `wide_spread`, `list_level_3` (если появится), `price_stale`, `put_within_90d`, `amortizing`, `foreign_sovereign_issuer`, `supranational_issuer`, `rating_missing`, `yield_outlier`, `calc_mismatch`, `offer_price_assumed`, `floating_coupon_assumed`, `indexed_nominal`.
- `risk_level`: `high` при `very_high_yield`/`no_bid`/`price_stale`/`yield_outlier`; `medium` при `high_yield`/`wide_spread`/`low_turnover`/`no_trades`; иначе `low`.
- `list_level_3`, `foreign_sovereign_issuer`, `supranational_issuer`, `rating_missing`, `calc_mismatch` в этом пункте не выставляются: нет источника уровня листинга/эмитента/рейтинга и сверки с MOEX effective; поля появятся вместе с таким источником, а не по догадке.
- Кредитный рейтинг не импортируется; в описании витрины — «аналитическая сортировка, не рекомендация».

## 5. Схема

`bond_yield_daily` (`ReplacingMergeTree(updated_at)`, ключ `(date, secid)`): `date`, `secid`, `isin`, `board`, `short_name`, `instrument_type`, `currency`, `coupon_type`, `face_value`, `maturity_date`, `put_date`, `call_date`, `yield_date`, `yield_date_type`, `clean_price`, `price_source`, `price_time`, `accrued_interest`, `dirty_price`, `coupon_rate`, `current_yield`, `ytm`, `ytp`, `ytc`, `ytw`, `yield_to_put_or_maturity`, `duration`, `modified_duration`, `cashflow_count`, `bid`, `ask`, `spread_bp`, `trade_count`, `last_trade_time`, `liquidity_status`, `risk_flags`, `risk_level`, `calculation_status`, `updated_at`.

Витрины:

- `v_bond_yield` — последняя дата по каждому `secid`, все TQCB/TQOB;
- `v_corporate_fx_bond_yield` — активные бумаги: `board='TQCB'`, `currency NOT IN ('', 'RUB')`, `instrument_type='corporate_bond'`, `maturity_date IS NULL OR maturity_date > today()`;
- `v_corporate_fx_bond_top` — те же активные бумаги, `calculation_status='ok'`, `liquidity_status IN ('traded','quoted')`, `rank` по `yield_to_put_or_maturity DESC`, tie `trade_count DESC`.

`GRANT SELECT` на три витрины; сырые `transaq_*` и `bond_yield_daily` агенту не выдаются.

## 6. Приёмка

- Unit: effective yield на известных потоках, put truncation, amortization, FX accrued, missing coupon, no_price, top ranking.
- Live: `make import STAT=bond_yield` на контуре с Transaq-подпиской; число `ok`/`no_price`/`unknown_coupon`, 5 сверок с MOEX effective; top-20 FX; `make mcp-check`.
- Локальная БД без `transaq_trades`/`transaq_quotes` даёт `no_price` — это ожидаемо, не ошибка; staging/owner-assisted.

## 7. Не делать

- Не выдавать рекомендации.
- Не считать FX-доходность в рублях с прогнозом курса.
- Не подменять отсутствующий график постоянным купоном.
- Не использовать `transaq_securities_info.accruedint` как валютный НКД.
