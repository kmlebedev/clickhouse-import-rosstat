# Дорожная карта: данные рынка ОФЗ/ВДО

**Дата:** 2026-10-24
**Роль документа:** публичный data/analytics-контур для анализа рынка ОФЗ/ВДО и внешнего приватного управления портфелем. Стратегия, позиции, лимиты, брокер и P&L сюда не входят.
**Реестр:** [ROADMAP_INDEX.md](ROADMAP_INDEX.md)
**Стандарт пакета:** [IMPORTER_PACKAGE_STANDARD.md](IMPORTER_PACKAGE_STANDARD.md)
**Смежные контуры:** [ROADMAP_KEY_RATE.md](ROADMAP_KEY_RATE.md) (ставка, КБД ЦБ, аукционы ОФЗ), [ARCHITECTURE.md](../ARCHITECTURE.md) (DDL и витрины).

---

## 1. Зачем

Для решения о покупке ОФЗ/ВДО нужны не только макро и кривая, но и **выпуск-уровневые** данные: доходность к погашению, дюрация, НКД, ликвидность, спред к кривой, календарь купонов и амортизации, а для ВДО — данные эмитента и признаки кредитного риска.

Публичный контур уже собирает:

- кривую бескупонной доходности ЦБ — `cbr_zcyc` (12 теноров, 2003+), витрины `v_ofz_curve_compare`, `v_ofz_signal`;
- G-curve MOEX и RGBI — `ofz_curve`;
- аукционы ОФЗ, запас госдолга и обслуживание — `minfin_ofz_auction`, `minfin_debt_stock`, `minfin_debt_service`, витрина `v_ofz_stress`;
- рыночные данные Transaq — `transaq_quotes`, `transaq_trades`, `transaq_securities_info` (купоны, погашение, НКД, `bgo_c`/`bgo_nc`/`bgo_buy`);
- новости и корпоративные раскрытия — `v_news_events`, `v_news_flash`.

Чего не хватает — сведённых выпуск-уровневых витрин и данных по эмитентам ВДО. Этот роадмап закрывает пробел.

**Граница:** здесь только данные и витрины. Решение «что покупать», портфель, заявки, ГО и комплаенс — во внешнем приватном контуре; в публичный репозиторий они не попадают.

---

## 2. Что уже есть и переиспользуется

| Источник | Что даёт | Ограничение |
|---|---|---|
| `cbr_zcyc` | КБД ЦБ, 12 теноров, 2003+ | без выпуск-уровневой привязки |
| `ofz_curve`, `v_ofz_curve_compare` | G-curve MOEX + КБД, RGBI | снимки теноров, не все выпуски |
| `minfin_ofz_auction`, `v_ofz_stress` | аукционы, спрос, покрытие, долг | первичный рынок, не вторичка |
| `transaq_quotes`, `transaq_trades` | стакан и сделки | сырые, без аналитики |
| `transaq_securities_info` | купоны, погашение, НКД, `bgo_*` | зависит от подписки экспортёра |
| `v_news_events`, `v_news_flash` | новости и раскрытия | требуют фильтра по эмитенту |

Экспортёр Transaq — отдельный публичный репозиторий [transaq-clickhouse-exporter](https://github.com/kmlebedev/transaq-clickhouse-exporter); коннектор — [txmlconnector](https://github.com/kmlebedev/txmlconnector).

---

## 3. Пробелы

| # | Пробел | Почему критично |
|---|---|---|
| 1 | Нет выпуск-уровневой аналитики ОФЗ (YTM, дюрация, НКД, ликвидность, спред к кривой) | без неё нельзя ранжировать выпуски и считать ожидаемую доходность |
| 2 | Нет вселенной ВДО и фундаментальных данных эмитентов | ВДО нельзя покупать без оценки кредитного риска |
| 3 | Нет витрины ликвидности по ОФЗ/ВДО | тонкий рынок искажает цену и execution |
| 4 | Нет календаря купонов/амортизации/оферт в единой форме | нужен для денежного потока и ГО |

---

## 4. Пункты

Легенда: `❌` не начато, `⏳` в работе, `🔶` частично, `✅` принято.

### `ofz-market/1.1` — Аналитика выпусков ОФЗ

| Поле | Значение |
|---|---|
| Приоритет | P0 |
| Зависит от | `transaq-clickhouse-exporter`, `cbr_zcyc` |
| Статус | 🔶 |
| Реализация | `ofz/issue_analytics.go`, `ofz/views.go`; ветка `feat/ofz-market-1.1`, PR [#380](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/380); живая приёмка 2026-10-24 — экспортёр записал 4074 строки `transaq_securities_info` (58 ОФЗ), витрина — 64 строки (61 MOEX + 3 Transaq `no_price`), 46 YTM, 33 дюрации; `transaq_trades`/`transaq_candles` пусты — у тестового аккаунта нет подписки на рыночные данные, поэтому цена/ликвидность пока из MOEX ISS fallback |

**Цель.** Дневная витрина `v_ofz_issue_analytics` по каждому активному выпуску ОФЗ.

**Состав:**

- `date`, `sec_code`, `isin`, `board`, `short_name`;
- `maturity_date`, `days_to_maturity`, `coupon_rate`, `coupon_period`, `face_value`, `accrued_int`;
- `price` (средневзвешенная/последняя), `ytm`, `duration`, `modified_duration`;
- `turnover`, `trade_count`, `avg_trade_size`, `days_since_last_trade`;
- `spread_to_curve` — к ближайшему тенору `cbr_zcyc` с линейной интерполяцией;
- `updated_at`.

**Критерий приёмки:**

- витрина собирается из `transaq_securities_info` + `transaq_quotes`/`transaq_trades` + `cbr_zcyc`;
- покрытие — все активные выпуски ОФЗ на TQCB/TQOB; число выпусков и крайние даты зафиксированы в протоколе;
- YTM/дюрация сверены с ручным расчётом на 3–5 выпусках, расхождение ≤ 1 б.п. по доходности и ≤ 0,01 года по дюрации;
- `make mcp-check` зелёный; грант `kimi_reader` на витрину;
- в витрине нет стратегии, позиций и рекомендаций.

**Не делать:** не считать «справедливую цену» и не выдавать рекомендации; это аналитика, не сигнал.

### `ofz-market/1.2` — Вселенная ВДО и фундаментальные данные эмитентов

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | — |
| Статус | ⏳ In Progress — phase 1 (`acra_ratings` + `v_vdo_issuer`) merged в PR [#639](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/639); phase 2 — research альтернативных агентств (PR [#640](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/640)); Q&A: определение ВДО |
| Issue | [#377](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/377) |
| Роль | `role:go` (phase 2 — импортёр `nra_ratings`; research 2026-12-08) |
| Research / handoff | [2026-12-07-vdo-universe-sources.md](research/2026-12-07-vdo-universe-sources.md) · [2026-12-08-rating-agencies-alternatives.md](research/2026-12-08-rating-agencies-alternatives.md) |
| Spec / Plan | [2026-12-08-ofz-market-1.2-acra-vdo-issuer-design.md](superpowers/specs/2026-12-08-ofz-market-1.2-acra-vdo-issuer-design.md) · [план](superpowers/plans/2026-12-08-ofz-market-1.2-acra-vdo-issuer.md) |

**Цель.** Собрать вселенную коротких по дюрации ВДО и данные эмитентов для внешнего комплаенс-контура.

**Состав:**

- source report: перечень выпусков (ISIN, эмитент, сектор, погашение, оферта, купон, амортизация, рейтинг, ликвидность);
- финансы эмитента: выручка, EBITDA, долг, покрытие процентов, ликвидность, денежный поток;
- график платежей и оферт;
- кредитные события и новости: дефолт, реструктуризация, пропуск платежа, рейтинговые действия;
- витрина `v_vdo_issuer` с `as_of` и источником.

**Критерий приёмки:**

- source report с перечнем источников, глубиной и стабильностью ссылок;
- покрытие целевой вселенной; для каждого выпуска — эмитент, рейтинг (или `NULL` с причиной), ближайший платёж;
- свежесть: финансы — не старше последнего отчёта, новости — окно и SLA;
- `make mcp-check` зелёный; грант `kimi_reader`;
- нет рекомендаций «покупать/не покупать».

**Не делать:** не подменять отсутствующий рейтинг оценкой модели; `NULL` — явный статус.

**Research 2026-12-07.** Phase 1 — GO: MOEX/Transaq уже дают вселенную/график/ликвидность, ACRA — структурированный JSON (1 680 ISIN, 916 активных, 525 активных корпоративных; 49/50 выборочных ISIN совпали). Полный критерий приёмки в одном Go-пункте — NO-GO: Expert RA/NRA/NKR не дали bulk-фида, e-disclosure — semi-automatic капча и 3 эмитента, ФНС — сессия/токен, news_watch — история вперёд без таксономии. Точное определение ВДО (`LISTLEVEL=3` = 1 951 бумага; ACRA ≤BB+ = 12, ≤BBB− = 61) — Q&A владельцу; `v_vdo_issuer` phase 1 должна отдавать `rating`/`rating_status`/`vdo_candidate`/`vdo_rule`, не выдавая proxy за точную вселенную.

**Research phase 2 (2026-12-08).** ACRA остаётся primary: её WAF 403 из dev — сетевой блокер (403 и на HTML, и на AJAX), решается staging/экспортом/контактом, а не заменой источника. **NRA — GO как supplementary primary:** бесплатный XLSX без WAF — 1 031 действие за 2019-12-26 … 2026-12-08, около 260 эмитентов (ключ — ИНН), 117–122 активных кредитных рейтинга и 45–46 активных high-yield (16–17 нефинансовых) в зависимости от определения «активен», issue-level 36 ISIN (29 активных; у 14 из 67 строк выпусков ISIN пуст), 26 из 30 активных ISIN найдены в `v_vdo_issuer` (9 кандидатов); issuer-level матч не проверен — в витрине нет `inn`. Handoff — импортёр `nra_ratings` (2–3 person-days) + слияние в `v_vdo_issuer` с приоритетом ACRA > NRA; высокая доля HY требует матчинга на уровне эмитента: ИНН берётся из MOEX ISS `emitters` (проверен на 1 ISIN), имя — только fallback; ссылку на XLSX нужно HTML-unescape (`&#038;`). **Expert RA — NO-GO для ВДО:** 184 инструмента, `ruAAA` 115, `ruBBB+` 2, экспорт платный, terms «только ознакомительно». **Smart-Lab — cross-check only:** 1 534 ISIN, рейтинги до `D`, но агентство не указано и provenance не подтверждён. **NKR — CONDITIONAL:** `nkr.ru` — парковка, рабочий сайт `ratings.ru` (HTML, ~270 эмитентов, ISIN нет, terms не проверены); **RusRating/AK&M/Cbonds — NO-GO.** ACRA с RU IP требует промежуточный сертификат GlobalSign (сервер его не отдаёт). Лицензия NRA (OCR соглашения) разрешает цитирование/репост с атрибуцией, но коммерческое использование — с разрешения; юридическая проверка до прод-включения. [Полный разбор](research/2026-12-08-rating-agencies-alternatives.md).

### `ofz-market/1.3` — Микроструктура рынка ОФЗ/ВДО

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `transaq-clickhouse-exporter` |
| Статус | 🔶 In Review — PR [#637](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/637); локальная приёмка 2026-12-07: 3046 бумаг, живые bid/ask ждут Transaq-подписку |
| Issue | [#378](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/378) |
| Роль | `role:go` |
| Спека / план | [spec](superpowers/specs/2026-12-07-bond-liquidity-design.md), [plan](superpowers/plans/2026-12-07-bond-liquidity.md) |

**Цель.** Витрина `v_bond_liquidity` для оценки execution и ликвидности.

**Состав:**

- `date`, `sec_code`, `board`;
- `bid`, `ask`, `spread_bp`, `mid`;
- `turnover`, `trade_count`, `avg_trade_size`, `max_trade_size`;
- `days_since_last_trade`, `quote_age_sec`;
- срез по ОФЗ и ВДО.

**Критерий приёмки:**

- витрина собирается из `transaq_quotes`/`transaq_trades`;
- покрытие и крайние даты зафиксированы;
- `make mcp-check` зелёный; грант `kimi_reader`;
- нет торговых сигналов.

### `ofz-market/1.4` — Календарь купонов и амортизации

| Поле | Значение |
|---|---|
| Приоритет | P0 |
| Зависит от | `transaq_securities_info`; фактически — MOEX ISS `bondization` (Transaq не даёт полного графика) |
| Issue | [#379](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/379) |
| Статус | 🔶 In Review — PR1: `moex_bond_cashflows` и `v_bond_cashflow_calendar`; живая приёмка 2026-12-06 |
| Спека / план | [spec](superpowers/specs/2026-12-06-moex-bond-cashflows-design.md), [plan](superpowers/plans/2026-12-06-moex-bond-cashflows.md) |
| Реализация | PR [#634](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/634); `bonds/`; `Imported 52623 rows`, 3 000 выпусков, 41 643 купонов, 2 791 погашение, 6 516 амортизаций, 1 673 оферты; 80 выпусков без будущих дат (warn); повтор — `fetch=0`, `Imported 0 rows`; `make mcp-check` — блок bond OK, общий итог 3 чужих провала (EIA, fedstat) |

**Цель.** Витрина `v_bond_cashflow_calendar` для прогноза денежного потока и ГО.

**Состав:**

- `secid`, `isin`, `date`, `kind` (`coupon`, `amortization`, `maturity`, `offer`), `amount`, `currency`, `source`, `updated_at`;
- купоны, амортизация, погашение, оферты;
- для ОФЗ и ВДО; бессрочные выпуски без `MATDATE` входят купонами и офертами.

**Критерий приёмки:**

- витрина собирается из MOEX ISS `bondization` (Transaq `securities_info` не даёт полного графика; сверка — вручную/следующим шагом), `source='moex_iss_bondization'`;
- покрытие целевых выпусков; сверка 3–5 платежей с MOEX/брокером;
- `make mcp-check` зелёный; грант `kimi_reader`;
- нет стратегии и рекомендаций.

### `ofz-market/1.5` — Нетто-объёмы сделок MOEX (net buy/sell flows)

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `transaq-clickhouse-exporter` (рыночная подписка аккаунта) — снят 2026-10-30: экспортёр развёрнут на staging, подписка IMOEX + ОФЗ |
| Статус | 🔶 In Review |

**Цель.** Минутные и дневные объёмы покупок/продаж и нетто-поток по инструментам и режимам торгов из ленты публичных сделок `transaq_trades`.

**Состав:**

- таблица `transaq_net_flows`: ключ `(sec_code, board, minute)`; `buy_lots`, `sell_lots`, `buy_value_rub`, `sell_value_rub`, нетто, число сделок, флаг разрыва ленты;
- витрины `v_transaq_net_flows` (минутные) и `v_transaq_net_flows_daily` (дневные);
- расписание — в торговую сессию MOEX + финальный прогон после закрытия.

**Критерий приёмки:**

- агрегация из `transaq_trades` (+`transaq_securities` для лота) с дедупликацией по полному ключу сделки; рублёвый объём — через актуальный `lotsize` с as-of;
- живой прогон при включённой подписке аккаунта: витрины непусты и свежи; дневная агрегация сходится с контрольной суммой по лотам; повтор идемпотентен; до включения подписки — приёмка на фикстурах;
- `make mcp-check` зелёный; грант `kimi_reader` на обе витрины; сырые `transaq_*` и `transaq_net_flows` агенту не выданы;
- нет торговых сигналов и рекомендаций.

**Не делать:** не переносить CVD через торговые сессии (только внутри сессии), не включать подписку `transaq_quotes` (L2), не заявлять PIT сверх `loaded_at` бакета.

Research — [2026-10-30-transaq-net-flows-source.md](research/2026-10-30-transaq-net-flows-source.md); спека — [2026-10-30-transaq-net-flows-design.md](superpowers/specs/2026-10-30-transaq-net-flows-design.md); план — [2026-10-30-transaq-net-flows.md](superpowers/plans/2026-10-30-transaq-net-flows.md).

### `ofz-market/1.6` — Дашборд ленты сделок Transaq (Trades) как код

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `ofz-market/1.5` (витрины `v_transaq_net_flows*`, merged PR [#418](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/418)) |
| Статус | 🔶 In Review |

**Цель.** Перенести UI-экспорт `Trades` из sibling-проекта `transaq-clickhouse-exporter` в дашборд-как-код: нетто покупок/продаж по инструментам IMOEX и объёмы по интервалам для IMOEX и ОФЗ — на существующих витринах `v_transaq_net_flows`/`v_transaq_net_flows_daily`.

**Состав:**

- дашборд `transaq-trades` в `grafana/` (5 панелей в 2 рядах) → артефакт `dashboard/transaq-trades.json`;
- панели 1–2 (top-10 нетто покупок/продаж IMOEX) — дневная витрина + `$__dateFilter(date)`; панели 3–5 (поток по интервалам, IMOEX и ОФЗ) — минутная витрина + `$__timeFilter(minute)` + `$__timeInterval(minute)`;
- переменные экспорта не переносятся: `$interval` → `$__timeInterval`, `$sec_code_etf` → `board`; ETF-панель заменена на ОФЗ (подписка стенда — IMOEX + ОФЗ);
- TS-практики ClickHouse зафиксированы в скиле `dashboard-migration`.

**Критерий приёмки:**

- каждый запрос — только `v_*`, ни одного сырого `transaq_*`; `$__dateFilter`/`$__timeFilter` в каждом таргете; `LIMIT` — только на top-10;
- `make all`, `make grafana-validate`, `make docs-check` зелёные; `make grafana-build` детерминирован; `gcx dev lint run` — no violations; CI `dashboards` зелёный;
- живой SQL всех таргетов через MCP под `kimi_reader`; staging deploy + smoke — первые панели отдают точки (owner-assisted);
- протокол — комментарием в PR; README/ARCHITECTURE/GRAFANA/ROADMAP синхронны.

**Не делать:** не читать сырые `transaq_*`; не вводить переменные темплейтинга; не добавлять стратегию и рекомендации; не переносить ETF-панель при отсутствии подписки `TQTF`.

Спека — [2026-10-31-grafana-transaq-trades-design.md](superpowers/specs/2026-10-31-grafana-transaq-trades-design.md); план — [2026-10-31-grafana-transaq-trades.md](superpowers/plans/2026-10-31-grafana-transaq-trades.md).

### `ofz-market/1.7` — Индексные фьючерсы и фонды денежного рынка в нетто-потоках Transaq

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `ofz-market/1.5` (витрины `v_transaq_net_flows*`), `ofz-market/1.6` (дашборд `transaq-trades`) |
| Issue | [#520](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/520) |
| Статус | 🔶 In Review — подписка выложена (PR [transaq-clickhouse-exporter#10](https://github.com/kmlebedev/transaq-clickhouse-exporter/pull/10), merged); живая приёмка 2026-11-04 — протокол в PR |

**Цель.** Нетто-поток покупок/продаж по самым ликвидным индексным фьючерсам FORTS (MIX — два ближайших квартальных, IMOEXF, RTS, MXI) и фондам денежного рынка (AKMM, SBMM, LQDT) в тех же витринах `v_transaq_net_flows`/`v_transaq_net_flows_daily`.

**Состав:**

- подписка экспортёра: доска `FUT` и коды в генераторе вселенной `transaq-clickhouse-exporter` (`cmd/universe`, два ближайших квартальных контракта на актив — ролл без логики дат);
- рублёвая оценка FORTS по стоимости пункта `point_cost × 10^decimals / 100` (сверена с MOEX ISS `STEPPRICE/MINSTEP`);
- колонка `instrument_kind` (`share`/`ofz`/`fund`/`future`/`other`) в `transaq_net_flows` и обеих витринах — фонды на `TQBR` отделены от акций;
- фильтры панелей `transaq-trades` по `instrument_kind`; новых панелей нет.

**Критерий приёмки:**

- `make all`, `make docs-check`, `make grafana-validate` зелёные; тесты формулы FORTS, `instrument_kind` и выбора контрактов;
- живой торговый день: в `v_transaq_net_flows_daily` есть строки `future` (7 кодов) и `fund` (3 кода); дневная оценка рублей MXZ6/MMZ6/RIZ6 в пределах ±5 % от ISS VALTODAY; топ-10 IMOEX без фондов; повтор идемпотентен;
- `make mcp-check` читает `instrument_kind` под `kimi_reader`; протокол — комментарием в PR.

**Не делать:** не добавлять открытый интерес, базис и склейку контрактов; не подписывать валютные, товарные и фьючерсы на акции; не выдавать сигналы и рекомендации.

Спека — [2026-11-03-transaq-futures-money-funds-design.md](superpowers/specs/2026-11-03-transaq-futures-money-funds-design.md); план — [2026-11-03-transaq-futures-money-funds.md](superpowers/plans/2026-11-03-transaq-futures-money-funds.md).

### `ofz-market/1.8` — Дашборд привлекательности облигаций (ставка vs ОФЗ vs вклады)

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `v_cbr_macro` (ставка, вклады, кредиты, средства клиентов SORS — PR [#545](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/545)), `v_ofz_signal` |
| Issue | [#549](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/549) |
| Статус | 🔶 In Review |

**Цель.** Дашборд-«светофор» для решения «облигации vs вклады vs длинный долг» по критериям статьи smart-lab «Шпаргалка на 2026–2027» (факт-чек — [2026-11-08-smartlab-passive-investor-factcheck.md](research/2026-11-08-smartlab-passive-investor-factcheck.md)): ключевая ставка против средневзвешенной с 2013 (10.43%), кривая ОФЗ против ключа, вклады и кредиты против полосы 11–12%, динамика средств клиентов банков.

**Состав:**

- дашборд `bond-attractiveness` в `grafana/` (21 панель в 6 рядах) → артефакт `dashboard/bond-attractiveness.json`;
- ряд «Триггеры статьи: облигации и акции» — один stat-снимок из десяти плиток: по каждому условию статьи вердикт «облигации» / «акции» / «—», плюс спред ставок «вторичка − первичка» как индикатор искажения первички льготной ипотекой (табличный формат плагина со строковыми колонками вешает датасорс на стенде, поэтому чек-лист собран числовыми полями и value mapping'ом);
- ряд «Светофор статьи» — шесть stat-снимков: ключевая ставка, реальная ставка, ОФЗ 10л − ключ, ОФЗ 1г, вклад 1 год, кредит юрлицам >1 года;
- ряд «Ставка и инфляция» — ключевая ставка против средневзвешенной, ключевая против ИПЦ г/г, реальная ставка;
- ряд «Кривая ОФЗ» — 1г/2г/10л против ключа, спреды к ключу и наклон 10л−1г;
- ряд «Вклады, кредиты, альтернатива» — вклады по срокам, кредиты юрлицам и физлицам, иллюстрация «кредиты vs вклады» (ставки против полосы 11–12% и г/г вкладов — механизм оттока не подтверждается) и спред «вклад 1 год − ОФЗ 1 год»;
- ряд «Средства клиентов банков (ЦБ, SORS)» — уровни (всего, вклады физлиц с эскроу, депозиты юрлиц, счета организаций), темпы вкладов г/г и м/м, эскроу и средства ИП, доля инвалюты.

**Критерий приёмки:**

- каждый запрос — только `v_*`, `$__timeFilter` в каждом графике; `LIMIT` на графиках нет; пропуски не заполняются нулями (розничные ставки заканчиваются 2025-12 — линия обрывается, а не падает в ноль);
- `make all`, `make grafana-validate`, `make grafana-build` (детерминизм), `make docs-check` зелёные; `gcx dev lint run` — без нарушений; CI `dashboards` зелёный;
- живой SQL всех таргетов через MCP под `kimi_reader`; staging deploy + smoke (owner-assisted);
- протокол — комментарием в PR; README/ARCHITECTURE/GRAFANA/ROADMAP синхронны.

**Не делать:** не добавлять стратегию, позиции и рекомендации; не вводить сигналы «покупай/продавай»; не читать сырые `cbr_*`; не смешивать SORS «средства клиентов» с денежным агрегатом «депозиты населения» (разные контуры).

Спека — [2026-11-08-grafana-bond-attractiveness-design.md](superpowers/specs/2026-11-08-grafana-bond-attractiveness-design.md); план — [2026-11-08-grafana-bond-attractiveness.md](superpowers/plans/2026-11-08-grafana-bond-attractiveness.md).

### `ofz-market/1.9` — Теплокарта нетто-потоков Transaq (market map)

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `ofz-market/1.6` (дашборд `transaq-trades`), `ofz-market/1.7` (`instrument_kind` в витринах — merged) |
| Issue | [#554](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/554) |
| Статус | ✅ |
| Реализация | PR [#555](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/555) (merged 2026-11-09); staging deploy v5 + smoke — панель 6: 104 точки, панель 1: 10 точек; qwen 3.8 flash — APPROVED; протокол — [комментарий в PR](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/555#issuecomment-6746640314) |

**Цель.** Добавить в дашборд `transaq-trades` две теплокарты cash-рынка (Apache ECharts `treemap`) за выбранный период: слева акции IMOEX и фонды денежного рынка, справа ОФЗ по срокам до 1/3/5/10 лет. Площадь плитки — оборот инструмента, цвет — относительный перевес покупок/продаж (`(buy − sell) / (buy + sell)`). Фьючерсы вне карты: на staging их номинал — ~52% оборота, в общем treemap они задавили бы cash-рынок; это отдельная панель/пункт.

**Состав:**

- панель id 6 в новом ряду id 23 «Теплокарта периода» (первой в дашборде), `dashboard/transaq-trades.json` пересобирается `make grafana-build`;
- SQL панели — `v_transaq_net_flows_daily` + `$__dateFilter(date)`; срок ОФЗ — `max(maturity_date)` из `v_ofz_issue_analytics`; новые таблицы/витрины/гранты не заводятся;
- две ECharts-карты в одной панели: «Акции и фонды» (акции + фонды денежного рынка) и «ОФЗ по срокам» (≤1, 1–3, 3–5, 5–10, 10+ лет); у каждой карты своя шкала площади, цвет общий — HSL-градиент зелёный/красный по 95-му перцентилю `|net/gross|`, подпись — тикер и нетто в ₽, tooltip — покупки/продажи/нетто/оборот/сделки;
- корпоративные облигации (`TQCB`) в ленте отсутствуют — тенор-бакеты считаются только для ОФЗ, для прочих режимов остаётся кластер «Прочие»;
- синк доков: `docs/GRAFANA.md`, `ARCHITECTURE.md` §6.7, `docs/ROADMAP_INDEX.md`.

**Критерий приёмки:**

- каждый запрос — только `v_*`, `$__dateFilter` в таргете, `LIMIT` на теплокарте нет; новых сырых таблиц и DDL нет;
- `make all`, `make grafana-validate`, `make grafana-build` (детерминизм), `make docs-check` зелёные; `gcx dev lint run` — без нарушений; CI `dashboards` зелёный;
- живой SQL панели через MCP/HTTP под `kimi_reader` на staging (192.168.3.9): 104 строки, 7 кластеров, ОФЗ по 5 тенор-бакетам; локальная лента пуста — 0 строк без ошибок; staging deploy + smoke — выполнены 2026-11-09 (dashboard v5, панель 6 — 104 точки, панель 1 — 10 точек); render API 500, визуальный smoke — локально на 104 реальных строках staging;
- PR отревьюен субагентом `qwencloud/qwen3.8-flash`; findings разобраны; протокол — комментарием в PR;
- нет торговых сигналов и рекомендаций.

**Не делать:** не читать сырые `transaq_*`; не заводить витрину сроков корпоративных облигаций до появления `TQCB` в подписке; не включать фьючерсы в cash-карту до отдельного пункта; не вводить шаблонные переменные; не добавлять стратегию и рекомендации.

Спека — [2026-11-09-transaq-trades-heatmap-design.md](superpowers/specs/2026-11-09-transaq-trades-heatmap-design.md); план — [2026-11-09-transaq-trades-heatmap.md](superpowers/plans/2026-11-09-transaq-trades-heatmap.md).

### `ofz-market/1.11` — Фактическая доходность валютных корпоративных облигаций MOEX

| Поле | Значение |
|---|---|
| Приоритет | P0 |
| Зависит от | `ofz-market/1.4` (PR #634, merged), `transaq-clickhouse-exporter` PR #20 (currency + sec_info history, merged) |
| Issue | [#635](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/635) |
| Статус | ✅ PR [#636](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/636) merged 2026-12-06; локальная приёмка 2026-12-06: 3000 выпусков, top ждёт Transaq-подписку |
| Роль | `role:go` |
| Спека / план | [spec](superpowers/specs/2026-12-06-corporate-fx-bond-yield-design.md), [plan](superpowers/plans/2026-12-06-corporate-fx-bond-yield.md) |

**Цель.** Гибрид: Transaq — вселенная, цены, bid/ask, валюта и текущий купон; MOEX `bondization` — полный график. Витрины `v_bond_yield`, `v_corporate_fx_bond_yield`, `v_corporate_fx_bond_top` с effective yield, НКД в валюте, амортизацией и put.

**Критерий приёмки.** Юнит-тесты effective yield/put/амортизации/НКД; `bond_yield` читает Transaq и не выдаёт цену при её отсутствии; top-20 FX с риск-флагами; 5 сверок с MOEX effective; `make all`, `make docs-check`, `dagu validate`, `make mcp-check`; нет рекомендаций.

**Не делать.** Не считать амортизацию/оферты по догадке, не использовать нулевой `transaq_securities_info.accruedint`, не смешивать SORS и облигации.

### `ofz-market/1.12` — SQL-калькулятор доходности облигаций и TOP-срезы

| Поле | Значение |
|---|---|
| Приоритет | P0 |
| Зависит от | `ofz-market/1.11` (PR #636, merged) |
| Issue | [#642](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/642) |
| Статус | 🔶 In Review — PR открыт |
| Роль | `role:go` |
| Спека / план | [spec](superpowers/specs/2026-12-14-bond-yield-sql-calculator-design.md), [plan](superpowers/plans/2026-12-14-bond-yield-sql-calculator.md) |

**Цель.** Перенести расчёт доходности/дюрации/НКД и горизонтных фактов в ClickHouse SQL,
дать единый экран ОФЗ/корпоративных/ВДО, TOP по доходности в срезах риск × дюрация и
калькулятор свободных средств; Grafana читает только витрины.

**Критерий приёмки.** SQL-расчёт (`arrayFold`) и parity-фикстуры; снимок `bond_yield_daily`
с `settle_date`/`lot_size`/`buy_*`/горизонтными фактами; витрины `v_bond_screen`,
`v_bond_top`, `v_bond_calculator`; `v_vdo_issuer` — фильтр поверх экрана; дашборд
`bond-calculator` как код; `make all`, `make docs-check`, `make grafana-validate`,
`make grafana-build`, `make mcp-check`; нет рекомендаций.

**Не делать.** Не смешивать FX с рублёвым бюджетом и не прогнозировать курс; не считать
купоны в окне гарантированным доходом без даты фиксации; не подменять рейтинг оценкой.

### `ofz-market/1.13` — Категоризация облигаций и фильтр неклассических выпусков

| Поле | Значение |
|---|---|
| Приоритет | P0 |
| Зависит от | `ofz-market/1.12` (PR #643, merged) |
| Issue | [#652](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/652) |
| Статус | 🔶 In Review — PR [#653](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/653) |
| Роль | `role:go` |
| Спека / план | [spec](superpowers/specs/2026-12-16-bond-category-filter-design.md), [plan](superpowers/plans/2026-12-16-bond-category-filter.md) |

**Цель.** Сохранить `BONDTYPE`/`BONDSUBTYPE` снимка MOEX в календаре и вывести
`bond_category` в `v_bond_screen`/`v_bond_calculator`, чтобы дашборд `bond-calculator`
фильтровал неклассические выпуски (структурные, конвертируемые, бессрочные, линкеры)
и не показывал их в TOP по умолчанию.

**Критерий приёмки.** `bond_type`/`bond_subtype` в `moex_bond_cashflows` и
`v_bond_cashflow_calendar`; `bond_category` в экране и калькуляторе; переменная
«Категория выпуска» на дашборде (default «Классическая»); `RU000A10EYK9` —
`Структурная`; `make all`, `make docs-check`, `make grafana-validate`,
`make grafana-build`; нет рекомендаций.

**Не делать.** Не выдавать инвестиционные рекомендации, не подменять кредитный рейтинг
категорией и не менять расчёт доходности в этом пункте.

### `ofz-market/1.14` — Расчётный купон флоатеров по траектории ключевой ставки

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `ofz-market/1.12` (PR #643, merged), `ofz-market/1.13` (PR #653, merged) |
| Issue | [#654](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/654) |
| Статус | ✅ PR [#655](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/655) merged 2026-12-16 |
| Роль | `role:go` |
| Спека / план | [spec](superpowers/specs/2026-12-16-bond-floating-coupon-projection-design.md), [plan](superpowers/plans/2026-12-16-bond-floating-coupon-projection.md) |

**Цель.** Для флоатеров с базой «Ключевая ставка»/«Ставка RUONIA» считать будущие
купоны самим: текущая ключевая ставка до следующего заседания ЦБ, далее среднесрочный
прогноз ЦБ (`v_cbr_mt_forecast`, винтаж `release_date <= date`), калибровка спреда по
истории купонов; заменить `unknown_coupon` и плоскую проекцию MOEX расчётным купоном,
чтобы длинные ОФЗ-ПК и корпоративные флоатеры были видны в калькуляторе доходности.

**Критерий приёмки.** Новый импортёр и таблица `bond_coupon_projection` + витрина
`v_bond_coupon_projection` с комментариями, каталогом, грантом и `mcp-check`;
`coupon_details`/`coupon_percent` в `moex_bond_cashflows`/`v_bond_cashflow_calendar`;
в `bond_yield` — подмена будущих купонов и флаг `floating_coupon_projected`;
29023/29024/29010 сходятся с последним известным купоном ≤ 0.1 п.п., backtest
медиана ≤ 0.25 п.п.; ИПЦ/без истории остаются `unknown_coupon`; флоатеры с
`is_screenable=1`, `is_clean_structure=1` в `v_bond_screen`; `make all`,
`make docs-check`.

**Не делать.** Не подменять ИПЦ-флоатеры и выпуски без пригодной истории; не
переписывать фактические известные купоны; не считать прогноз рекомендацией.

---

### `ofz-market/1.15` — Рыночная траектория ставки и SQL-расчёт купонов флоатеров

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `ofz-market/1.14` (PR #655, merged) |
| Issue | — |
| Статус | ✅ PR [#656](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/656) merged 2026-12-16 |
| Роль | `role:go` |
| Спека / план | [spec](superpowers/specs/2026-12-17-bond-index-path-sql-projection-design.md), [plan](superpowers/plans/2026-12-17-bond-index-path-sql-projection.md) |

**Цель.** Заменить траекторию 1.14 (якоря 1 июля по серединам прогноза ЦБ, смещение при
снижении ставки) рыночной: фьючерсы MOEX KEYRATE на ближайшие заседания, далее прогноз ЦБ,
подогнанный под средние за год; сохранить её в `bond_index_path` и считать купоны флоатеров
в ClickHouse одной формулой через накопленный индекс, с окнами со сдвигом на 5/7 рабочих
дней и сложным процентом для «Индекса RUONIA».

**Критерий приёмки.** `bond_index_path` + `v_bond_index_path` (комментарии, каталог, грант,
`mcp-check`); `bond_coupon_projection` пишется SQL (`index_window`, `accrual`,
`path_conflict`), совпадение с Go-эталоном (`BOND_SQL_PARITY=1`); средняя траектории за
годы хвоста без конфликта = середина диапазона ЦБ ± 0.01 п.п.; backtest не хуже 1.14 и
≤ 0.25 п.п.; контрольные 29023/29024/29010 ≤ 0.1 п.п.; контракт `bond_yield` не меняется;
`make all`, `make docs-check`.

**Не делать.** Не считать траекторию прогнозом или рекомендацией; не использовать данные
после даты расчёта; не моделировать капы/флоры, step-up и праздники.

---

### `ofz-market/1.17` — Ликвидность под бюджет и выбор доходности в `bond-calculator`

| Поле | Значение |
|---|---|
| Приоритет | P1 |
| Зависит от | `ofz-market/1.12` (PR #643, merged), `ofz-market/1.13` (PR #653, merged) |
| Issue | [#664](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/664) |
| Статус | 🔶 In Review — PR [#665](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/665) |
| Роль | `role:go` |
| Спека / план | [spec](superpowers/specs/2026-12-22-bond-calculator-liquidity-filter-design.md), [plan](superpowers/plans/2026-12-22-bond-calculator-liquidity-filter.md) |

**Цель.** В дашборде `bond-calculator` фильтровать панель TOP-N и график «Доходность
vs дюрация» по ликвидности от свободных средств: среднедневной оборот по уже собираемым
дневным свечам Transaq за 7 завершённых дней ≥ 10% `$budget` (плюс хотя бы один лот в
бюджет для RUB). Добавить переменные «сколько бумаг в TOP-N» и «сортировка по
доходности» (к горизонту, YTM с реинвестированием купонов, YTP, YTW, текущая купонная
доходность).

**Критерий приёмки.** `avg_daily_turnover_7d` в `bond_yield_daily` (SQL по свечам,
DDL/миграция, каталог 18 рядов) → `v_bond_yield`/`v_bond_screen`/`v_bond_calculator`;
`current_yield` в `v_bond_calculator`; переменные `top_n`/`yield_metric`; фильтр
бюджета и ликвидности в TOP-N и scatter; `make all`, `make docs-check`,
`make grafana-build`, `make grafana-validate`, `make mcp-check`; живая сверка с
`transaq_candles` на staging; нет рекомендаций.

**Не делать.** Не добавлять сбор по `transaq_trades`; не выделять сторону buy/sell из
свечей; не менять расчёт доходности/дюрации; не смешивать FX с рублёвым бюджетом.

---

## 5. Данные и витрины

| Объект | Тип | Назначение |
|---|---|---|
| `v_ofz_issue_analytics` | view | выпуск-уровневая аналитика ОФЗ |
| `v_vdo_issuer` | view | вселенная ВДО и эмитент |
| `bond_liquidity_daily` | table | дневной снимок ликвидности и исполнения |
| `v_bond_liquidity` | view | ликвидность и микроструктура |
| `v_bond_cashflow_calendar` | view | купоны, амортизация, оферты |
| `v_bond_yield` | view | фактическая доходность к погашению/оферте по выпуску |
| `v_corporate_fx_bond_yield` | view | валютные корпоративные облигации TQCB |
| `v_corporate_fx_bond_top` | view | топ валютных корпоративных бумаг по доходности |
| `v_transaq_net_flows` | view | минутные объёмы покупок/продаж и нетто по сделкам |
| `v_transaq_net_flows_daily` | view | дневные объёмы покупок/продаж и нетто по сделкам |

Сырые таблицы не дублируются: используются `transaq_*`, `cbr_zcyc`, `ofz_curve`, `minfin_*`. Если для нового ряда нужна своя таблица — DDL по [ARCHITECTURE.md](../ARCHITECTURE.md) §6.2, `ReplacingMergeTree`, `LowCardinality(String)`, `Float64` для денежных/ценовых значений, каталог `series_catalog`, комментарии таблицы и колонок, грант `kimi_reader`.

---

## 6. Зависимости и порядок

```text
transaq-clickhouse-exporter ─┐
cbr_zcyc ────────────────────┼→ 1.1 ─┐
transaq_securities_info ─────┘       ├→ внешний контур: аналитика выпусков, денежный поток
                                     │
transaq_quotes/trades ───────────────┼→ 1.3
                                     │     └→ 1.5 ─→ 1.6 ─→ 1.7
источники эмитентов ─────────────────┴→ 1.2
```

- `1.1` и `1.4` — P0: без них внешний контур не считает доходность и денежный поток.
- `1.2` — P1, research-heavy; может идти параллельно.
- `1.3` — P1, после `1.1`, использует те же сырые данные.
- `1.5` — P1, после `1.1`; читает ту же ленту `transaq_trades` и ждёт рыночную подписку аккаунта.
- `1.6` — P1, после `1.5`; дашборд-как-код на его витринах `v_transaq_net_flows*` (данных не добавляет).
- `1.7` — P1, после `1.6`; расширяет ленту `1.5` фьючерсами и фондами и меняет фильтры дашборда `1.6`.
- `1.9` — P1, после `1.6`/`1.7`; теплокарта на витринах `1.5`/`1.7` и `v_ofz_issue_analytics`, данных не добавляет.
- `key-rate/phase-2-cbr-zcyc` (✅) и `key-rate/phase-2-ofz-debt-stress` (⏳) не дублируются: это входы, не пункты этого роадмапа.

---

## 7. Риски

| Риск | Митигация |
|---|---|
| Неполные `transaq_securities_info` по части выпусков | явный `NULL`, source report, сверка с MOEX |
| Тонкий рынок ВДО, мало сделок | `days_since_last_trade`, `quote_age_sec`, не выдавать «цену» без оговорки |
| Финансы эмитентов нерегулярны/не машиночитаемы | source report, фикстуры, `as_of`, SLA свежести |
| Рейтинги и кредитные события не в одном источнике | несколько источников, `source` в витрине, `NULL` вместо подстановки |
| Корпоративные действия меняют номинал/купон | пересборка витрины, сверка с MOEX/брокером |
| Утечка стратегии | публичный контур — только данные; никаких позиций и рекомендаций |

---

## 8. Чего не делать

- не добавлять в публичный репозиторий стратегию, позиции, лимиты, брокера и P&L;
- не дублировать `key-rate/phase-2-cbr-zcyc` и `key-rate/phase-2-ofz-debt-stress`;
- не писать в приватные `trading_*` из публичного контура;
- не выдавать инвестиционные рекомендации;
- не подменять отсутствующие данные оценкой без пометки `source`/`NULL`;
- не заводить отдельную сырую таблицу, если хватает существующей.

---

## 9. Статусы

| Пункт | Статус |
|---|---|
| `ofz-market/1.1` | 🔶 PR [#380](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/380), In Review |
| `ofz-market/1.2` | ⏳ phase 1 merged (PR [#639](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/639)); phase 2 — research альтернативных агентств (PR [#640](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/640)), следующий шаг — импортёр `nra_ratings` |
| `ofz-market/1.3` | ❌ |
| `ofz-market/1.4` | 🔶 In Review: PR1 — `moex_bond_cashflows`, витрина `v_bond_cashflow_calendar`; живая приёмка 2026-12-06 — 52 623 строки / 3 000 выпусков, 80 без будущих дат (warn), повтор no-op |
| `ofz-market/1.5` | 🔶 In Review: живая приёмка 2026-10-30 — `transaq_trades` 7 362 строки (TQBR 44 кода IMOEX + TQOB 39 ОФЗ), `transaq_net_flows` 263 бакета 10:53–10:56 МСК, контроль по лотам сходится (605 206 B / 518 637 S / 9 463 сделки), повтор заменяет бакеты (`loaded_at` растёт, дублей ключа нет), `mcp-check` — 4 проверки transaq зелёные |
| `ofz-market/1.6` | 🔶 In Review: дашборд `transaq-trades` собран кодом (5 панелей в 2 рядах), артефакт `dashboard/transaq-trades.json`; приёмка — этим PR |
| `ofz-market/1.7` | 🔶 In Review: живая приёмка 2026-11-04 — 7 фьючерсов (`future`) и 3 фонда (`fund`) в `v_transaq_net_flows_daily`; объём MXZ6/MMZ6/RIZ6/IMOEXF сходится с MOEX ISS в пределах 0,2 % по контрактам и рублям; бакеты с деплоя экспортёра пересчитаны `TRANSAQ_NET_FLOWS_RECOMPUTE_FROM`; деплой дашборда `transaq-trades` — за владельцем |
| `ofz-market/1.12` | 🔶 In Review — issue [#642](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/642) |
| `ofz-market/1.13` | 🔶 In Review — PR [#653](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/653) |
| `ofz-market/1.14` | ✅ PR [#655](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/655) merged 2026-12-16 |
| `ofz-market/1.15` | ✅ PR [#656](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/656) merged 2026-12-16 |
| `ofz-market/1.17` | 🔶 In Review — PR [#665](https://github.com/kmlebedev/clickhouse-import-rosstat/pull/665), issue [#664](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/664): ликвидность под бюджет в `bond-calculator` |

Статус обновляется тем же PR, что и реализация. `✅` до мержа — `In Review`, не `Done`.
