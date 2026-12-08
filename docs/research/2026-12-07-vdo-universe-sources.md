# Вселенная ВДО и данные эмитентов: исследование источников (2026-12-07)

> **Объект:** `ofz-market/1.2` — вселенная коротких по дюрации ВДО, финансы эмитентов, рейтинги, график платежей, кредитные события; витрина `v_vdo_issuer`.
> **Задача:** решить, какие источники брать, что автоматизируется, что остаётся owner-assisted, и что из этого — Go-handoff.
> **Метод:** live-пробы публичных источников 2026-12-07, сверка с уже собранными витринами ClickHouse, оценка покрытия/винтажей/лицензий.
> **Границы:** платные API и закрытые каналы не покупались; NKR недоступен из этой среды; финансовые показатели из отчётности не парсились; точная ВДО-вселенная не утверждена владельцем.

## 1. Короткий вывод

**Полный критерий приёмки 1.2 в одном Go-пункте сейчас — NO-GO.** Нет автоматического источника, который одновременно даёт: точное определение ВДО, рейтинги всех четырёх агентств, финансы эмитентов, кредитные события и PIT-историю.

**Phase 1 — GO (Go, 3–5 person-days):**
- вселенная, график, доходность и ликвидность уже есть в `v_bond_cashflow_calendar` / `v_bond_yield` / `v_bond_liquidity` (MOEX + Transaq);
- **ACRA** даёт структурированный JSON по 1 680 уникальным ISIN (916 активных, 525 активных корпоративных), 49 из 50 случайных корпоративных ISIN совпали с нашей вселенной;
- `v_vdo_issuer` phase 1: MOEX/Transaq + ACRA-рейтинг, `rating_status`, `as_of`, `source`, явный `vdo_candidate`/`vdo_rule`; отсутствующий рейтинг — `NULL` с причиной, не оценка модели.

**Phase 2 — CONDITIONAL / отдельные пункты:**
- другие агентства (Expert RA, NRA, NKR) — нужен браузер/реверс API и юридическая проверка;
- финансы эмитентов — e-disclosure только semi-automatic (капча, ручной профиль), текущий коллектор покрывает 3 эмитента, не 500+;
- кредитные события — `news_watch` (16 лент) даёт заголовки вперёд, без полной истории и таксономии;
- налоговая задолженность/блокировки ФНС — публичный сервис с сессией/токеном, не автоматизирован в этой пробе.

**Точная ВДО-вселенная — вопрос владельцу.** `LISTLEVEL=3` у MOEX — это 1 951 из 3 024 активных TQCB (65 %), но это рыночный сегмент, а не кредитный рейтинг. Если ВДО считать по рейтингу ≤BB+, у ACRA активных всего 12 выпусков; если ≤BBB- — 61. Без утверждённого правила `v_vdo_issuer` не должна выдавать один из proxy за «ВДО».

## 2. Что уже есть в репозитории

| Объект | Что даёт | Покрытие / ограничение |
|---|---|---|
| `v_bond_cashflow_calendar` | ISIN, эмитент-строка, board, валюта, номинал, купоны, амортизация, погашение, put/call/offer | 3 000 уникальных ISIN, 124 736 строк; MOEX bondization; полный график есть не у всех (флоатеры обрываются) |
| `v_bond_yield` | YTM/YTP/YTC, НКД, дюрация, bid/ask, риск-флаги | 3 000 выпусков; локально `ok=0` без Transaq-цен; на staging — с подпиской |
| `v_bond_liquidity` | bid/ask, спред, оборот, сделки, давность | 3 046 бумаг (58 ОФЗ / 2 988 корпоративных); локально сделки/стакан пусты |
| `v_ofz_issue_analytics` | выпуск-уровневая аналитика ОФЗ | только ОФЗ, не ВДО |
| `company_financials` | выручка/EBITDA/долг и т.п. | только PLZL, SBER, VTBR; ВДО-эмитентов нет |
| `edisclosure_documents` | официальные МСФО/РСБУ, аффилированные лица, собрания | 290 документов по 3 эмитентам; коллектор semi-automatic, капча |
| `v_news_events` / `news_watch` | 16 лент: Интерфакс, РБК, ЦБ, TASS, e-disclosure TG, smart-lab | история копится вперёд с первого прогона; таксономии кредитных событий нет |
| `v_series_catalog` | описания рядов | рейтингов/эмитентов ВДО нет |

Вывод: **универсум, график и ликвидность уже готовы**; не хватает рейтингов, финансов, событий и точного определения ВДО.

## 3. Инвентарь источников

| Компонент | Endpoint/формат | Auth/доступ | Частота/глубина | Семантика | Ревизии | Лицензия/terms | В репозитории |
|---|---|---|---|---|---|---|---|
| MOEX ISS TQCB | `iss.moex.com/iss/engines/stock/markets/bonds/boards/TQCB/securities.json` JSON | нет | снимок текущей доски | `LISTLEVEL`, `SECTYPE`, `BONDTYPE/BONDSUBTYPE`, `FACEUNIT`, `MATDATE`, `OFFERDATE`, `PUTOPTIONDATE`, `YIELDATPREVWAPRICE` | текущий снимок; история — только наши daily-снимки | MOEX ISS terms | да: `moex_bond_cashflows`, `v_bond_*` |
| MOEX bondization | `/iss/securities/<secid>/bondization.json?limit=unlimited` JSON | нет | полный график на дату | купоны, амортизация, погашение, оферты | `issue_hash` + `updated_at`; старые версии в таблице | MOEX ISS terms | да: `v_bond_cashflow_calendar` |
| Transaq | `transaq_securities`, `transaq_securities_info`, `transaq_trades`, `transaq_quotes` | подписка брокера | событийная лента + снимок каталога | цены/ставки/лоты/номинал; сторона сделки | `FINAL`; история вперёд | брокерское соглашение | да: `v_bond_yield`, `v_bond_liquidity` |
| **ACRA** | `POST https://www.acra-ratings.ru/local/ajax/get_rate_emission.php` JSON | нет | 1 800 rating actions, 1 680 ISIN; 916 активных; 525 активных корпоративных | `rate.title`, `action_name`, `is_withdrawn`, `rating_scale`, `pressRelease.timestamp`, `emission.isin`, `sector`, `issuer` | actions с датой пресс-релиза; повторный снимок нужен для PIT | сайт: материалы IP, распространение без согласия запрещено; нужна юридическая проверка | **нет** |
| Expert RA | `raexpert.ru/ratings/debt_inst/` HTML; `ratings-xlsx-export` POST | нет | страница 200, данные JS-rendered; XLSX-проба вернула только заголовок/«Нет данных» | рейтинги долговых инструментов | не подтверждено | сайт: использование только ознакомительное | **нет** |
| NRA | `ra-national.ru/ratings/` HTML (JetEngine filter) | нет | список организаций/выпусков; WP REST `/wp-json/wp/v2/rating` → 401 `mdra_rest_disabled` | рейтинги организаций/выпусков; per-entity pages | не подтверждено | сайт: материалы IP | **нет** |
| NKR | `nkr.ru` | нет | соединение из среды не устанавливается (`000`) | не проверено | — | не проверено | **нет** |
| e-disclosure | `e-disclosure.ru` карточки/документы; `FileLoad.ashx` | капча/ручной Chrome-профиль для карточек; файлы без cookies | 290 документов / 3 эмитента в пилоте; история документов по разделам | МСФО/РСБУ, аффилированные лица, собрания | sha256 + архив; события — только вперёд | сайт: обязательное раскрытие; условия использования | да: `edisclosure_documents`; коллектор semi-automatic |
| ФНС «Прозрачный бизнес» | `pb.nalog.ru`, `service.nalog.ru/bi.do`, `blocked.do` | сессия/токен; HTML-формы | ежемесячно 25-го (по данным Smart-Lab); автоматическая проба не подтверждена | налоговая задолженность, блокировки счетов | текущее состояние; история не проверена | госуслуга, условия не проверены | **нет** |
| Smart-Lab | RSS/Telegram + статьи | нет | окно 20 постов; статьи — вторичный нарратив | лиды по дефолтам/налоговым долгам, не структурированные данные | вперёд | авторский контент; цитирование с атрибуцией | да: `news_watch` (smartlab) |
| Interfax/RBC/TASS/e-disclosure TG | RSS/Telegram `t.me/s/...` | нет | окна 20–100 постов; история вперёд | кредитные события, дефолты, рейтинговые действия | вперёд | публичные ленты; атрибуция | да: `news_watch` |

## 4. Live-пробы 2026-12-07

### 4.1 MOEX: сколько бумаг и какой сегмент

`GET https://iss.moex.com/iss/engines/stock/markets/bonds/boards/TQCB/securities.json?iss.meta=off&iss.only=securities` — HTTP 200:
- 3 028 строк, 3 024 активных (`STATUS='A'`);
- `LISTLEVEL`: 1 951 × «3», 601 × «2», 472 × «1»;
- `FACEUNIT`: SUR 2 817, USD 136, CNY 57, EUR 16, CHF 2;
- `BONDSUBTYPE`: до погашения 2 372, до put 444, до call 207, бессрочные 1;
- `BONDTYPE`: фиксированный известный 927, флоатер 627, структурная 506, амортизируемая 478, фиксированный неизвестный 263, валютная 198, линкер 9, дисконтная 4.

`LISTLEVEL=3` — **1 951 бумага, 65 % TQCB**. Это максимальная оценка «рыночного» ВДО-сегмента, но не кредитный рейтинг: в уровне 3 есть крупные эмитенты и структурные бумаги.

### 4.2 ACRA: структурированный фид есть

`POST https://www.acra-ratings.ru/local/ajax/get_rate_emission.php` с JSON
`{"text":"","sectors":[],"activities":[],"countries":[],"forecasts":[],"on_revision":0,"rating_scale":0,"rate_from":0,"rate_to":0,"vexel_types":"","issue_type":"","debt_types":"","page":0,"sort":"","count":100}`
— HTTP 200, `application/json`; `count=100` даёт 100 строк на страницу, `total` 1 784–1 800, 18 страниц.

Сводка по 1 800 actions:
- 1 680 уникальных ISIN;
- 916 активных последних рейтингов (без `Отозван`);
- 525 активных корпоративных (`sector='corporates'`);
- активные классы: AAA(RU) 472, AA− 117, A+ 59, AA+ 54, AA 53, A 34, A− 32, BBB+ 27, BBB 17, BBB− 5, BB 5, BB− 3, B+ 4;
- 785 строк с `action_name='Отозван'`;
- поля: `emission.isin`, `emission.series`, `ratePerson.title`, `rate.title`, `action_name`, `is_withdrawn`, `rating_scale`, `pressRelease.date/timestamp/url`, `sector.id`.

**Сверка с нашей вселенной:** 50 случайных активных корпоративных ISIN ACRA → `v_bond_cashflow_calendar`: **49 из 50** найдены (98 %). Один не найден — вероятно, выпуск вне текущего TQCB/графика; это не ошибка join.

**Порог ВДО по ACRA:** если ВДО = рейтинг ≤BB+, активных всего **12** выпусков; если ≤BBB− — **61**; если ориентироваться на `LISTLEVEL=3` — 1 951. Это разные вселенные, и выбор — решение владельца, а не research-догадка.

### 4.3 Expert RA, NRA, NKR

- **Expert RA** `https://raexpert.ru/ratings/debt_inst/` — HTTP 200, 142 557 байт, но таблица рендерится JS; XLSX-экспорт `POST /ratings/ratings-xlsx-export?isSinglePage=1&virtual_date=` с `postData` вернул файл, в котором только заголовок и «Нет данных». Публичного структурированного фида в пробе нет.
- **NRA** `https://www.ra-national.ru/ratings/` — HTTP 200, 1 486 748 байт; это JetEngine-фильтр организаций/выпусков, не таблица рейтингов. `GET /wp-json/wp/v2/rating` и `/wp-json/wp/v2/types` → HTTP 401 `{"code":"mdra_rest_disabled"}`. Per-entity pages (`/organizatsii/...`) есть, но bulk-фида нет.
- **NKR** `https://nkr.ru/` и `https://www.nkr.ru/` — соединение не устанавливается (`curl` code 000) из этой среды; источник не проверен.

### 4.4 Финансы и события

- **e-disclosure**: по research 2026-10-18 — 290 документов по PLZL/SBER/CHMF, карточки/события за капчей, рабочий режим — headed Chrome + сохранённый профиль, владелец решает капчу; `FileLoad.ashx` качается без cookies. Масштабирование на 500+ ВДО-эмитентов не автоматизировано.
- **ACRA press releases**: содержат narrative-метрики (EBITDA, долг/FFO, покрытие, ликвидность), но не структурированную таблицу; извлекать числа регулярками нельзя — нужен NLP/ручная сверка, иначе ошибки.
- **ФНС**: `pb.nalog.ru` → 200, `search-proc.json` без сессии → 500 с токеном; `service.nalog.ru/bi.do`/`blocked.do` → 200 HTML-формы. Автоматическая проба не подтверждена; Smart-Lab описывает ежемесячное обновление 25-го, но это вторичный источник.
- **news_watch**: 16 лент, включая `edisclosure_tg`, `interfax`, `rbc`, `smartlab`; окна 20–100 постов, история копится вперёд; таксономии «дефолт/реструктуризация/пропуск платежа/рейтинговое действие» нет.

## 5. Винтажи и PIT

- **MOEX/Transaq** — daily snapshots; `moex_bond_cashflows` хранит несколько `issue_hash`/`updated_at`, но витрина отдаёт последний; PIT-истории купонов/оферт нет.
- **ACRA** — rating actions с датой пресс-релиза; это лучший из найденных PIT-следов, но API отдаёт текущий снимок, а не гарантированную полную историю. Нужен append-only snapshot с `loaded_at` и повторные пробы +1/+3 дня.
- **e-disclosure** — документы версионируются sha256 и архивом; события — только вперёд, полный текст `event.aspx` за капчей.
- **news_watch** — история только с первого прогона; выпавшее из окна не перечитывается.
- **Вывод:** PIT-ready слоя для ВДО сейчас нет; `v_vdo_issuer` должна нести `as_of`/`loaded_at`/`source`, а не выдавать текущий снимок за исторический.

## 6. Риски и режимы отказа

- **Лицензии:** ACRA/Expert RA/NRA прямо ограничивают распространение материалов; хранить и отдавать агенту полный рейтинговый список без юридической проверки нельзя. Нужен минимальный набор полей + атрибуция + решение владельца.
- **Разные шкалы:** ACRA `AAA(RU)`/`AA-(RU)`/`ru.sf`, Expert RA/NRA — свои шкалы; нельзя сравнивать строки без маппинга и агентства.
- **Отозванные рейтинги:** 785 ACRA actions `Отозван`; если брать последний action без фильтра, можно записать «Отозван» как рейтинг. Нужен `rating_status`.
- **Ловушка вторичных таблиц:** Smart-Lab-обзор БалтЛиза показывает, как «зелёные формулы» скринера скрывают 5,1 млрд налогового долга; вторичные подборки не заменяют первичную отчётность/ФНС.
- **Капча/anti-bot:** e-disclosure, ФНС, NKR; автоматический DAG без владельца не гарантирован.
- **Неполный график:** `v_bond_yield` уже ставит `missing_schedule`, если MOEX опубликовал купоны не до погашения; ВДО-витрина должна наследовать это, а не заполнять пробел купоном.
- **Валюта/номинал:** FX-выпуски — цены в % номинала, оборот в валюте выпуска; не пересчитывать в рубли без курса и оговорки.

## 7. Рекомендация go/no-go

| Решение | Статус | Объём |
|---|---|---|
| Phase 1: `acra_ratings` importer + `v_vdo_issuer` на MOEX/Transaq + ACRA, `rating` nullable, `vdo_candidate`/`vdo_rule`, `as_of`/`source` | **GO** | 3–5 person-days |
| Phase 2: Expert RA/NRA/NKR | **CONDITIONAL** — нужен browser/API reverse + legal | 5–10 person-days на агентство |
| Phase 2: финансы эмитентов из e-disclosure | **CONDITIONAL** — owner-assisted капча + парсинг отчётности | 10–20 person-days на пилот 20–30 эмитентов |
| Phase 2: кредитные события | **CONDITIONAL** — news_watch + таксономия, история вперёд | 5–10 person-days |
| Phase 2: ФНС налоговая задолженность/блокировки | **CONDITIONAL** — сессия/токен, отдельный collector | 5–10 person-days |
| Полный критерий приёмки 1.2 (все финансы/рейтинги/события) в одном PR | **NO-GO** | 25–45 person-days и внешние зависимости |

**Порог принятия Phase 1:** `v_vdo_issuer` отдаёт по каждому TQCB-выпуску `as_of`, `list_level`, `rating`/`rating_agency`/`rating_status` (NULL + причина при отсутствии), `vdo_candidate` с явным правилом, ближайший платёж/оферту, ликвидность; `make mcp-check` зелёный; нет рекомендаций.

## 8. Handoff для Go (Phase 1)

**Статус 2026-12-08:** phase 1 реализуется в ветке `feat/ofz-market-1.2-acra`; спека — [2026-12-08-ofz-market-1.2-acra-vdo-issuer-design.md](../superpowers/specs/2026-12-08-ofz-market-1.2-acra-vdo-issuer-design.md), план — [2026-12-08-ofz-market-1.2-acra-vdo-issuer.md](../superpowers/plans/2026-12-08-ofz-market-1.2-acra-vdo-issuer.md). Из dev-сети ACRA отдаёт WAF 403, поэтому живой импорт рейтингов — staging/owner-assisted; витрина при пустой `acra_ratings` показывает `rating_status='missing'`.

### 8.1 `acra_ratings`

- Транспорт: `POST https://www.acra-ratings.ru/local/ajax/get_rate_emission.php`, JSON, `count=100`, страницы до `total`; `util.HttpClient`/`util.GetJSON` не подходят для POST JSON — нужен `util.HttpClient` с телом и проверкой статуса; тело запроса — константа.
- Таблица `acra_ratings` (`ReplacingMergeTree(loaded_at)`, ключ `(isin, rating_date, rating_agency, action)`):
  `isin`, `issuer`, `sector`, `rating`, `rating_scale`, `action`, `rating_date`, `press_release_url`, `is_withdrawn`, `loaded_at`, `source`.
- Витрина `v_acra_ratings` — последний action по ISIN; `rating_status` (`active`/`withdrawn`/`missing`).
- Импортёр `acra_ratings`: fail-fast на пустой ответ/`total` mismatch; повторный прогон идемпотентен; `series_catalog` не заводится (рейтинг — категориальный атрибут, не числовой ряд); комментарии витрины обязательны.
- Лицензия: минимальные поля + атрибуция; полный список не публиковать без согласования.

### 8.2 `v_vdo_issuer` phase 1

Источники: `v_bond_cashflow_calendar` + `v_bond_yield` + `v_bond_liquidity` + `v_acra_ratings` + `moex` board `LISTLEVEL` (добавить `list_level` в снимок доски/`moex_bond_cashflows`).

Колонки: `as_of`, `secid`, `isin`, `issuer` (из MOEX/bondization/ACRA), `sector`, `board`, `list_level`, `rating`, `rating_agency`, `rating_date`, `rating_action`, `rating_status`, `vdo_candidate`, `vdo_rule`, `maturity_date`, `put_date`, `next_coupon_date`, `next_coupon_value`, `face_value`, `currency`, `turnover`, `trade_count`, `days_since_last_trade`, `quote_age_sec`, `financials_status`, `credit_event_status`, `source`, `updated_at`.

Правило `vdo_candidate` — **только после ответа владельца**. Варианты в handoff:
- A: `list_level = 3` (proxy, 1 951 бумага) — максимальное покрытие, но не кредитный риск;
- B: `rating` ≤ BB+ (ACRA active 12) — строгий high-yield, но неполное покрытие;
- C: `list_level = 3 AND rating IS NULL` + rating ≤ BBB− — гибрид; риск ложных включений/исключений.

`rating IS NULL` — `rating_status='missing'` с причиной (`not_rated_by_acra`, `agency_not_connected`, `withdrawn`), не модельная оценка. `financials_status='not_collected'`, `credit_event_status='not_collected'` в phase 1; отдельные пункты phase 2.

### 8.3 Тесты и приёмка

- httptest-фикстура ACRA JSON (2–3 страницы, withdrawn, missing ISIN), тест пагинации/дедупа/последнего action.
- DDL/view/registry/catalog/DAG/MCP-тесты — по стандарту §14; grant `kimi_reader`; сырые `acra_ratings` и `transaq_*` не выдавать.
- Живая приёмка: число ISIN, покрытие TQCB, 5 сверок рейтинга с сайтом ACRA, `make all`/`make mcp-check`.

## 9. Открытые вопросы владельцу

1. **Определение ВДО:** `LISTLEVEL=3`, рейтинг ≤BB+ / ≤BBB−, или курируемый список? Без ответа `vdo_candidate` будет proxy с явным `vdo_rule`.
2. **Лицензия ACRA:** можно ли хранить/отдавать агенту рейтинги с атрибуцией, или нужен платный канал/письменное согласие?
3. **Приоритет phase 2:** другие агентства, финансы e-disclosure или кредитные события?
4. **Финансы:** достаточно ли phase 1 без финансов (rating + schedule + liquidity), или `v_vdo_issuer` без финансов не принимается?

## 10. Что не проверено

- NKR (сеть), Expert RA structured feed, NRA bulk feed — не подтверждены.
- Полное покрытие ACRA × наша вселенная: проверена выборка 50 ISIN (49 совпало), не все 1 680.
- Финансовые показатели из e-disclosure/ACRA press releases не парсились и не сверялись.
- ФНС-автоматизация, история налоговой задолженности, блокировки счетов — не проверены.
- PIT-история рейтингов: API отдаёт actions, но полнота истории и повторяемость не доказаны; нужен append-only snapshot.
- Лицензии/terms ACRA, Expert RA, NRA, e-disclosure — требуют юридической проверки владельцем.

## 11. Источники и команды

- MOEX ISS TQCB: `https://iss.moex.com/iss/engines/stock/markets/bonds/boards/TQCB/securities.json?iss.meta=off&iss.only=securities` (2026-12-07).
- ACRA: `https://www.acra-ratings.ru/ratings/emissions/`, `POST /local/ajax/get_rate_emission.php` (2026-12-07).
- Expert RA: `https://raexpert.ru/ratings/debt_inst/` (2026-12-07).
- NRA: `https://www.ra-national.ru/ratings/`; `GET /wp-json/wp/v2/rating` → 401 (2026-12-07).
- NKR: `https://nkr.ru/` → curl 000 (2026-12-07).
- e-disclosure: [2026-10-18-edisclosure-research.md](2026-10-18-edisclosure-research.md).
- news_watch: `ARCHITECTURE.md` §6.1, `docs/IMPORTERS.md`.
- Smart-Lab (вторичный, для лидов): [налоги](https://smart-lab.ru/mobile/topic/1367982), [топ-10 A+](https://smart-lab.ru/mobile/topic/1367965), [фактчек БалтЛиза](https://smart-lab.ru/mobile/topic/1371899) (2026-12-07).
- ClickHouse MCP: `v_bond_cashflow_calendar` — 3 000 ISIN / 124 736 строк; `v_bond_liquidity` — 3 046 бумаг (58 ОФЗ / 2 988 корпоративных).
