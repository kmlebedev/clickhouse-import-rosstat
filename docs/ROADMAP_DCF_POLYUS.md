# Дорожная карта: от конвейера статистики к живой DCF-модели Полюса с NAV-прогнозом

> **2026-11-10.** ML-контур (модели, бэктесты, gate, MLflow-клиент, live-проверки) вынесен в [`kmlebedev/bi-ml-models`](https://github.com/kmlebedev/bi-ml-models). Команды `make cpi-*`, `make cb-comp-*`, `make key-rate-model`, `make ml-*`, `make ppi-*` и пути `scripts/models/...` ниже — исторические протоколы приёмки; актуальные команды и model cards — в README нового репозитория. Issue ML-пунктов (`role:ml`) с 2026-11-12 открываются в [`kmlebedev/bi-ml-models`](https://github.com/kmlebedev/bi-ml-models); файлы роадмапов, Project V2 и статусы пунктов остаются здесь, старые URL перенесённых issue редиректят на новые.


**База:** проект [clickhouse-import-rosstat](https://github.com/kmlebedev/clickhouse-import-rosstat), аналитическая практика — [«Золото Q3-2026: итоги и прогноз Q4-2026»](Золото_Q3-2026_итоги_и_прогноз_Q4-2026.md)
**Дата:** 8 октября 2026 г. (обновлено 11 октября 2026 г.: §7.1 — фаза 3, шаг 3: поактивный AISC Полюса калибруется скриптом `scripts/models/polyus/aisc.py` (цель `make dcf-aisc`) и увязывается к групповому AISC, приёмка добавлена; тем же днём — шаг 2: сид `mine_plans` из отчётности Полюса импортёром `dcf_mine_plans` выполнен, `dagu/dcf.yaml` (порядок сид → расчёт стал гарантией расписания) и окно правдоподобных годов плана в сиде; ранее 10 октября — §8.2 колоночная модель разбора PDF, §8.3 включены релизы 4Q/FY 2019–2024, заведена общая витрина `company_financials` — спека [2026-10-10-company-financials-views-design.md](superpowers/specs/2026-10-10-company-financials-views-design.md), §8.1 дефекты (3) и (4) закрыты, фаза 2 обновлена)
**Сопутствующие документы:** [ARCHITECTURE.md](../ARCHITECTURE.md) (паттерны и схемы БД), [AGENTS.md](../AGENTS.md) (инструкции для AI-ассистентов), [ROADMAP_DCF_METALS.md](ROADMAP_DCF_METALS.md) (металлурги CHMF/MAGN/NLMK в общей витрине), [GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md) (данные и аналитические витрины для обновления тезисов по золоту: оценка полезности проекта, пробелы WGC/FedWatch/EIA, токен-экономия прогнозных сессий)
**Реестр и трекер:** [ROADMAP_INDEX.md](ROADMAP_INDEX.md) — слаги, владение пунктами, составной ID и правила GitHub-трекера.

---

## 1. Целевая постановка

Превратить ETL-проект в **аналитический контур замкнутого цикла**:

> Источники → ClickHouse (сырые ряды + витрины) → MCP-доступ для Kimi → регулярный сценарный прогноз золота → DCF → NAV акции PLZL → журналирование прогнозов и проверка точности.

Статья Q3-2026 уже содержит методологическое ядро: сценарную рамку с вероятностями (бычий 25% / базовый 40% / медвежий 35%), календарь триггеров (FOMC 9 декабря, CPI 10 ноября, истечение запрета на экспорт дизеля 1 ноября), дашборд верификации с порогами (crack spread >$50, запасы дистиллятов EIA, шансы FedWatch >80%) и практику проверки прошлых прогнозов. Дорожная карта институционализирует это: каждый индикатор из «дашборда верификации» становится таблицей в БД, каждый триггер — записью в календаре событий, каждый прогноз — версией в журнале.

---

## 2. Gap-анализ: что есть и чего не хватает для DCF Полюса

### 2.1 Уже покрыто текущими импортёрами

| Блок DCF | Данные | Таблица в БД |
|---|---|---|
| Ставка дисконтирования (RF-нога) | Ключевая ставка ЦБ РФ, RUONIA | `cbr_key_rate`, `cbr_ruania` |
| FX-трансляция | Курс USD/RUB ЦБ | `cbr_currency_usd` |
| Золото (рублёвая нога) | Учётные цены ЦБ на золото | `cbr_gold` |
| Инфляция РФ (эскалация затрат) | ИПЦ месячный/недельный | `rosstat_ipc_mes`, `rosstat_ipc_weeks` |
| Бюджетный канал (нефть/золото) | Исполнение федбюджета | `minfin_fed_bud_mes` |
| Операционка Полюса | Datapacks FY2025, 1H2025 (в т.ч. из PDF), котировки с investing.com | `databook_polyus`, `company_financials` (PDF-отчёты, пакет `polyus/`), `stock_prices`; витрины `v_company_operating`, `v_company_financials` |

### 2.2 Чего не хватает — карта пробелов

Столбец «Источник» описывает **способ доставки ряда** в контур по состоянию на 2026-10-10 (пересмотр: datasource-first, см. §11.5). «Ручной ввод» — ряд без открытого API, пока не закрыт WebBridge-импортёром (фаза 5).

| Блок DCF | Нужный ряд | Источник | Почему критично |
|---|---|---|---|
| **Цена золота (USD)** | Спот XAU/USD дневной, LBMA AM/PM fix | datasource `GC=F` (в сессии — как есть); исторический базлайн — готовый импортёр `gold`; **Nasdaq Data Link снят с критического пути** | Главный драйвер выручки; `cbr_gold` — рублёвая производная, для DCF нужен долларовый первоисточник |
| **Ставка ФРС** | Fed Funds effective + таргет-диапазон, dot plot | datasource `fred` (FEDFUNDS, DFEDTARU/L); импортёр `fred` — исторический базлайн | Ставка ФРС — «главный медвежий фактор» для золота |
| **Реальные доходности** | 10y TIPS (DFII10), 10y Treasury (DGS10) | datasource `fred`; импортёр `fred` — исторический базлайн | Классический фактор золота (обратная корреляция) |
| **Доллар** | DXY / индекс широкого доллара (DTWEXBGS) | datasource `DX-Y.NYB` (yahoo) / `fred` (DTWEXBGS) | Пороги из модели: DXY 101/102/103+ |
| **Инфляция США** | CPI, PPI, PCE, NFP, инфляционные ожидания (5y5y, T5YIE) | импортёры `bls`/`bea` — исторический базлайн; datasource `fred` — первичный для сессии | Дизельный канал → CPI → ставка; календарь релизов задан в статье |
| **Дизельный канал** | Запасы дистиллятов США (еженед.), crack spread ULSD, загрузка НПЗ | crack — datasource `HO=F` (yahoo); запасы дистиллятов — **ручной ввод** в `macro_series` (`source='manual'`) до WebBridge-импортёра (фаза 5) | Ключевой опережающий индикатор модели (лаг к CPI 8–16 недель) |
| **ETF-потоки и спрос ЦБ** | Месячные потоки ETF (тонны, $), покупки центробанков | **Go-импортёры `wgc`** ✅ реализованы 2026-10-11 (пакет `wgc/`, `dagu/wgc.yaml`, витрины `v_gold_etf_flows` и `v_cb_gold_dynamics`; follow-up фазы 3 [docs/GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md)); ручной ввод / WebBridge — фолбэк (фаза 5) | «Пол потоков» $4,000 |
| **Рыночные ожидания ставки** | Вероятности FedWatch (CME) | **Ручной ввод / WebBridge** (фаза 5); Go-импортёр `fedwatch` не планируется | Пороги: >65%, >80% как сценарные переключатели |
| **Консенсус банков** | Целевые цены GS/JPM/HSBC/UBS/Citi + даты пересмотра | Ручной ввод / новостной парсинг | Таблица `gold_forecasts` |
| **Котировки PLZL** | Дневные OHLCV, капитализация, free float | `moex_iss` ✅ (готов 2026-10-09; у datasource `PLZL.ME` пуст) | NAV ↔ рыночная цена, расчёт upside/downside |
| **Модель Полюса** | Производство (koz), TCC, AISC, capex, net debt, дивиденды, guidance | Datapacks/презентации IR (парсинг реализован — пакет `polyus/`: `databook_polyus`, PDF-отчёты → `company_financials`) | Прямые входы DCF; агенту доступны через витрины `v_company_financials`, `v_company_operating` |
| **Бюджетное правило РФ** | Операции ФНБ (покупки/продажи золота Минфином), отсечка $59 | Минфин (ежемесячные объёмы операций) | «Скрытая асимметрия» из раздела 6 статьи |

---

## 3. Целевая модель данных

Канонические DDL — в [ARCHITECTURE.md](../ARCHITECTURE.md) §6.2 (единый источник истины, здесь не дублируются). Ключевые сущности:

- **Сырые ряды:** `macro_series` (FRED/EIA/WGC/CME + ручные ряды с `source='manual'`), `gold_prices`, `gold_forecasts` (версионированный консенсус + собственные сценарии), `events_calendar` (ядро оркестрации).
- **Модель:** `model_runs` (каждый пересчёт NAV — версия с триггером, сценариями, обоснованием), `forecast_log` (прогноз vs факт — автоматизация рубрики «проверка прошлого прогноза»).
- **Рыночный слой:** `news_events`, `index_weights`, `dividend_events`, `ofz_curve`, `mmf_aum`, `tax_events`.
- **Ресурсная база и peers:** `reserves_assets`, `reserves_dynamics`, `license_events`, `peers_nav`.
- **Sum-of-parts и price decks:** `mine_plans`, `nav_by_asset`, `price_decks`, `regime_states`.
- **Витрины для агента:** `v_model_inputs` (срез входов DCF одной строкой), `v_gold_dashboard` (дашборд верификации с флагами порогов), `v_forecast_accuracy`, `v_peers_comparison` (P/NAV по сектору), `v_gold_attribution` (GRAM-разложение); метрики компаний сектора — `v_company_financials` (разрешённое значение), `v_company_metric_sources` (все версии, включая проигравшую), `v_company_operating` (операционка по активам; схема общая для золотодобычи и металлургов, наполнена пока Полюсом — [docs/ROADMAP_DCF_METALS.md](ROADMAP_DCF_METALS.md)).

---

## 4. Дизайн DCF-модели Полюса

### 4.1 Структура (rev.2 — sum-of-parts)

```
NAV = Σ_asset NPV(LOM-план актива) − NetDebt − корп.затраты + опционность ресурсов вне LOM
Для каждого актива (Олимпиада, Благодатное, Вернинское, Наталка, Сухой Лог, …):
  FCF_t = Production_t(koz) × (Gold_deck_t − AISC_t) − НДПИ_t − налоги − capex_t ± ΔWC
  НДПИ = база + 10% × max(GoldPrice − 1900, 0)   ← ценовая надбавка, действует с 2025
  конец LOM: хвост closure_costs (отрицательный); perpetual TV у рудника НЕТ
Equity NAV/акция = (Σ NPV_активов − NetDebt) / shares; дивиденды приостановлены до 2030
```

Ключевые отличия rev.2 от первичной схемы: (1) модель считается **по активам** на life-of-mine планах (`mine_plans`), а не по компании в целом; (2) терминальная стоимость — отрицательный хвост закрытия, ресурсы вне LOM — опционно по EV/oz со стадийными haircut'ами; (3) ставка — двухконтурная (см. §13.1); (4) NAV считается на трёх price deck'ах (`price_decks`).

### 4.2 Ключевые связи макро → модель

| Макропараметр | Вход в модель | Источник ряда |
|---|---|---|
| Сценарная цена золота (прогноз $4,000–4,600, Q4-2026) | Выручка, основной сценарный рычаг | `gold_forecasts` (own) + `gold_prices` (факт) |
| USD/RUB | Трансляция рублёвых затрат в USD-себестоимость; чувствительность маржи | `cbr_currency_usd` |
| Ключевая ставка ЦБ / кривая ОФЗ | Локальный контур ставки (для RU-инвестора) | `cbr_key_rate`, `ofz_curve` |
| Ставка ФРС / реальные доходности | Драйвер сценарной вероятности золота; мировой дисконт | `macro_series` (FRED) |
| ИПЦ РФ | Эскалация TCC/AISC (зарплаты, ГСМ, взрывчатка) | `rosstat_ipc_mes` |
| Дизельный crack (двойная роль!) | 1) индикатор инфляции США → ставка → золото; 2) прямой драйвер рублёвых топливных затрат Полюса | datasource `HO=F`; запасы дистиллятов — `macro_series` (`source='manual'`) |
| Brent | Прокси дизельного канала + бюджетное правило РФ (отсечка $59 → операции ФНБ с золотом) | `stock_prices`/новый ряд |

### 4.3 Выходы

- NAV/акция по трём сценариям **× трём price deck × двум ставкам** + вероятностно-взвешенная;
- **NAV-матрица чувствительности**: золото ($3,750–5,000, шаг $250) × USD/RUB (75–110) × ставка (±200 б.п.) — публикуется как Grafana-таблица;
- NAV- и EBITDA-бета к цене золота (рычаг);
- upside/downside к рыночной цене PLZL (MOEX ISS);
- журнал `model_runs` — полная история пересмотров с обоснованиями.

---

## 5. MCP-интеграция с Kimi

### 5.1 Готовый сервер — не писать свой

Официальный [mcp-clickhouse](https://github.com/ClickHouse/mcp-clickhouse) покрывает нужный минимум: `list_databases`, `list_tables`, `run_select_query`. Альтернатива — [Altinity MCP](https://github.com/Altinity/altinity-mcp) (написан на Go; есть JWE-аутентификация и OpenAPI-режим).

### 5.2 Рекомендуемая конфигурация

```bash
# Docker, HTTP-транспорт, токен-авторизация, read-only
docker run -d --name ch-mcp \
  -e CLICKHOUSE_HOST=clickhouse -e CLICKHOUSE_PORT=8123 \
  -e CLICKHOUSE_USER=kimi_reader -e CLICKHOUSE_PASSWORD=*** \
  -e CLICKHOUSE_MCP_SERVER_TRANSPORT=http \
  -e CLICKHOUSE_MCP_AUTH_TOKEN=<uuid> \
  -p 8000:8000 mcp/clickhouse
```

Правила безопасности:

1. Отдельный пользователь `kimi_reader` в ClickHouse: **только SELECT**, только база витрин; сырые таблицы и системные — закрыть.
2. MCP-сервер **строго read-only** — запись прогнозов (`model_runs`, `forecast_log`) делает не агент через MCP, а отдельный ingest-endpoint/скрипт по итогам сессии (контроль качества данных).
3. Токен в env, не в коде.

### 5.3 Чтобы агент понимал данные

- `COMMENT ON TABLE`/`COMMENT ON COLUMN` для каждой витрины — MCP отдаёт комментарии в `list_tables`, это и есть «документация для Kimi»;
- сниппет-шпаргалка (skill/prompt) с описанием модели: где лежат входы DCF, как считается NAV, какие пороги у триггеров, формат записи прогноза;
- представления с человекочитаемыми именами (`v_*`), чтобы агент не строил запросы по сырым таблицам.

---

## 6. Оркестрация обновлений: календарь + новости

### 6.1 Календарный контур

`events_calendar` наполняется один раз на квартал из известных расписаний (CPI 14 окт, PPI 15 окт, FOMC 28 окт и 9 дек, NFP 6 ноя / 4 дек, EIA — каждая среда, WGC GDT — конец октября, запрет дизеля — 1 ноя, совет директоров ЦБ РФ, отчётности Полюса). Планировщик:

- **ежедневный ETL** (cron → `make run` с фильтром `CLICKHOUSE_IMPORT_STAT` по дневным источникам: золото, DXY, USDRUB, crack, PLZL);
- **еженедельный**: по средам — EIA (запасы дистиллятов) и недельный ИПЦ Росстата (день недели сверить с календарём Росстата);
- **по событию**: в день `event_date` запускается соответствующий импортёр + сессия Kimi «обнови прогноз»: агент читает свежий релиз через MCP, сверяет с порогами из `events_calendar`, пересчитывает сценарные вероятности → новая запись `model_runs` → обновлённый NAV.

### 6.2 Новостной контур (в моменте)

1. **Простой (стартовый):** ручной триггер — новость в чат («запрет на дизель продлён», «FOMC повысил на 25 б.п.»), агент по MCP подтягивает текущие данные, пересчитывает сценарии и NAV, пишет в `model_runs` с `trigger_type='news'`.
2. **Продвинутый (фаза 5):** импортёр `news_watch` — RSS/парсинг ключевых лент (ЦБ РФ, Минфин, ФРС, WGC, EIA, IR Полюса) в `news_events`; свежие события сами становятся триггерами сессии пересчёта.

### 6.3 Петля обратной связи

После каждой контрольной даты агент сверяет `forecast_log.predicted` с фактом — «проверка прошлого прогноза» становится автоматической метрикой точности, её динамика — отдельной панелью Grafana. Ошибки атрибутируются к факторам GRAM (ставка / потоки / риск / импульс) через `v_gold_attribution`.

---

## 7. Фазы и сроки

| Фаза | Срок | Содержание | Результат |
|---|---|---|---|
| **0. Гигиена** | неделя 1 | Ротация утёкших паролей, лицензия, docker-compose (ClickHouse + Grafana + importer + mcp-clickhouse), `kimi_reader` read-only | Безопасная воспроизводимая инфраструктура |
| **1. Данные для золота** | недели 1–3 | Исторический базлайн: `fred` (FEDFUNDS, DFII10, DGS10, DTWEXBGS, CPI/PPI через FRED) — ✅ готов 2026-10-08 (35 092 строки, 6 серий); `bls` (CPI, безработица, NFP, зарплата, PPI, JOLTS) и `bea` (PCE, NIPA T20804) — ✅ код и тесты 2026-10-09, `bea` ждёт `BEA_API_KEY` для живого прогона; `moex_iss` (PLZL OHLCV) — ✅ готов 2026-10-09 (4330 торговых дней с 2010-01-11; DAG `dagu/moex.yaml`); `gold` (MOEX GOLDFIXME ÷ курс ЦБ, производная цена) — ✅ готов 2026-10-08 (553 дня; DAG `dagu/gold.yaml`); `ofz_curve` (RGBI история с 2010 + G-curve 1y/3y/5y/10y снимком текущего дня) — ✅ готов 2026-10-09; `dividend_events`, `mmf_aum`. **Статус `fred`/`bls`/`bea`/`gold` — исторический базлайн + Grafana + верификация; первичный источник мировых данных для прогнозной сессии — datasource (Kimi Code: `kimi-datasource`; Kimi Work: Global Finance Data/IMF).** Go-импортёры `lbma_gold` (закрыт `GC=F`) и `fedwatch` — **вычеркнуты из плана** (ручной ввод / WebBridge, фаза 5), а `wgc` — ✅ **реализован 2026-10-11** (пакет `wgc/`, `dagu/wgc.yaml`, витрины `v_gold_etf_flows` и `v_cb_gold_dynamics`; follow-up фазы 3 [docs/GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md)); `eia` (запасы дистиллятов WDISTUS1 + загрузка НПЗ WPULEUS3) — ✅ **реализован 2026-10-11** (фаза 2 [docs/GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md): EIA API v2, `dagu/eia.yaml` по средам, витрина `v_eia_petroleum`); crack остаётся за datasource `HO=F` в сессии | `macro_series`, `gold_prices`, котировки PLZL, кривая ОФЗ; все «мировые» пороги — в БД |
| **2. Семантика + MCP** | неделя 3 | ✅ `events_calendar` Q4-2026 (сид `sql/events_calendar_q4_2026.sql`); ✅ View `v_model_inputs` (один SELECT = входы DCF); ✅ `v_gold_dashboard` (дашборд верификации с флагами); ✅ `v_events_calendar`; ✅ COMMENT-документация витрин; ✅ общая витрина метрик компаний `company_financials` + `v_company_financials` / `v_company_metric_sources` / `v_company_operating` с комментариями и грантом `kimi_reader` (импортёр `company_views`, §8.1 дефекты 3 и 4 закрыты); ✅ каталог рядов Полюса в `series_catalog` (37 строк, source `polyus`/`polyus_datapack`); ✅ плагин `gold-nav` (skill «сценарная сессия» + `/gold-nav:session`; код в отдельном репозитории, живая приёмка не выполнена); ❌ mcp-clickhouse в HTTP-режиме с токеном (read-only `kimi_reader`) — ✅ **сделано 2026-10-10**: сервис `ansible/roles/mcp_clickhouse (rosstat-infra)` слушает `127.0.0.1:8000`, Bearer-токен обязателен, читает витрины от `kimi_reader`; наружу не опубликован, TLS/Caddy — отдельная фаза; ✅ ingest-endpoint с Bearer-токеном для записи `model_runs` (`cmd/ingest`); ❌ тестовая сессия «дай срез входов DCF» — не проведена | Kimi читает БД через MCP; контур «прогноз за одну сессию» установлен одной командой |
| **3. DCF-движок** | недели 4–6 | ✅ **шаг 1 (таблицы + ядро LOM-NAV + `v_dcf_assumptions`) выполнен 2026-10-10**; ✅ **шаг 2 (сид `mine_plans` из отчётности Полюса — импортёр `dcf_mine_plans`) выполнен 2026-10-11**; ✅ **шаг 3 (поактивный AISC поверх Go-сида — `scripts/models/polyus/aisc.py`, цель `make dcf-aisc`) выполнен 2026-10-11** (применяется вручную, в DAG не входит); ⏳ **шаг 4 — модель выпуска Полюса** (спека/план [docs/plans/POLYUS_OUTPUT_MODEL_PLAN.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/plans/polyus-output-model.md): единый источник выпуска, `ALLUVIALS`, атрибуция ОПР, по-годичный профиль — пробелы №5/№8/№9); ❌ остаток: `reserves_*` + peers + стадийные haircut'ы ресурсов вне LOM; эскалация AISC/TCC по ИПЦ РФ; рублёвый NAV (`usdrub_path`); обнуление дивидендов до 2030; мост NAV → цена акции; NAV-матрица в Grafana; автоматическая доставка AISC-сида | Первый версионированный NAV с сценариями |
| **3a. Market valuation & flows** | после фазы 3 | Пункты `analytics-index-weights` (веса IMOEX, `v_index_weights`, вес PLZL и ребалансировки) и `analytics-rotation-signal` (`v_market_valuation`/`v_rotation_signal`, earnings yield покрытого basket против ОФЗ10); первый срез — покрытый basket, coverage ratio публикуется; issues [#171](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/171), [#172](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/172) | Режимный сигнал «акции vs ОФЗ» и механический спрос на PLZL |
| **4. Цикл прогноза** | недели 6–8 | Календарные cron-сессии; `regime_states` (HMM) и согласование вероятностей с режимом; годовой отчёт о запасах (март) как триггер пересчёта; автоверификация прогнозов | Прогноз обновляется регулярно и по событиям |
| **5. Автономность** | квартал | `news_watch` + `sentiment_index`; парсинг FedWatch, а WGC ETF-потоки — ✅ Go-импортёр `wgc_etf_flows` (2026-10-11, витрина `v_gold_etf_flows`; follow-up фазы 3 [docs/GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md)); алерты Grafana (crack >$50, FedWatch >80%, закрытие недели <$3,950); алерты на смену веса PLZL в IMOEX, налоговые законопроекты, разворот ставки ЦБ; `v_peers_comparison` + алерт «дислокация P/NAV»; `v_gold_attribution`; ML-ансамбль как конкурентный трек прогноза (DM-тест против экспертного) | Система сама сигнализирует о необходимости пересчёта |

### 7.1 Фаза 3, шаги 1–2 — расчётное ядро LOM-NAV + сид `mine_plans` — ✅ выполнены 2026-10-10 / 2026-10-11

Два законченных среза фазы 3: (шаг 1) новое расчётное ядро LOM-NAV и (шаг 2) сид входов `mine_plans` из отчётности Полюса. Приёмка шага 1 — ниже; приёмка шага 2 — сразу за ней.

**Спека:** [docs/superpowers/specs/2026-10-10-dcf-engine-core-design.md](superpowers/specs/2026-10-10-dcf-engine-core-design.md). **План:** [docs/superpowers/plans/2026-10-10-dcf-engine-core.md](superpowers/plans/2026-10-10-dcf-engine-core.md).

Первый законченный срез фазы 3: новый пакет `dcf/` заводит таблицы `mine_plans`, `price_decks`, `nav_by_asset` (DDL §6.2 ARCHITECTURE.md, копии в `dcf/schema.go`), считает sum-of-parts LOM-NAV по активам и пишет `nav_by_asset`; агент видит результат через витрину `v_dcf_assumptions`. Подробности реализации — [ARCHITECTURE.md](../ARCHITECTURE.md) §6.1 (импортёр `dcf_engine`), §6.3 (витрина), §6.4 (конвенция и что из неё не реализовано).

**Два дефекта плана, найденные при исполнении и исправленные (код под неверный эталон не подгонялся):** (1) эталон LOM-NPV в плане 795.95 млн USD посчитан с двумя ошибками (capex 50 трактован как 50 тыс. вместо 50 млн; НДПИ в году 2 вычтен дважды) — корректный эталон 767.0 млн USD (229+279+259); без правки NPV систематически завышался бы на capex-член и НДПИ. (2) Условный тест «на одногодичном плане `local < industrial`» был бы вечно красным: ставка дисконтирует по НОМЕРУ года плана, на единственном году множитель `1/(1+rate)^0 = 1`, и контуры неразличимы — проверка контуров вынесена в отдельный многолетний тест.

**Живая приёмка 2026-10-10** (локальная dev-БД, ClickHouse 26.10.1.1853, `:8123`; до прогона `mine_plans`/`price_decks`/`nav_by_asset` пусты, `gold_prices` — 554 строки).

1. `make all` — зелёный: `0 issues.` (gofmt + golangci-lint), `go vet ./...` без замечаний, `go test -race ./...` — все пакеты `ok` (в том числе `dcf`), сборки `build/clickhouse-import-rosstat` (linux/amd64) и `build/ingest` прошли.

2. Пустой `mine_plans`, без `DCF_RUN_ID`:

```
level=warning msg="mine_plans пуст: сид LOM-планов — отдельный пункт роадмапа (docs/ROADMAP_DCF_POLYUS.md, фаза 3); расчёт пропущен, записано 0 строк"
level=info  msg="Imported 0 rows of dcf_engine"
```

3. Фикстура — 3 актива × 3 года (2026–2028) в `mine_plans`, вставленные SQL-ом под пользователем `default` (`make ch-sql`); `price_decks` оставлена пустой, её сеет движок:

```sql
INSERT INTO mine_plans (company, asset, year, production_koz, grade_gpt, tcc, aisc, capex_sustaining, capex_project, closure_costs) VALUES
('PLZL','OLIMPIADA',2026,1400,1.0,450,950,120,60,0), ('PLZL','OLIMPIADA',2027,1350,1.0,460,960,120,0,0), ('PLZL','OLIMPIADA',2028,1300,1.0,470,970,100,0,-60),
('PLZL','BLAGODATNOYE',2026,600,0.9,500,1000,60,40,0), ('PLZL','BLAGODATNOYE',2027,580,0.9,510,1010,60,0,0), ('PLZL','BLAGODATNOYE',2028,560,0.9,520,1020,50,0,-30),
('PLZL','KURANAKH',2026,450,1.0,700,1200,40,20,0), ('PLZL','KURANAKH',2027,420,1.0,710,1210,40,0,0), ('PLZL','KURANAKH',2028,400,1.0,720,1220,35,0,-20);
```

4. `DCF_RUN_ID=$(uuidgen | tr A-Z a-z) make import STAT=dcf_engine` → `Imported 18 rows of dcf_engine` = 3 актива × 3 дека × 2 контура. Сид деков (строки сида печатаются только на прогоне, где `price_decks` пуста) снят из БД: `spot_flat = 4126.34 USD/oz` (последняя `gold_prices.venue='moex_fix_usd'`), `consensus_lt = 3000.00`, `own_scenario = 4600.00`, год — **2026** (текущий).

5. SQL-проверки (под `default`): `SELECT deck, contour, count() FROM nav_by_asset FINAL GROUP BY deck, contour ORDER BY deck, contour` — ровно **6 групп** (`consensus_lt`/`own_scenario`/`spot_flat` × `industrial`/`local`), каждая по 9 строк: 3 прогона этой приёмки × 3 актива; ни одна комбинация «дека × контур» не схлопнута ключом. `SELECT asset, deck, contour, npv_usd_mln, discount_rate, nav_total_usd_mln FROM v_dcf_assumptions ... ORDER BY deck, contour, asset` — значения соразмерны и сходятся с суммой по группе, `discount_rate` = 0.05 у `industrial` и 0.16 у `local`. Контрольные числа самого свежего прогона:

| deck | contour | OLIMPIADA | BLAGODATNOYE | KURANAKH | `nav_total_usd_mln` |
|---|---|---|---|---|---|
| `consensus_lt` | `industrial` | 2 536.00 | 1 034.00 | 700.50 | 4 270.50 |
| `consensus_lt` | `local` | 2 536.00 | 1 034.00 | 700.50 | 4 270.50 |
| `own_scenario` | `industrial` | 4 552.00 | 1 898.00 | 1 348.50 | 7 798.50 |
| `own_scenario` | `local` | 4 552.00 | 1 898.00 | 1 348.50 | 7 798.50 |
| `spot_flat` | `industrial` | 3 955.19 | 1 642.23 | 1 156.67 | 6 754.09 |
| `spot_flat` | `local` | 3 955.19 | 1 642.23 | 1 156.67 | 6 754.09 |

Контрольное число сверено независимо на цене сида `spot_flat = 4126.3426` USD/oz и формуле `npvLOM` (`dcf/model.go`) при `defaultParams` (база НДПИ 0, налог 0, ΔWC 0, ИПЦ пуст, ставка не действует при `yearIndex = 0`). План OLIMPIADA 2026: `production_koz = 1400`, `aisc = 950`, `capex_sustaining = 120` млн, `capex_project = 60` млн:

```
ndpiPerOz = 0.10 × max(4126.3426 − 1900, 0)        = 222.6343 USD/oz
НДПИ      = 1400 koz × 222.6343 USD/oz             = 311 687.96 тыс USD
выручка   = 1400 koz × (4126.3426 − 950) USD/oz    = 4 446 879.65 тыс USD
capex     = (120 + 60) млн USD                     = 180 000 тыс USD
FCF       = выручка − НДПИ − capex                 = 3 955 191.68 тыс USD = 3 955.1917 млн USD
NPV       = FCF / 1000 / (1 + rate)^0              = 3955.1917 млн USD
```

Наблюдено в витрине `3955.19` — сходится до копеек округления. Затраты (`aisc = 950` USD/унц) в план уже в USD/унц, поэтому эскалация ИПЦ их не меняет (ИПЦ пуст), а capex и хвост закрытия заданы в млн USD и приводятся множителем `thousand` — именно поэтому в числителе выше capex стоит 180 000 тыс USD, а не 180. Два контура совпали, потому что в фикстуре цена дека и план — это ОДИН год (2026): ставка в `npvLOM` дисконтирует по НОМЕРУ года плана, `1/(1+rate)^0 = 1`, и годы 2027–2028 пропущены (дек 2026 года — второй дефект плана, исправленный в тестах многолетним планом). **Контуры в витрине различимы только когда годы плана пересекаются с годами дека; на фикстуре пересечение одно, поэтому их равенство — верный результат формулы, а не дефект витрины.** Этим закрыт отложенный minor шага витрины: оконный итог сходится с суммой `npv_usd_mln` по группе.

6. `make mcp-check` → **ПРОВЕРКА ПРОЙДЕНА**: витрина `v_dcf_assumptions` видна агенту и читается через `run_query`, `SELECT count() FROM nav_by_asset` под `kimi_reader` → `ACCESS_DENIED (497)` — сырая таблица закрыта.

7. Фикстура после прогона удалена (`ALTER TABLE ... DELETE` в `mine_plans`/`price_decks`/`nav_by_asset`), dev-БД возвращена в исходное состояние по данным: все три таблицы снова пусты (`gold_prices` не трогалась — 554 строки). Сами таблицы и витрина остаются: прогон их создаёт, и это нормальное состояние dev-БД после первого запуска движка.

**Живая приёмка 2026-10-11 — Фаза 3, шаг 2: сид `mine_plans` из отчётности Полюса — ✅ выполнен** (импортёр `dcf_mine_plans`; [ARCHITECTURE.md](../ARCHITECTURE.md) §6.1, план [docs/superpowers/plans/2026-10-11-mine-plans-seed.md](superpowers/plans/2026-10-11-mine-plans-seed.md)). Сид заводит LOM-планы 6 активов из 8 и расширяет сид `price_decks` движка на ВСЕ годы планов, а не на текущий год.

1. `make import STAT=dcf_mine_plans` → **`Imported 87 rows`**. Состав: Olimpiada 10, Blagodatnoye 13, Natalka 24, Verninskoye 15, Kuranakh 15, Sukhoi Log 10 лет (24 — самый длинный горизонт, Наталка). `TITIMUKHTA` и `ZAPADNOYE` **пропущены с warn**: их `Total Dore gold output` в датапаке равен нулю (россыпная добыча учтена отдельной таблицей `ALLUVIALS`), и ноль на месте факта занизил бы NPV — правило «нет пригодного факта — не пишем строку» даёт 6 активов из 8.

2. `DCF_RUN_ID=<uuid> make import STAT=dcf_engine` → **`Imported 36 rows`** = 6 активов × 3 дека × 2 контура. Сид `price_decks` теперь ставит цену на **все** годы планов: деки покрывают **2025…2048 (24 года)** для всех трёх деков — горизонт самого длинного плана (Наталка). Это и перекрывает годы Сухого Лога (план в будущем, профиль с 2028).

3. **На `own_scenario`/`industrial`** NAV (млн USD): Sukhoi Log **54 887.4** (45.5 % от суммы), Olimpiada 29 761.2, Natalka 16 608.2, Blagodatnoye 10 848.7, Kuranakh 5 197.6, Verninskoye 3 435.3.

4. **`local`-контур строго НИЖЕ `industrial` в каждом деке** (например, `own_scenario`: `industrial` 120 738.4 против `local` 77 653.7 млн USD — суммарный NAV рудников) — расхождение контуров ставки видно, потому что деки многолетние. Одногодичный дек его бы спрятал: на единственном году `1/(1+rate)^0 = 1`, и контуры совпали бы (дефект, найденный на шаге 1).

5. `make mcp-check` → **ПРОВЕРКА ПРОЙДЕНА**: агент читает 36 строк через `v_dcf_assumptions`; сырые `mine_plans`/`nav_by_asset` остаются закрытыми (`ACCESS_DENIED`). Каталог рядов сида (8 записей, source `dcf_mine_plans`, частота `A`) виден агенту в `v_series_catalog`.

6. **Порядок «сид → расчёт» теперь гарантия расписания, а не только порядок ручных команд** (Finding 3 финального ревью): добавлен `dagu/dcf.yaml` (`type: chain`, понедельник 11:29 МСК) с шагами `dcf_mine_plans` → `dcf_engine`. `type: chain` исполняет шаги строго по порядку, поэтому «сид раньше расчёта» (README, ARCHITECTURE §6.1, комментарий `dcf/mine_plans_import.go`) наконец обеспечен тем же файлом, что запускает оба шага. `dagu validate dagu/dcf.yaml` — OK. Сам `DCF_RUN_ID` в расписании не задаётся: это параметр разового прогона, поэтому DAG печатает тело `POST /v1/model_run`, а связанный прогон делается вручную.

7. **Мусорный год плана больше не проходит молча** (Finding 1 финального ревью): год вне окна `[minPlanYear, maxPlanYear)` = `[2000, 2100)` (`dcf/seed.go`) не сеется (`planYears` отбрасывает его с `log.Warnf`) и не считается покрытым (`planYearSet`/`uncoveredPlanYears` в `dcf/coverage.go`). План из одного «2100» падает ошибкой до расчёта: на ПУСТОЙ `price_decks` — `seedPriceDecks` с пустым горизонтом, на уже засеянной (в т. ч. мусорным годом) — `checkYearCoverage` (все валидные годы отсутствуют → ошибка), то есть молчаливого успеха с бессмысленным NAV нет ни в одном случае. Тесты — `TestPlanYearsRejectsImplausibleYear` (`dcf/seed_test.go`), `TestUncoveredPlanYearsJunkYear` (`dcf/coverage_test.go`).

**Остаток фазы 3** (этим шагом не делалось):

- **дефекты данных Полюса из публикации 2026-11-01 — 🔶 в работе** (пункт `phase-3-remaining-data-defects-2026-11`, issue [#484](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/484); спека [2026-11-01-polyus-data-defects-design.md](superpowers/specs/2026-11-01-polyus-data-defects-design.md), план [2026-11-01-polyus-data-defects.md](superpowers/plans/2026-11-01-polyus-data-defects.md)): годовой факт в `dcf_mine_plans` читается по точной дате `makeDate(year + 1, 1, 1)` (FY2024 → `2025-01-01`), а не по `toYear(date)`; метки блоков датапака нормализуются (`VERNINSKOYE**` → `VERNINSKOYE2`), неизвестный блок и дубли ключа — ошибка разбора; staging `databook_polyus` очищается и импортируется заново (на staging 208 устаревших строк `TITIMUKHTA` после 2020; приёмка после reimport — у `TITIMUKHTA` после 2020 нет **ненулевых** значений, нулевые полугодовые строки пишет чистый датапак). **Решения:** 2H25-отчёт и 1H26-датапак/метрики — отдельные follow-up ниже, в объём этого пункта не входят;
- **2H25-отчёт Полюса — ⏳ отдельный follow-up:** `polyus/pages.go` (`2026_03_16_2h25-_-tu-mda-eng.pdf`) остаётся `Enabled: false`; нужен разбор двухшапочной таблицы. Новых периодов документ не даёт — только перекрёстную проверку 2025H2; issue не заведён;
- **1H26-датапак и метрики — ⏳ отдельный follow-up:** `adjusted_ebitda`, `net_debt_including_derivatives`, `operating_profit`, `cash_and_cash_equivalents` в `v_company_financials` заканчиваются 2024H2; KPI-релиз 1H26 этих строк не содержит, нужен MD&A/презентация или новый датапак. Расширение `polyus/metrics.go` без источника строки даст ложное покрытие; issue не заведён;
- **AISC-сид после исправления даты — ⏳ отдельный follow-up:** `scripts/models/polyus/aisc.py` и `sql/dcf_mine_plans_seed.sql` всё ещё используют `dore` + `toYear`; применение сида после #484 перезапишет исправленные FY2025-значения FY2024-ми. Нужен пересчёт на `refined` + точную дату (или явный порядок применения); issue не заведён. **До пересчёта `sql/dcf_mine_plans_seed.sql` после #484 НЕ применять** (`make ch-sql FILE=sql/dcf_mine_plans_seed.sql` / `make dcf-aisc` откатят фикс). **`sql/polyus_output_seed.sql` — исторический артефакт среза 1** (окно 2025–2027, значения старого предиката 242.2 / 271.7 / 257.0 = FY2024 / FY2025 / оценка FY2025); без перегенерации его также не применять;
- **потребители `databook_polyus` в Python — `polyus_output_model.py` ✅ исправлен в этом PR (#484):** `output_sql` читает `Total refined gold output` по точной дате `date = makeDate(year + 1, 1, 1)` (год плана 2025 → FY2025 → `2026-01-01`), а не `toYear(date)`; историческим предикат остаётся только у AISC-сида (`scripts/models/polyus/aisc.py`, follow-up выше). Остаток: после смены предиката регенерация окна ОПР читает FY2025 для 2025, а для 2026 нужен факт FY2026 (в `databook_polyus` опубликован только FY2025) или явное правило оценки — решение по окну/оценке остаётся срезом 2. Других потребителей датапака с `toYear(date)` нет: `scripts/models/cpi/cpi_weekly_aggregate.py` и `views/model_inputs.go` применяют `toYear` к другим рядам (`rosstat_ipc_*`), конвенции датапака они не касаются;
- **сид `mine_plans` из отчётности Полюса** — ✅ **сделан 2026-10-11** (импортёр `dcf_mine_plans`; команды и числа — в приёмке шага 2 выше);
- **поактивный AISC поверх Go-сида** — ✅ **сделан 2026-10-11** (скрипт `scripts/models/polyus/aisc.py`, цель `make dcf-aisc`; приёмка — в §7.1 ниже); остаток — **автоматическая доставка сида** (сейчас применяется вручную, см. там же);
- **модель выпуска Полюса — 🔶 срез 1 (атрибуция ОПР-выпуска) сделан 2026-10-11** (скрипт `scripts/models/polyus/polyus_output_model.py`, цель `make polyus-output`, сид `sql/polyus_output_seed.sql`; спека [2026-10-11-polyus-output-attribution-design.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/specs/2026-10-11-polyus-output-attribution-design.md), план [2026-10-11-polyus-output-attribution.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/plans/2026-10-11-polyus-output-attribution.md), приёмка — §7.2 ниже). Закрывает пробел **№9**: ОПР-выпуск 2025–2027 (242.2 / 271.7 / 257.0 koz) приписан Сухому Логу и больше не выпадает из NAV. **Остаток (срез 2)** — [docs/plans/POLYUS_OUTPUT_MODEL_PLAN.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/plans/polyus-output-model.md): пробел №8 (россыпной выпуск `ALLUVIALS`), №5 (по-годичный профиль добычи), сценарии запуска ЗИФ и единая метрика `refined` для пяти рудников. Датапуск ЗИФ Сухого Лога: **базовый график — консенсус аналитиков (первая линия 2030, вторая 2031–2032)**, официальный план компании (2028/2029) сохранён вторым сценарием; нынешний Go-сид даёт полную мощность обеих линий уже с 2028, то есть оптимистичнее обоих. Мониторинг нового официального плана — триггеры `polyus_ir` в `events_calendar` (обновлённое ТЭО Сухого Лога, ожидается конец 2026);
- `reserves_assets` / `reserves_dynamics` / `license_events`, `peers_nav` / `v_peers_comparison` (ЮГК, Селигдар — ручной ввод) и **стадийные haircut'ы** ресурсов вне LOM (`stage_haircut` в `nav_by_asset` всегда NULL) — [ROADMAP_DCF_METALS.md](ROADMAP_DCF_METALS.md) и отдельный пункт;
- эскалация AISC/TCC по ИПЦ РФ (`Params.Ipc` пуст) и рублёвый NAV (`usdrub_path` пуст — все деньги USD);
- обнуление дивидендов до 2030 и NAV-бета к золоту (в контракт `model_runs` числа не заведены);
- **мост NAV → цена акции** (net debt, корпоративные затраты, опционность ресурсов) и **NAV-матрица в Grafana** — визуализация поверх готовых выходов;
- **e-disclosure: документы эмитентов и винтажный архив — ✅ сделан 2026-10-18** (пункт `dcf-polyus/phase-3-remaining-edisclosure-documents`, issue [#182](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/182), [research](research/2026-10-18-edisclosure-research.md)). Первый срез: полуавтоматический Python-коллектор `scripts/edisclosure_collect.py` (сохранённый Chrome-профиль, капчу решает владелец в открытом окне) собирает карточки PLZL/SBER/CHMF в `manifest.json` + `documents.jsonl`; Go-импортёр `edisclosure_documents` скачивает документы, пишет строки в ClickHouse и версионирует каждый файл в винтажном архиве. **Живая приёмка 2026-10-18:** коллектор — 290 документов (`document_count` 290), пустые разделы SBER/CHMF `[AFFILIATES, AGM]`; импорт — `Imported 290 rows`, таблица 290, `publication_date` 2012-08-22…2026-08-31, пустых `archive_key` 0; повтор — `Imported 0 rows` (no-op, 290 пропущено без скачиваний); `RECHECK=1` — 290 скачано, `Imported 0 rows`, `sha256` и `registry.jsonl` не изменились; архив — 290 объектов + `registry.jsonl`, 414 МБ, `archive-list` 290/290; `make mcp-check` — ПРОВЕРКА ПРОЙДЕНА; `dagu validate` — OK; `make all` — OK. События (`events`) и полный текст событий — следующим пунктом: страницы `event.aspx` закрыты ротационной капчей, в срез входят только документы и архив. Ценность: официальная отчётность и раскрытия эмитента для сверки допущений DCF и восстановления версий документов на дату.

**Живая приёмка 2026-10-11 — поактивный AISC Полюса (шаг 3, пробел №2) — ✅ выполнен** (спека [2026-10-11-lom-aisc-extrapolation-design.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/specs/2026-10-11-lom-aisc-extrapolation-design.md), план [2026-10-11-lom-aisc-extrapolation.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/plans/2026-10-11-lom-aisc-extrapolation.md), план работ в репозитории — [docs/plans/LOM_AISC_EXTRAPOLATION_PLAN.md](plans/LOM_AISC_EXTRAPOLATION_PLAN.md) — отмечен исполненным). Скрипт `scripts/models/polyus/aisc.py` калибрует клин поддержания как долю от TCC по пресс-релизам 4Q/FY 2019–2021 (2018 исключён) и заменяет единый «TCC + $698» взвешенной структурой затрат.

1. `make dcf-aisc` → сид `sql/dcf_mine_plans_seed.sql`: **77 строк** (5 активов × 10/13/24/15/15 лет), шапка несёт множитель увязки **`m` ≈ 1.992279** и **остаток увязки 0.000000 USD/oz** (увязка к групповому AISC $1 437/oz точна по построению на групповом уровне). Калиброванные доли клина `r̄`: Олимпиада 0.626, Благодатное 0.531, Наталка 0.573, Вернинское 0.754, Куранах 0.488 (против единого клина $698). `capex_sustaining = 0` в каждой строке — поддержание уже внутри `aisc`, иначе `npvLOM` вычел бы его дважды (дефект, найденный на шаге 10 плана: для Олимпиады-2025 завышал отток на ~603 млн USD/год).

2. `make ch-sql FILE=sql/dcf_mine_plans_seed.sql`, затем `SELECT count() FROM mine_plans FINAL` → **87**. Сырых строк 164 = 87 (Go-сид) + 77 (AISC-сид), затем 77 перезаписывают 77 по ключу `(company, asset, year)`; **10 строк Сухого Лога из Go-сида выживают** (AISC-сид его не трогает).

3. `DCF_RUN_ID=<uuid> make import STAT=dcf_engine` → **`Imported 36 rows`** = 6 активов × 3 дека × 2 контура (не 30: Сухой Лог остаётся в таблице — брифовый «30» был неверен). **NAV на `own_scenario`/`industrial` (млн USD):** Сухой Лог **54 887.40** — не изменился (контроль того, что сид тронул только свои 5 активов); Вернинское **3 234.85** (было 3 435.34 под Go-сидом; промежуточный дефект без консервации давал 5 483.28 — разница +2 047.95 снята). Прочие четыре рудника считаются на новых строках, но их эталонные NAV в этом документе не фиксируются, потому что живая витрина не различает прогоны по `run_id` — сверка со старым сидом делалась по Вернинскому и Сухому Логу (артефакты приёмки — `dcf/series_meta.go` и `sql/dcf_mine_plans_seed.sql`). Оба контура ставки различимы.

4. Консервация Вернинского: карьер законсервирован с сентября 2024 → **4 строки с нулевой добычей (2025–2028), строки сохранены**; 2029-й снова 230.8 koz. `make mcp-check` → **ПРОВЕРКА ПРОЙДЕНА**. Python-набор: **188 тестов**, офлайн — 2 graceful-пропуска.

5. Вечером тем же днём `docs/DCF_DATA_COVERAGE.md` **актуализирована сверкой** с `polyus_lom_reconciled_long.csv` и прямой выборкой из `mine_plans` (HTTP, default без пароля): все 77 строк сида совпали с CSV и БД (production_koz/tcc/aisc, допуск 1e-6), зафиксированы разные источники `production_koz` (ГО2025 против `databook_polyus` ANNUAL-2025 — сноска [^prod]) и взвешенный TCC увязки 758.14 против якоря 739 (нулевой вес Вернинского в окне консервации). Сверка вскрыла **новый пробел №9 «атрибуция ОПР»**: выплавка Вернинской ЗИФ из руды Сухого Лога 2025–2028 (~230.8 koz/год факта) обнулённым окном консервации не входит в NAV ни одного актива — перенос решения (атрибуция Сухому Логу / Вернинскому / сплит) в отдельный пункт со спекой.

**Остаток этого пункта — автоматизация применения сида.** Сид применяется **вручную** и в `dagu/dcf.yaml` **не входит**: цепочка там остаётся `dcf_mine_plans` → `dcf_engine`. Причина — установленный на приёмке факт: запланированный `make ch-sql` на staging не заработал бы (в релиз `.goreleaser.yaml` попадают только `README.md` и `dagu/*.yaml`, а `make`, Makefile и сам SQL-файл на хосте отсутствуют) и провалился бы **бесшумно** — `dcf_mine_plans` в той же цепочке пересеял бы ключи из Go-снимка, и `dcf_engine` посчитал бы на старом плоском клине с зелёным логом. Отдельный пункт: доставить SQL как релизный артефакт и завести способ его применить (либо отказаться от scheduled-шага в пользу документированного ручного). Пока этого нет — NAV в БД остаётся на Go-модели, пока человек не выполнит двухшаговую ручную команду.

**Следующий пункт в работе — модель выпуска Полюса (фаза 3, продолжение):** спека и план — [docs/plans/POLYUS_OUTPUT_MODEL_PLAN.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/plans/polyus-output-model.md). Закрывает четыре пробела карты полноты сразу: **№8** (россыпной `ALLUVIALS` вне NAV), **№9** (выплавка ОПР из руды Сухого Лога 2025–2027 не атрибутирована), **№5** (плато вместо по-годичного профиля добычи для действующих рудников) и расхождение метрик выпуска ГО2025 ↔ `databook_polyus` (сноска [^prod]). Ядро спеки — правило «один источник выпуска на `(asset, year)`» и явная модель внутригрупповых перетоков руды, чтобы выпавшая добыча перестала быть невидимой. Даты опоры — [«Проекты роста»](https://polyus.com/ru/investors/proekty-rosta/) (официальный план: первая линия ЗИФ Сухого Лога 2028, вторая 2029) и пресс-релиз 1П2026 (сноска 13: результаты ОПР включены в показатели Вернинского); **базовым графиком принят консенсус аналитиков (2030 / 2031–2032)**, официальный план — вторым сценарием, а обновлённое ТЭО Сухого Лога (ожидается конец 2026) заведено триггером мониторинга в `events_calendar`.

**После неё по приоритету [docs/DCF_DATA_COVERAGE.md](DCF_DATA_COVERAGE.md) §3** — (1) **налоговый режим РИП Сухого Лога** (льготные 10 % налога на прибыль и НДПИ с 01.01.2024, график до 2039 — ДЕК, слайд 24) против общей формулы модели (`ProfitTaxPct`, `ndpiPerOz` — ставки по модели, а не по активу); (2) **параметры НДПИ в модели** (`defaultParams`: база 0 против публичных 6 % с 01.01.2025; порог 1900 против публичных 1897 USD/oz) — вынести базовую ставку в `Params`, сверить порог с публикацией; (3) **проекты роста Чульбаткан и Чертово Корыто** (запуск 2029, данные уже собраны). При сиде любого из этих пунктов помнить: годы плана обязаны пересечься с годами `price_decks`, а сид деков ставит цену на все годы плана — LOM-план, у которого нет цены ни на один год, даст NPV = 0 (`npvLOM` пропустит годы без цены).

**Карта полноты данных:** полный перечень пробелов с обоснованием приоритета, картой покрытия 8 активов × 7 столбцов (7 — это столбцы ДАННЫХ `mine_plans`: `production_koz`, `grade_gpt`, `tcc`, `aisc`, `capex_sustaining`, `capex_project`, `closure_costs`; остальные два столбца DDL — ключевые `company`/`asset`, их карта покрытия не считает, как и любой coverage-map ключей) и правилом приёмки — [docs/DCF_DATA_COVERAGE.md](DCF_DATA_COVERAGE.md).

### 7.2 Фаза 3, шаг 4 (срез 1) — атрибуция ОПР-выпуска Сухого Лога — ✅ выполнен 2026-10-11

Закрыт пробел **№9** карты полноты: ОПР-выпуск 2025–2027 не входил в NAV ни одного актива (у Вернинского обнулён окном консервации, у Сухого Лога план начинался с 2028). Спека — [docs/superpowers/specs/2026-10-11-polyus-output-attribution-design.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/specs/2026-10-11-polyus-output-attribution-design.md), план — [docs/superpowers/plans/2026-10-11-polyus-output-attribution.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/plans/2026-10-11-polyus-output-attribution.md).

**Ключевое архитектурное решение — владение СТРОКАМИ, а не колонками.** `ReplacingMergeTree` сворачивает строку по `(company, asset, year)` ЦЕЛИКОМ, поэтому сид, уточняющий одну колонку в существующей строке, затёр бы остальные вместе с калиброванным AISC. Новый сид пишет **только три строки, которых нет** — Сухой Лог 2025–2027; множества ключей с Go-сидом (2028–2037) и AISC-сидом (пять рудников) не пересекаются, и это проверяет `assert_no_overlap` (`OverlapError`), а не комментарий.

1. `make polyus-output` → `sql/polyus_output_seed.sql`: **3 строки**. Выпуск 2025 — 242.2, 2026 — 271.7 (измеренный `Total refined gold output` Вернинской ЗИФ), 2027 — **257.0** (оценка: среднее двух наблюдённых лет, округлённое до целого). `tcc = aisc = 735` (прокси Иркутской БЕ, дословно как у Сухого Лога в Go-сиде), `capex`/`closure` — нули, `grade_gpt` — `NULL`.
2. `make ch-sql FILE=sql/polyus_output_seed.sql` → `SELECT count() FROM mine_plans FINAL` = **90** (было 87). Профиль Сухого Лога 2028–2037 **не изменился** (2300/2800, capex 600 млн/год) — инвариант «множества строк не пересекаются» подтверждён сверкой до и после.
3. `DCF_RUN_ID=<uuid> make import STAT=dcf_engine` → **`Imported 36 rows`** = 6 активов × 3 дека × 2 контура. **Это не 42**: Сухой Лог уже присутствовал в `mine_plans` (строки 2028–2037 от Go-сида), поэтому атрибуция добавляет ГОДЫ внутри существующего актива, а не новый актив.
4. **NAV Сухого Лога на `own_scenario`/`industrial` СНИЗИЛСЯ: 54 887.40 → 50 052.78** (минус 4 834.62). Направление противоположно ожиданию спеки, и причина механическая: `npvLOM` дисконтирует по **номеру года плана** (`yearIndex`, `dcf/model.go`), поэтому три добавленных года сдвинули проектный поток 2028–2037 на индексы 3…12 вместо 0…9. Два эффекта накладываются — сдвиг дисконта снижает, добавленный поток ОПР повышает, — суммарно снижение. **Следствие, которое важнее самой атрибуции: прежние NAV Сухого Лога были ЗАВЫШЕНЫ**, потому что его проектный поток дисконтировался так, будто проект стартует сегодня. Это свойство ядра, а не дефект сида, и оно вынесено отдельным пунктом (см. остаток ниже).
5. Вот почему расхождение плана с публикацией по 2025 году — **5.61 %** (план 2947.2 против `CONSOLIDATED` 2790.6), и оно **не подгоняется**: `refined` по пяти рудникам сходится с публикацией РОВНО в ноль (2790.6 == 2790.6), а разницу создаёт Олимпиада, у которой сид держит `dore` (1441.3) вместо `refined` (1265.7). Переход всех пяти рудников на `refined` — срез 2; до тех пор расхождение объяснено по частям и названо, а не замаскировано.
   > **Оговорка 2026-11-01 (#484): п. 5 недействителен.** 5.61 %, 2947.2, 1441.3 и 1265.7 смешивали FY2024 и FY2025: `toYear(date) = 2025` читал FY2024 (дата годового наблюдения — 1 января СЛЕДУЮЩЕГО года). Фактические FY2025: `refined` 2529.3 и `dore` 2557.6, каждая метрика сходится со своей консолидированной строкой; Олимпиада — `refined` 926.5. Выпуск Сухого Лога 2025 (242.2) в п. 1 — это `dore` Вернинского FY2024, а не `refined`; пересчёт сида — отдельный follow-up («Остаток фазы 3»).
6. Тесты: **29 офлайн-тестов** (`python3 scripts/models/polyus/polyus_output_model_test.py`), без БД и сети — транспорт подменяется `unittest.mock`. `make all` зелёный.

**Остаток среза 1 (не сделано и названо):**

- **Переход пяти рудников на `refined`** (срез 2) — ✅ выполнен Go-сидом (#484); цифра «5.61 %» недействительна (см. оговорку к п. 5 выше).
- **Сдвиг дисконта у Сухого Лога** — отдельное решение по ядру: либо `npvLOM` должен дисконтировать по КАЛЕНДАРНОМУ году, либо у проекта должна быть своя база отсчёта. Молчаливое завышение NAV на ~9 % — ровно тот класс дефекта, который карта полноты называет «ненаблюдаемым».
- Сценарии запуска ЗИФ, ступенчатый профиль, окно ОПР как функция сценария, `MineLifeYears` — [docs/plans/POLYUS_OUTPUT_MODEL_PLAN.md](https://github.com/kmlebedev/bi-ml-models/blob/main/docs/plans/polyus-output-model.md).

### 7.3 Дашборд статьи PLZL (Grafana `finance-polyus`) — ✅ 2026-10-16 (v1; статус финализируется после мержа PR; приёмка — протоколом в PR: `make all`, живые SQL-проверки таргетов через MCP, deploy+smoke трёх uid)

**Спека:** [docs/superpowers/specs/2026-10-16-grafana-finance-polyus-design.md](superpowers/specs/2026-10-16-grafana-finance-polyus-design.md). **План:** [docs/superpowers/plans/2026-10-16-grafana-finance-polyus.md](superpowers/plans/2026-10-16-grafana-finance-polyus.md). **Механизм и очередь миграции дашбордов** — [docs/ROADMAP_INFRA.md](ROADMAP_INFRA.md), Фаза 2, «Шаг 0: механизм миграции и добавления дашбордов».

Легаси-экспорт `dashboard/finance-polyus.json` переводится в код `grafana/`: v1 — **19 панелей в 4 рядах** на существующих витринах (`v_cbr_macro`, `v_gold_prices`, `v_fred_macro`, `v_ofz_curve`, `v_stock_prices`, `v_company_operating`, `v_company_financials`, `v_gold_forecasts`, `v_forecast_accuracy`, `v_model_inputs`) — макро-входы прогноза, операционный и финансовый блоки, веер own-сценариев и точность прошлых прогнозов; маппинг «раздел статьи → панели» — §6 спеки. Артефакт заменяет легаси-экспорт (история — в git); статус v1 — ✅ 2026-10-16 (финализируется после мержа PR), живая приёмка — протоколом в PR: `make all`, живые SQL-проверки таргетов через MCP, deploy+smoke трёх uid.

**Остаток — ❌ следующим пунктом:** витрины `mine_plans`/`price_decks`/`model_runs` (даты и сценарии прогонов) → панели «план из презентаций vs наш прогноз vs факт»; НАВ по активам последнего прогона; сценарии НАВ/цены акции; апсайд (мост NAV → цена акции). **NAV-матрица в Grafana** остаётся в остатке фазы 3 (§7 и §7.1 выше) — v1 её не покрывает.

**Удаление/консервация легаси-таблицы `polyus_financial_metrics`** — дашбордом с 2026-10-16 не читается (проверить остальных потребителей и убрать отдельным пунктом этого раздела).

### Quick wins (можно сделать уже сегодня)

1. Импортёр FRED — один файл по шаблону `util.ClickHouseImport`: у FRED есть прямые CSV-эндпоинты (`https://fred.stlouisfed.org/graph/fredgraph.csv?id=DFII10`), парсинг тривиален, а покрывает сразу ставку ФРС, TIPS, DXY и инфляционные ожидания.
2. Таблица `events_calendar` с датами Q4-2026 — чистый SQL, без кода.
3. Витрины `v_model_inputs` + `v_gold_dashboard` — SQL `CREATE OR REPLACE VIEW` и COMMENT-документация: один SELECT отдаёт агенту все входы DCF.5. Плагин `gold-nav` (skill «сценарная сессия» + `/gold-nav:session`) — после него контур «прогноз золота → NAV PLZL за одну сессию» работает и в Kimi Code, и в Kimi Work.

---

## 8. Парсеры отчётности Полюса: пакет `polyus/` — ✅ выполнен 2026-10-10

**Спека:** [docs/superpowers/specs/2026-10-10-polyus-parsers-design.md](superpowers/specs/2026-10-10-polyus-parsers-design.md). **План:** [docs/superpowers/plans/2026-10-10-polyus-parsers.md](superpowers/plans/2026-10-10-polyus-parsers.md).

Отчётность Полюса вынесена из legacy-пакета `financial/` (AGENTS.md, правило 7) в самостоятельный пакет `polyus/` и приведена к конвенциям проекта. Импортёров два, оба зарегистрированы через `chimport.Stats`:

| Импортёр (`Name()`) | Таблица | Источник | Расписание |
|---|---|---|---|
| `databook_polyus` | `databook_polyus` | xlsx-датапак `polyus/data/polyus_datapack_fy2025_new.xlsx` — операционные результаты по активам с 2007 | `dagu/financial.yaml`, пн 10:23 МСК |
| `polyus_financial_metrics` | `company_financials` | PDF-отчёты: KPI-пресс-релизы (RU 1H2026, EN MD&A FY2014, EN 4Q/FY 2019–2024) и МСФО-формы (EN 1H2026) | `dagu/financial.yaml`, пн 10:23 МСК |

Что сделано: двуязычный разбор периода и метрик (EN «1H 2026» / RU «1 п/г 2026»); отдельный режим разбора МСФО-форм (`Kind: "ifrs"`) рядом с KPI-режимом, чтобы не ломать работающий парсер пресс-релизов; список отчётов стал данными (`polyus/pages.go`, `[]Report`) — 3 включённых и 11 с `Enabled: false` и причиной в комментарии; битая ячейка датапака больше не роняет импорт (пропуск строки с warn); тесты парсеров на локальных фикстурах (без сети): xlsx, KPI EN/RU, МСФО EN, разбор периодов, guard.

**Живая приёмка 2026-10-10** (`make import STAT=polyus_financial_metrics`, чистая таблица) — **39 строк (до колоночной модели; актуальное состояние — 66 строк, см. §8.2, чья приёмка эту заменяет)**:

| Период | Строк |
|---|---|
| `2014FY` | 7 |
| `2014H2` | 7 |
| `2025H1` | 9 |
| `2026H1` | 16 |

Для `2026H1`: `gold_output` 1 287 (тыс. унц), `tcc_per_ounce` 1 069 ($/унц), `total_revenue` 4 674 ($ млн), `profit_for_period` 829 ($ млн), `stripping_capex` 397. Записей `2025H2` — 0 (см. ограничение 1, закрыто в §8.2).

### 8.2 Колоночная модель разбора PDF — ✅ выполнен 2026-10-10

**Спека:** [docs/superpowers/specs/2026-10-10-polyus-column-model-design.md](superpowers/specs/2026-10-10-polyus-column-model-design.md). **План:** [docs/superpowers/plans/2026-10-10-polyus-column-model.md](superpowers/plans/2026-10-10-polyus-column-model.md).

Второй шаг того же пакета: разбор PDF переведён с `pdftotext -layout` и **позиционного** сопоставления (значение → следующая колонка по порядку) на **колоночную модель**. `pdftotext -tsv` отдаёт координаты слов; слова группируются в визуальные строки по точному `Top` (`polyus/words.go`), колонки выводятся из шапки по X (`polyus/columns.go`), и каждое значение относится к колонке, чей X-диапазон его накрывает. Колонка, у которой период не распознан (подписи-изменения «Изм. за год», `change`, `Y-o-Y`), сохраняет своё место по X с пустым `Period` — её числа не читаются, но и не сдвигают соседей. Guard (`polyus/guard.go`) из рабочего механизма стал **резервом**: отбрасывает только записи с пустым `Period` (ошибка разбора) и сообщает счётчик значений вне периодных колонок. `untrustworthyPeriod` удалена; `scanPeriodColumns` и `PeriodColumn` остались мёртвым кодом (вызовов из продовых путей нет, только тест) — уборка отдельной задачей. `Word.Page` берётся из колонки `page_num`, поэтому исправлен неверный `source_page` у строк не первой страницы (у EN МСФО `total_assets` со стр. 7 штамповался стр. 6).

**Живая приёмка 2026-10-10** (прогон контролёра через `make`, не самостоятельный замер этой задачи). Эта приёмка **заменяет** блок «39 строк» из §8 выше: `make import STAT=polyus_financial_metrics` →

```
Imported 66 rows (11 reports skipped as disabled, 0 failed, 0 periodless records dropped, 3 duplicate keys skipped, 26 values outside period columns)
```

**66 строк** (было 39 — добавились два ранее терявшихся слота периода):

| Период | Строк | Было |
|---|---|---|
| `2014FY` | 8 | 7 |
| `2014H1` | 8 | 0 |
| `2014H2` | 8 | 7 |
| `2025H1` | 9 | 9 |
| `2025H2` | 9 | 0 |
| `2026H1` | 16 | 16 |

Для `2026H1` контрольные значения сохранены: `gold_output` 1 287 (тыс. унц), `tcc_per_ounce` 1 069 ($/унц), `total_revenue` 4 674 ($ млн), `profit_for_period` 829 ($ млн), `stripping_capex` 397. RU `2025H2`: `gold_output` 1 218, `tcc_per_ounce` 814 (раньше в этом слоте стояло процентное изменение `−2`). `2014H2`: `revenue` 1 232 — настоящая цифра второго полугодия 2014; FY2013-е 2 329 в `2014H2` больше не попадает.

**Дефекты §8.1 после колоночной модели:** закрыты **два из трёх** — (1) guard больше не «отбрасывает последнюю колонку» KPI-шапки, теряя слот `2025H2` (колонка-изменение теперь распознаётся по шапке, слот читается: 9 записей) и (2) `2014H2` больше не несёт значения FY2013 (`change` не становится периодной колонкой, значения кладутся по X). Дефект (3) — ключ `(company, metric, period)` без измерения источника — **на тот момент оставался открытым**; он закрыт следующей задачей, витриной `company_financials` (см. §8.1, закрыт 2026-10-10). Дефект (4) «агент MCP не видит данные Полюса» закрыт там же.

**Оставшиеся ограничения — 10 пунктов, задокументированы в [ARCHITECTURE.md](../ARCHITECTURE.md) §6.6** и в разделе «Ограничения» [README.md](../README.md); здесь — только важнейшее:

- **`unitsMarker` привязан к строке, а не к смыслу:** распознаются только склеенные `$млн`/`$mln`/`$million`. Отчёт с `US$ million` даст **0 записей с `err == nil`** — молчаливо пустую страницу. Форму `US$ million` нашёл контролёр по другим релизам; у шести включённых релизов 2019–2024 маркер `$ million` совпадает (проверено фикстурами), поэтому их включение расширения `unitsMarker` не потребовало.
- `parsePeriod` не принимает `FY 2014` (год с пробелом); допущение «первое число = отчётный период» на МСФО-страницах не проверяется во время прогона; счётчик guard'а не покрыт сквозным тестом до итоговой строки импортёра; `parseReportKPIPage` передаёт жёсткий запасной номер страницы `0`; `pageOfLine` возвращает первую ненулевую страницу (инвариант без теста); в `metrics.go` метка `eps_basic` содержит встроенный перевод строки, из-за чего на фикстуре FY2024 нет записей `eps_*` (дефект существовал до этой работы).

**Следующий пункт:** включение отключённых отчётов 2015–2018 (см. §8.3 — шесть релизов 2019–2024 включены этой работой; остались 2015FY…2018FY и 2025H2). Дефекты (3) и (4) §8.1 закрыты задачей витрины `company_financials` (2026-10-10) — см. §8.1 ниже.

### 8.3 Релизы 4Q/FY 2019–2024 включены — ✅ выполнен 2026-10-10

**Спека:** [docs/superpowers/specs/2026-10-10-polyus-history-reports-design.md](superpowers/specs/2026-10-10-polyus-history-reports-design.md). **План:** [docs/superpowers/plans/2026-10-10-polyus-history-reports.md](superpowers/plans/2026-10-10-polyus-history-reports.md).

Третий шаг пакета `polyus/`: шесть пресс-релизов 4Q/FY за 2019–2024 переведены из `Enabled: false` в `Enabled: true` с выверенными `Pages` (2019FY — стр. 3, остальные — стр. 4; у каждого в `pages.go` комментарий «Проверено pdftotext: страница N содержит "Gold production (koz)"»). Вместе с ними закрыты два дефекта модели границ шапки, найденные при выверке:

- **Полоса шапки по ролям строк.** `headerBand` продолжал шапку, пока следующая строка подходит по вертикальному зазору (`headerContinuationGap = 2pt`). У релиза 2019 строки `Q-o-Q / Y-o-Y / 2019 / 2018 / Y-o-Y` и `otherwise) / 2019 / 2019 / 2018` отстоят на 5.04pt и 5.28pt — полоса на них обрывалась, и `4Q 2019`, `3Q 2019`, `Q-o-Q` колонками не становились (48 значений уходили в счётчик нераспределённых). Теперь полоса продолжается, пока строка играет роль строки шапки (маркер единиц, подписи периодов, подписи изменений).
- **Склейка разорванных подписей периодов.** Метка периода, разбитая переносом («4Q» на одной строке полосы, «2019» на другой), собирается по X. Без этого две квартальные колонки 2020 схлопнулись бы в два одинаковых годовых `2020FY`, и числа 710 / 771 / 2 766 встали бы под один ключ.

**Живая приёмка 2026-10-10** (самостоятельный прогон той задачи, `make import STAT=polyus_financial_metrics`; до неё было 66 строк. Итоговая строка ниже — историческая: таблицей была `polyus_financial_metrics` с ключом `(company, metric, period)`, отброшенные 82 повтора ключа позже стали настоящими строками после перехода на `company_financials` — см. §8.1, дефект 3):

```
Imported 265 rows of polyus_financial_metrics (5 reports skipped as disabled, 0 failed, 0 periodless records dropped, 82 duplicate keys skipped, 178 values outside period columns)
```

**265 строк**, `0 failed`, отключённых отчётов стало 5 (2015FY…2018FY и 2025H2). `gold_output` сверен по каждому периоду со значениями, закреплёнными тестом `TestKPIValuesHistoryReports`, — расхождений нет:

| Отчёт | `gold_output`, тыс. унц |
|---|---|
| 2019FY | 2019FY 2 841, 2019Q4 804, 2019Q3 753, 2018Q4 640, 2018FY 2 440 |
| 2020FY | 2020FY 2 766, 2020Q4 710, 2020Q3 771, 2019Q4 804, 2019FY 2 841 |
| 2021FY | 2021FY 2 717, 2021Q4 684, 2021Q3 770, 2020Q4 710, 2020FY 2 766 |
| 2022FY | 2022FY 2 541, 2021FY 2 717 |
| 2023FY | 2023FY 2 902, 2022FY 2 541 |
| 2024FY | 2024FY 3 002 |

`revenue` 2019FY = 4 005. Счётчик нераспределённых значений вырос с 26 до 178 — это ожидаемо: в полосы шести отчётов попадают колонки-изменения без года (`Y-o-Y`, `H-o-H`), их числа и есть нераспределённые значения.

**Следующий пункт:** отчёты **2015–2018** (MD&A 2015–2017 и консолидированная МСФО 2018) — другой тип документа: KPI-таблицы в них не на первой странице, вероятно понадобится несколько `Pages` на отчёт и отдельное решение, какие таблицы брать (спека, §4 «Границы»). Дефекты (3) и (4) §8.1 закрыты отдельной задачей витрины `company_financials` (2026-10-10, §8.1).

### 8.1 Известные ограничения (проверены 2026-10-10)

Эти дефекты были найдены при переносе парсеров и должны быть учтены при построении `mine_plans` (фаза 3) — вход DCF из этих таблиц нельзя брать без проверки периода. Дефекты (1) и (2) закрыты колоночной моделью (§8.2); **(3) и (4) закрыты задачей витрины `company_financials` 2026-10-10** (спека [2026-10-10-company-financials-views-design.md](superpowers/specs/2026-10-10-company-financials-views-design.md)).

1. ~~**Guard отбрасывает последнюю колонку каждой KPI-страницы** (`polyus/guard.go`). `scanPeriodColumns` выводит меньше колонок, чем шапка содержит: колонки-изменения («Изм. за год», «y-o-y change») не распознаются как периоды, съедают токены шапки, и значения сдвигаются влево — последняя выведенная колонка несёт чужие данные. Guard её отбрасывает (критерий позиционный). Следствие: слот `2025H2` русского пресс-релиза 1H2026 (в нём «Изм. за год») в витрину не попадает — 9 записей потеряно намеренно.~~ **Закрыт 2026-10-10 (§8.2):** колонка-изменение занимает своё место по X с пустым `Period`, её числа не читаются, сдвига нет; слот `2025H2` разбирается (9 записей). Guard стал резервом, `untrustworthyPeriod` удалена (`scanPeriodColumns`/`PeriodColumn` остались мёртвым кодом — уборка отдельной задачей).
2. ~~**`2014H2` несёт значения FY2013** (`revenue` 2 329, `capex` 1 440) — тот же дефект выравнивания колонок, 7 живых строк.~~ **Закрыт 2026-10-10 (§8.2):** `change` не становится периодной колонкой, значения кладутся по X, `revenue 2014H2 = 1 232` — настоящая цифра 2 п/г 2014; FY2013-е 2 329 в `2014H2` больше не попадает.
3. ~~**Ключ `(company, metric, period)` не содержит источника.** Отсюда: `revenue` и `total_revenue` — один и тот же показатель под двумя именами (оба 4 674); для `eps_basic`/`eps_diluted`/`profit_for_period` значения русского пресс-релиза и МСФО совпадают (0,87 / 0,87 / 829), и в витрине остаётся значение **первого** отчёта в порядке списка `reports` (`polyus/pages.go`) — импортёр отбрасывает повтор ключа внутри батча (`dedup.add`, в логе `duplicate ... already in batch`), поэтому значим порядок отчётов в `pages.go`, а не порядок слияния ReplacingMergeTree. Сегодня первым идёт русский релиз и расхождения нет, но при расхождении источников проиграет тот, что стоит в списке позже, — молча. **Колоночная модель (§8.2) этот дефект не меняла** — это свойство ключа, а не разбора. Исправление — либо ключ с измерением источника, либо явное правило приоритета; это отдельная задача (задача витрины `v_polyus_*`).~~ **Закрыт 2026-10-10** задачей витрины `company_financials`: ключ расширен до `(company, metric, period, source_kind, source_url)` (измерение источника **и** сам документ; одного `source_kind` не хватало — два KPI-релиза за один период несут одинаковый `kpi`), таблица заменена на общую для сектора, а не переименована (риск для дашборда и фиктивное измерение для 265 старых строк). **Проверено живым прогоном 2026-10-10:** `make import STAT=polyus_financial_metrics` → `Imported 347 rows of company_financials` при **265 уникальных** `(company, metric, period)` и `0 duplicate keys skipped`; `gold_output 2023FY` даёт **две** строки в `v_company_metric_sources` (2 799 из релиза FY2024 и 2 902 из релиза FY2023, разные `source_url`) и одну в `v_company_financials` (2 902; приоритет `ifrs` > `kpi`, затем `loaded_at`, затем `source_url`). Порядок отчётов в `pages.go` исход больше не решает. Схема заложена под металлургов — [docs/ROADMAP_DCF_METALS.md](ROADMAP_DCF_METALS.md).
4. ~~**Агент MCP данных Полюса не видит.** Витрины `v_polyus_*` нет и `GRANT SELECT` пользователю `kimi_reader` в `sql/mcp_kimi_reader.sql` не выдан; сырые таблицы агенту не выдаются (AGENTS.md, правило 11). Пока витрина не создана, производительность, TCC и выручка Полюса читаются только напрямую из ClickHouse, а не через MCP. Ближайший шаг для контура — витрина `v_polyus_*` с комментариями и грантом.~~ **Закрыт 2026-10-10.** Заведены три общие витрины — `v_company_financials` (разрешённое значение, одна строка на `(company, metric, period)` + провенанс), `v_company_metric_sources` (все версии, включая проигравшую спор) и `v_company_operating` (операционка по активам из датапака); таблица `company_financials` и витрины прокомментированы (таблица + каждая колонка), `GRANT SELECT` на все три добавлен в `sql/mcp_kimi_reader.sql`, ряды Полюса описаны в общем `series_catalog` (source `polyus` — 18, `polyus_datapack` — 19, всего 37 строк; импортёр `company_views`). **Проверено:** `make import STAT=company_views` → `Imported 37 catalog rows of company_views to series_catalog (3 views created of 3)`; `make mcp-check` → ПРОВЕРКА ПРОЙДЕНА. Набор `v_polyus_*` сознательно **не заводился**: витрина сделана общей для сектора (спека §10), и перевод металлургов идёт в ту же схему — [docs/ROADMAP_DCF_METALS.md](ROADMAP_DCF_METALS.md). Сырые `databook_polyus`, `company_financials` и legacy `polyus_financial_metrics` агенту по-прежнему не выданы.

## 9. Риски и допущения

| Риск | Митигация |
|---|---|
| FedWatch/WGC без открытого API (парсинг и выгрузки хрупки) | FedWatch — ручной ввод через `gold_forecasts`/`macro_series`, автоматизация в фазе 5 с мониторингом сломов; WGC — ✅ файловые импортёры `wgc_etf_flows`/`wgc_cb_reserves` (2026-10-11), выгрузки кладутся в `wgc/data/` вручную (follow-up фазы 3 [docs/GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md)) |
| Чувствительность модели к ручным допущениям (guidance Полюса) | Guidance версионируется в `model_runs.gold_scenario`/JSON; каждое изменение — новый run, не перезапись |
| Агент «галлюцинирует» SQL по сырым таблицам | Доступ только к витринам `v_*`; COMMENT-документация; read-only пользователь |
| Качество входа investing.com (авторизация, ToS) | Котировки перевести на MOEX ISS (официальный бесплатный REST), золото — на datasource `GC=F` |
| Несогласованность сценарных вероятностей между сессиями | Формат записи прогноза фиксирован в шпаргалке агента; вероятности нормируются к 100% и согласуются с `regime_states` |
| Несопоставимость запасов peers (SELG по РФ-классификации, ЮГК/PLZL по JORC) | Поле `standard` в `reserves_assets`; пересчёт в JORC-эквивалент перед сравнением EV/oz |
| Методологический дрейф ставки дисконтирования | Двухконтурная ставка (5% real USD-конвенция + локальная от ОФЗ); обе версии в `model_runs` — расхождение само по себе метрика |

---

## 10. Дополнительные каналы давления на цену акции PLZL (рыночный слой поверх NAV)

NAV из DCF — это «справедливая» цена; биржевая цена PLZL формируется ещё и потоками, настроениями и правилами игры на рынке. Ниже — семь дополнительных каналов давления, все сводятся к измеримым рядам и добавляются в модель как корректирующий слой «рыночный дисконт/премия к NAV» (канал №7 — платёжный баланс РФ и курс рубля — заведён импортёром СБКТС, §10.1).

### 10.1 Каналы, их индикаторы и источники данных

| # | Канал давления | Механика для PLZL | Измеримые индикаторы → таблицы | Источник |
|---|---|---|---|---|
| 1 | **Новостной фон и индекс настроений** | Поток публикаций (СМИ, телеграм, раскрытия) двигает краткосрочный спрос розницы; резкие негативные всплески (дивиденды, налоги, capex Сухого Лога) вызывают гэпы | Таблица `news_events`: дата, источник, заголовок, тональность (−1..1 от LLM), объём публикаций/сутки; скользящий индекс настроений (7д/30д MA) | RSS/парсинг Интерфакс, РБК, Коммерсант, IR Полюса; расчёт тональности — сессией Kimi |
| 2 | **Индексные потоки и ребалансировки** | Вес PLZL в Индексе МосБиржи определяет механический спрос от индексных БПИФ/ПИФов; критерии — free-float ≥10%, коэффициент ликвидности ≥15%; ребалансировки — третья пятница марта, июня, сентября, декабря | Таблица `index_weights`: дата, вес PLZL, Δвеса, оценка пассивного притока/оттока (Δвеса × СЧА индексных фондов); флаги дат в `events_calendar` | MOEX (составы индексов, free-float), InvestFunds (СЧА БПИФ на IMOEX). Пункт — `dcf-polyus/analytics-index-weights`, issue [#171](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/171) |
| 3 | **Дивидендный канал и арбитраж против безрисковой ставки** | Дивдоходность Полюса (2,4–3,8% последних выплат) против ключевой ставки 14% и ОФЗ — неконкурентно; 9 июля 2026 СД принял к сведению рекомендацию менеджмента **приостановить дивиденды до 2030 года** (долг, издержки, Сухой Лог) | Таблица `dividend_events`; ряд `ofz_curve` (RGBI, доходности по срокам); метрика `div_yield_spread = дивдоходность − ОФЗ 5y` — при отрицательном спреде дивидендные покупатели уходят | MOEX ISS (ОФЗ, RGBI), раскрытия Полюса, `cbr_key_rate`. Пункт — `dcf-polyus/analytics-rotation-signal`; сравниваем earnings yield покрытого basket с ОФЗ10, а не дивдоходность «в лоб». Issue [#172](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/172) |
| 4 | **Переток из фондов ликвидности** | При ставке 14% в денежных БПИФах запаркованы сотни млрд ₽ («Ликвидность» ВИМ ~380 млрд, «Первая-Сберегательный» ~278 млрд); разворот цикла ЦБ (база SberCIB: декабрь 2026 → 13,75%, конец 2027 → 12%) высвобождает капитал в акции и ОФЗ | Ряд `mmf_aum` (СЧА фондов, еженед.) + ставки вкладов ЦБ (есть `cbr_avgproc_stav`); триггер: пик ставки пройден + первое снижение → флаг «начало перетока» | ЦБ РФ, InvestFunds (СЧА БПИФ), прокси: обороты RUSFAR/LQDT через MOEX ISS |
| 5 | **Бюджетный импульс** | Расходы бюджета → месячный дефицит → проинфляционный импульс → ставка выше дольше → мультипликаторы ниже; SberCIB закладывает «более стимулирующий бюджет» в консервативный сценарий ставки 16% | Уже собирается: `minfin_fed_bud_mes`; добавить расчёт `fiscal_impulse = Δ(расходы м/м) / ВВП` и дату проекта бюджета в `events_calendar` | minfin.gov.ru (в проекте), ЕБС |
| 6 | **Налоговый риск Минфина** | Действует надбавка к НДПИ на золото: **10% от превышения мировой цены над $1,900/oz с 2025 года** — при золоте $4,000+ налог масштабируется с ценой (прямой вычет из FCF); осенние поправки к бюджету — риск новых «нашлёпок»; с 2026 ставка НДПИ на концентраты с драгметаллами — 6% | В DCF: НДПИ как функция сценарной цены `10% × max(gold − 1900, 0)`; таблица `tax_events` (законопроекты: дата, суть, удар по FCF); мониторинг — задача `news_watch` | nalog.gov.ru, sozd.duma.gov.ru, minfin.gov.ru |
| 7 | **Платёжный баланс РФ и курс рубля** | Импорт авто → спрос на валюту → ослабление рубля → рублёвая выручка Полюса от продажи золота за валюту (и рублёвая оценка NAV); прокси импорта — поток выданных СБКТС: каждой ввезённой машине соответствует запись реестра Росстандарта | Витрина `v_gost_vehicle_safety_daily`: `date, mark, certificates = uniqExact(certificate_number)` — число выданных СБКТС за день (агрегат по марке даёт структуру импорта по брендам); строковая `v_gost_vehicle_safety_certificate` — разрезы по производителю/эко-классу/году выпуска; курс — существующий ряд `cbr_currency_usd` | Реестр СБКТС Росстандарта: REST API портала `gost.ru`, импортёр `gost_vehicle_safety_certificate` (`dagu/craw.yaml`, раз в час; история — `GOST_MODE=full`); [docs/GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md), фаза 4, follow-up 6 |

### 10.2 Что меняется в модели и процессе

1. **DCF корректируется фактом приостановки дивидендов до 2030**: дивидендная составляющая обнуляется на горизонте модели, NAV формируется чистым FCF/NAV-мультипликатором, а не DDM; в `model_runs` — поле `dividend_status`.
2. **Налоговая функция становится эндогенной**: НДПИ от сценарной цены золота — при медвежьем $3,750 нагрузка снижается вместе с выручкой, при бычьем $5,000 — растёт.
3. **Новый выход модели — «рыночный мост» NAV → целевая цена**: NAV ± корректировки по каналам (отрицательный дивидендный спред к ОФЗ → дисконт; начало перетока из фондов ликвидности → снятие дисконта; всплеск негативного sentiment → тактический дисконт). Каждая корректировка фиксируется в `model_runs` для верификации. С rev.2 мост декомпозируется на страновой дисконт (~75% к EM-пирам — рыночная константа, не ошибка модели) и компанейский (см. §13.6). Первый срез `v_rotation_signal` даёт режимный флаг и coverage ratio, а не готовую корректировку NAV; расширение — после покрытия top-11.
4. **`events_calendar` дополняется**: заседания ЦБ РФ (23 октября и 18 декабря 2026 — ближайшие), ребалансировки индексов MOEX (третьи пятницы квартала), дедлайны бюджета и налоговых поправок в ГД, даты СД Полюса по дивидендам.

---

## 11. Интеграция с Kimi Work: оркестрация и персональная панель

### 11.1 Почему это лучший слой оркестрации

**Kimi Work** — десктопный локальный агент Moonshot AI (запущен 03.06.2026, Beta, macOS/Windows; ядро Kimi Code/K3, длительные задачи, планировщик cron, WebBridge-автоматизация браузера, Goal-режим, виджеты и дашборды). Проект изначально строится «Kimi ↔ ClickHouse через MCP» — Kimi Work добавляет исполнительную среду той же модели без переконтекста.

| Возможность Kimi Work | Применение в проекте |
|---|---|
| **Cron-планировщик** (бесплатно 2 задачи; исполнение локально, компьютер должен быть включён) | Ежедневный ETL-прогон, по средам — запасы дистиллятов/недельный ИПЦ (день недели сверить с календарём Росстата), 10-е — ETF-потоки, дни FOMC/CPI/ЦБ; статус, история и отчёт по итогу прямо в UI — прозрачнее crontab |
| **Goal-режим** (многошаговые задачи с критериями приёмки) | Сценарные сессии пересчёта NAV: «обнови прогноз при пробитии $4,800» — цель + приёмка (вероятности нормированы, запись в `model_runs`, выжимка в `forecast_log`) |
| **WebBridge** (браузер локальной машины, переиспользует логин-сессии) | Сбор рядов без API: FedWatch (CME), ETF-потоки WGC, СЧА фондов ликвидности, составы индексов MOEX; заодно снимает TLS/ГОСТ-проблемы gos-источников |
| **Нативные финансовые БД** (плагины) | Кросс-проверка данных Полюса/IMOEX по запросу, без API-ключей |
| **Виджеты + Dashboard** (динамическое обновление из локальных данных/плагинов) | Персональная панель «Прогноз золота → NAV PLZL»: спот, сценарии, вероятности, NAV-матрица, календарь триггеров, sentiment; пин на рабочий стол |

### 11.2 Архитектура контура

```
ClickHouse (витрины v_*)
      │  ① MCP (mcp/clickhouse, read-only, HTTP, токен)
      │
Kimi Work (десктоп): Dashboard + Widgets  ←  ② локальные скрипты/CSV из CH
      │                                      ③ WebBridge (FedWatch, WGC, СЧА фондов)
      │  ④ Cron: ETL + триггерные сессии → model_runs/forecast_log (ingest-скрипт)
      ▼
Grafana остаётся как серверная/веб-витрина (24/7, без участия десктопа);
Kimi Work Dashboard — личная панель аналитика, дублировать её функции Grafana не нужно.
```

**Принцип:** Kimi Work — оркестратор и персональный интерфейс; **источник истины данных — ClickHouse** (все рассчитываемые ряды пишутся в БД и в Grafana, виджеты лишь отображают).

### 11.3 Дополнения к фазам

| Фаза | Дополнение |
|---|---|
| 4 (цикл прогноза) | Перенос календарных запусков в cron Kimi Work; Goal-шаблон «сценарная сессия» с фиксированными критериями приёмки |
| 5 (автономность) | WebBridge-сбор `fedwatch` — **ручной ввод до внедрения, не блокер** (результаты → `macro_series` через ingest), а `wgc_etf` — ✅ **Go-импортёр `wgc_etf_flows` реализован 2026-10-11** (витрина `v_gold_etf_flows`, приоритет `wgc > webbridge > manual`: сессионный сбор остаётся фолбэком; follow-up фазы 3 [docs/GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md)); виджет «Дашборд золота» с автообновлением; алерты-пины при пробое порогов (crack >$50, FedWatch >80%, закрытие недели <$3,950) |
| 6 (новая) — «Панель управления» | Dashboard «Gold → NAV PLZL»: 6–8 виджетов; Goal-задача еженедельного пересмотра («обнови консенсус vs own-прогноз»); интеграция виджетов с `v_model_inputs`/`v_gold_dashboard` |

### 11.4 Ограничения и риски

1. **Локальность** — планировщик и дашборд работают, только пока включён десктоп с запущенным Kimi Work; ClickHouse+Grafana остаются системой записи и серверной витриной. Для 24/7-алертов — Grafana-alerts, для личной панели — Kimi Work.
2. **Beta-статус** — продукт итерируется быстро, интерфейсы могут меняться; интеграцию держать тонкой (локальные CSV/скрипты и MCP, не глубокие привязки к UI).
3. **Лимиты тарифа** — 2 cron-задачи на бесплатном плане, сверху — платный; внешние MCP-подключения read-only (`kimi_reader`).

### 11.5 Проверено на спайке 2026-10-10 (v3.2.15): datasource и шаринг

Спайк в запущенном Kimi Work подтвердил возможности, на которых держится пересмотр роадмапа (детали и таблицы покрытия рядов — в [спеке плагина](superpowers/specs/2026-10-10-gold-nav-plugin-design.md) §2):

- **Плагины и маркетплейс есть** (Featured/Finance/…), с кнопкой «+ Создать плагин» → встроенный агент Plugin Builder; формат — тот же `kimi.plugin.json`, что в Kimi Code; типы `skill-only | mcp | mcp+skills`; регистрация в **персональный маркет** официальным CLI, горячее подключение без перезапуска.
- **Remote MCP по URL поддержан** — значит mcp-clickhouse автора подключается напрямую; предположение «в Kimi Work нет своего MCP и datasource» **опровергнуто**.
- **Datasource-эквиваленты доступны**: `yahoo_finance` («Global Finance Data» — золото `GC=F`, DXY, ULSD), `imf`, `world_bank_open_data` и др. FRED-плагина нет, но ставка/доходности покрываются Yahoo (`^TNX`) и IMF; в Kimi Code тот же слой даёт плагин `kimi-datasource`.
- Отсюда — **datasource-first**: мировые ряды берутся в сессии из плагинов среды, в ClickHouse не дублируются; Go ETL хранит РФ-контур, исторический базлайн (fred/bls/bea/moex/gold) и журнал модели (см. §7, фаза 1).

**Модель шаринга — «хостинг у автора».** Получателю (в т.ч. не-программисту из РФ) Go-проект не нужен: он ставит плагин `gold-nav` одной командой (`/plugins install` в Kimi Code; Plugin Builder → персональный маркет в Kimi Work) и задаёт свой `GOLD_NAV_MCP_TOKEN`. mcp-clickhouse крутится в HTTP-режиме на стороне автора и выдаёт получателям **read-only** токен (`kimi_reader`, только витрины `v_*`); **ingest-токен записи `model_runs` остаётся только у автора**. Токены в репозиторий плагина не зашиваются — только `${ENV}`-плейсхолдеры.

Не проверено на спайке (стоит кредитов, входит в приёмку): живой end-to-end запрос данных в сессии Kimi Work.

**Проверено 2026-10-10 (второй спайк, живой `kimi-datasource` в Kimi Code): РФ-эмитенты в datasource НЕ покрыты.** Пробы `stock_finance_data_get_financial_statements`:

| Проба | Результат |
|---|---|
| `ticker=600223.SH`, `financial_parameter=20251231` | ✅ 83 колонки, 35 заполнены (`ths_operating_total_revenue_stock` = 3 650 898 043,82) |
| `ticker=CHMF.ME,MAGN.ME,NLMK.ME` | ❌ три строки, **все значения пустые** |
| `ticker=PLZL.ME` | ❌ одна строка, **все значения пустые** |

Ответ `200` и строка под тикер присутствуют — отсутствуют именно данные по РФ. Следствия для роадмапа: (а) datasource **не заменяет** собственный ETL по Полюсу, ЮГК, Селигдару и металлургам ни в одной части — тезис «datasource-first» относится только к мировым рядам (перевод металлургов — отдельная дорожная карта [docs/ROADMAP_DCF_METALS.md](ROADMAP_DCF_METALS.md)); (б) форма данных datasource — **широкая строка на отчётную дату с колонками-метриками**, где эмитент задаётся значением (`thscode`), а период — параметром запроса; эта форма подтверждает решение заводить общую `company_financials` вместо набора витрин на компанию (спека [2026-10-10-company-financials-views-design.md](superpowers/specs/2026-10-10-company-financials-views-design.md) §2.2). Ограничения API: ≤3 тикера, диапазон ≤3 года, обязательный `file_path`; суффиксы `.SH/.SZ/.BJ`, `.HK`, `.O/.N/.A.N/.B.N`, `.US`; `.RU` отвергается ошибкой `PARAMETER_ERROR`.

---

## 12. Запасы, ресурсы, лицензии и относительная оценка по сектору (P/NAV peers)

### 12.1 Почему запасы — отдельный блок модели

NAV Полюса — это дисконтированные **запасы в недрах**, а не только поток текущего производства. В DCF-модель добавляются три входа:

1. **Reserves & resources по месторождениям** (koz, по годам): запасы P&P, ресурсы M&I+Inferred, среднее содержание г/т (для Полюса — JORC-оценка).
2. **Прирост запасов и конверсия ресурсов** (%, koz/год): ГРР-программа и её стоимость ($/oz added) — реальный драйвер long-term value; без него TV систематически занижается.
3. **Портфель лицензий**: даты окончания/продления по ключевым активам (Олимпиада, Благодатное, Сухой Лог…), риск продления, «спящие» активы (опционная стоимость вне запасов).

### 12.2 Таблицы

Канонические DDL — [ARCHITECTURE.md](../ARCHITECTURE.md) §6.2: `reserves_assets` (с полями `standard` и `stage`), `reserves_dynamics`, `license_events`, `peers_nav` (с `peer_universe`); витрина `v_peers_comparison`.

### 12.3 Профили компаний-сверок (реперные точки)

| | **Полюс (PLZL)** | **Южуралзолото ГК (ЮГК)** | **Селигдар (SELG)** |
|---|---|---|---|
| Запасы | **106,8 млн унций** P&P (2025, +1,5% г/г); Сухой Лог — 43,3 млн унций из них | ~**40,7 млн унций** Au-eq по JORC (вторая в РФ); рост за счёт Томинского и Кочкарского ГОКов | **285 т золота** (~9,2 млн унц) + 412 тыс. т олова (РФ-классификация, не JORC — пересчёт обязателен) |
| Ключевой драйвер запасов | Сухой Лог (ввод — главный каскад NAV), Благодатное +35% за 2025 | Кочкарское: 99,5 млн ₽ ГРР в 2025, ресурсы 46 млн унций | Хвойное (новая ЗИФ ₽15 млрд, 2,5 т/год), цель 20 т/год к 2030 |
| Производство | ~2,5 млн унций (2025), цель 6 млн к концу 2030 | 12 т (~0,39 млн унц), +13% в 2025 | 8,1 т (2025), план 9–10 т в 2026 |
| Особенности для модели | дивиденды приостановлены до 2030, реинвест в Сухой Лог | двойной металл (Cu-Au-Ag-Mo), лицензионные риски Томинского → дисконт/премия к NAV | полиметаллический (Au+Sn); запасы по РФ-классификации → пересчёт в JORC-эквивалент для P/NAV |

### 12.4 Метрика сектора: P/NAV и EV/oz

Витрина `v_peers_comparison` (из `peers_nav` + `reserves_dynamics`):

- **P/NAV** каждой компании к собственной NAV (полная модель для PLZL; упрощённая по AISC×production для peers) — **на одинаковом price deck** (`consensus_lt`), иначе сравнение некорректно;
- **EV/унция запасов** ($/oz) — «рыночный ценник недр»;
- **дисконт к лидеру** — внутри российского контура (`peer_universe='ru'`, все несут одинаковый страновой дисконт); глобальные пиры — только для измерения странового дисконта.

Гипотеза для проверки: рынок даёт PLZL премию за масштаб и Сухой Лог, но дисконтирует за отсутствие дивидендов до 2030 — значит валютная NAV важнее рублёвой dividend-yield-логики, и в мосте NAV→цена дивидендный канал (§10) взвешен меньше, чем у ЮГК/Селигдара.

---

## 13. Стейт-оф-зе-арт: корректировки по мировой практике (обзор академии, sell-side, buy-side)

Исследованы: отраслевые стандарты (KPMG Insights into Mining, опросы CIM/L.D. Smith), sell-side (Scotiabank price deck, BMO LT-assumption, BofA NAV-leverage, J.P. Morgan gold research), buy-side (Schroders), WGC (Qaurum/GVF, GRAM, Gold Outlook 2026), академия (Erb–Harvey «The Golden Dilemma»; Schwartz 1997 / Schwartz–Smith 2000; Brennan–Schwartz real options; Markov-switching-литература по золоту). Семь корректировок уже внесены в модель (§4, §6.4 ARCHITECTURE.md), здесь — обоснование.

### 13.1 Ставка: конвенция 5% real USD, а не WACC от ставки ЦБ

Для золота отраслевой стандарт NAV — **реальная 5% USD** (базовые металлы 8–10%), с надбавками за юрисдикцию/стадию по опросам CIM (до 10%); CAPM/WACC не применяется — бета золотодобытчиков около нуля или отрицательна, ценовой риск уже в консервативном deck. Наша схема «WACC от ЦБ 14%» смешивала рублёвую доходность с USD-потоками. Решение: **двухконтурная ставка** — индустриальная (5% real + надбавки; сопоставима с глобальным P/NAV) и локальная (ОФЗ + премии; объясняет локальную цену). Обе — в `model_runs`.

### 13.2 Sum-of-parts LOM вместо корпоративного DCF

Мировой стандарт: NAV = сумма NPV рудников по life-of-mine планам (добыча, содержание, strip ratio, AISC, capex по годам из техотчётов) − net debt − корп. затраты. Сухой Лог — отдельный девелопмент-актив со своей ставкой/стадийным дисконтом, а не часть усреднённого потока. Таблицы: `mine_plans`, `nav_by_asset`.

### 13.3 Никакого perpetual TV

Рудник истощаем: в конце LOM — **отрицательный хвост** (закрытие, рекультивация, выходные пособия; рекультивация налогово вычитаема). Ресурсы вне LOM — не в DCF, а опционно: EV/oz × stage haircut (construction 0,7–0,9 / DFS 0,5–0,7 / PEA 0,2–0,4; рыночный P/NAV девелоперов 0,3–0,7 против 0,8–1,3 у производителей). NAV публикуется в двух разрезах: «LOM-only» и «с опционностью».

### 13.4 Price deck ×3

Sell-side считает NAV на deck: ближние годы — консенсус/форварды, хвост — LT-оценка (системно ниже спота: Scotia LT $2,600 с 2029; BMO поднял до $3,000); buy-side меряет «какая цена заложена в котировке» (Schroders: производители закладывают золото значительно ниже спота). У нас — `price_decks`: `spot_flat` / `consensus_lt` / `own_scenario`; каждый run считается на всех трёх; LT-хвост own-сценария сходится к обоснованной LT-оценке. P/NAV против пиров — только на одинаковом deck.

### 13.5 Золотой слой: GRAM-атрибуция, сценарии WGC, режимы

- `v_gold_attribution` — разложение движения золота по факторам WGC GRAM (экспансия / риск / альтернативная стоимость / импульс); ошибки `forecast_log` атрибутируются к фактору.
- Сценарии — в формате WGC Gold Outlook (квантифицированные пути ставки ФРС, доходностей, USD, риск-позиционирования по каждому сценарию).
- `regime_states` (скрытая марковская модель): связь «реальные ставки → золото» (корреляция −0,82 с TIPS) хрупка на длинных окнах (Erb–Harvey), знаки коэффициентов меняются между режимами; MS-модели точнее (MAPE 2,6% vs 7,3%). Сценарные вероятности согласуются с текущим режимом; смена режима — триггер пересчёта.
- ML-ансамбль (XGBoost+SHAP / EEMD-ансамбли / BiLSTM) — **конкурентный трек** в `forecast_log` с rolling-валидацией и Diebold–Mariano против экспертного прогноза, а не его замена (фаза 5+).

### 13.6 Декомпозиция дисконта: страновой vs компанейский

Российские акции торгуются с дисконтом ~75% к EM-аналогам (2025; было ~40% в 2021, MOEX/Advance Capital). Дисконт PLZL к глобальной NAV на 5%-конвенции — в основном страновой; сравнение P/NAV с ЮГК/Селигдаром (`peer_universe='ru'`) — корректная относительная рамка, глобальные пиры — для измерения странового дисконта. Дополнительный вывод run'а — NAV-/EBITDA-бета к золоту (эталон BofA: EBITDA-бета ~14% на +10% Au).

### 13.7 Что осознанно НЕ внедряем сейчас

- Полноценный real options / LSM Monte Carlo (Brennan–Schwartz, Cortazar–Schwartz) — академически эталон, но избыточен для старта; stage haircut'ы покрывают 80% эффекта. Возврат в фазе 5+ при наличии времени.
- Стохастические модели цены (Schwartz–Smith two-factor) — для симуляции распределения NAV вместо точечных сценариев; кандидат в фазу 5+ вместе с ML-треком.

---

*Дорожная карта носит технический характер и не является инвестиционной рекомендацией. Прогнозные значения цены золота и NAV — сценарные оценки автора проекта.*
