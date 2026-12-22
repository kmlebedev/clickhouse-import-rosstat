# Реестр роадмапов и правила GitHub-трекера

> **2026-11-10.** ML-контур (модели, бэктесты, gate, MLflow-клиент, live-проверки) вынесен в [`kmlebedev/bi-ml-models`](https://github.com/kmlebedev/bi-ml-models). Команды `make cpi-*`, `make cb-comp-*`, `make key-rate-model`, `make ml-*`, `make ppi-*` и пути `scripts/models/...` ниже — исторические протоколы приёмки; актуальные команды и model cards — в README нового репозитория. Issue ML-пунктов (`role:ml`) с 2026-11-12 открываются в [`kmlebedev/bi-ml-models`](https://github.com/kmlebedev/bi-ml-models); файлы роадмапов, Project V2 и статусы пунктов остаются здесь, старые URL перенесённых issue редиректят на новые.


**Дата:** 17 октября 2026 г.
**Роль документа:** единый реестр всех роадмапов репозитория и правил трекера: слаги, границы владения, составной ID пункта, карта статусов и порядок заведения issue. Источник истины о работах — файлы роадмапов; GitHub (issue и Project V2) — журнал и вид.
**Сопутствующие документы:** спека [2026-10-17-github-tracker-design.md](superpowers/specs/2026-10-17-github-tracker-design.md), план [2026-10-17-github-tracker.md](superpowers/plans/2026-10-17-github-tracker.md), правило 12 [AGENTS.md](../AGENTS.md), скил [`.kimi-code/skills/github-tracker/SKILL.md`](../.kimi-code/skills/github-tracker/SKILL.md).
**Пункт роадмапа:** `infra/3.1` в [ROADMAP_INFRA.md](ROADMAP_INFRA.md).

---

## 1. Реестр роадмапов

| Слаг | Файл | Роль / граница владения | Схема item-id |
|---|---|---|---|
| `dcf-polyus` | [ROADMAP_DCF_POLYUS.md](ROADMAP_DCF_POLYUS.md) | золото → DCF → NAV PLZL; DCF-модель, парсеры Полюса, остаток фазы 3 | `0`–`5`, `3.1`–`7.3`, `phase-3-remaining-<тема>` |
| `gold-thesis` | [GOLD_THESIS_DATA_ROADMAP.md](GOLD_THESIS_DATA_ROADMAP.md) | данные и витрины тезисов по золоту; WGC/EIA/bold/news/фрахт/аналитические витрины | `phase-N`, `phase-N-followup-M`, `analytics-<витрина>` |
| `dcf-metals` | [ROADMAP_DCF_METALS.md](ROADMAP_DCF_METALS.md) | CHMF/MAGN/NLMK в `company_financials`; металлурги и `dashboard/chmf.json` | `step-1`–`step-8` |
| `key-rate` | [ROADMAP_KEY_RATE.md](ROADMAP_KEY_RATE.md) | контур прогноза ключевой ставки; ЦБ-источники, модель ставки, news-ленты контура | `1.1`–`1.11`, `phase-2-<тема>`, `phase-4-<тема>` |
| `infra` | [ROADMAP_INFRA.md](ROADMAP_INFRA.md) | общая инфраструктура, не принадлежит ни одному треку | `1.1`–`1.5`, `2.1`–`2.3`, `3.1`–`3.5`, `4.1`–`4.5`, `5.1`–`5.15` |
| `real-estate` | [ROADMAP_REAL_ESTATE.md](ROADMAP_REAL_ESTATE.md) | недвижимость как канал трансмиссии кредита: цена кредита, объёмы и ДДУ, индекс цен и сделки, доходность инвестиции | `1.1`–`1.5` |
| `ofz-market` | [ROADMAP_OFZ_MARKET.md](ROADMAP_OFZ_MARKET.md) | публичные данные и витрины рынка ОФЗ/ВДО; без стратегии, позиций и лимитов | `1.1`–`1.17` |
| `staging-ansible` | [rosstat-infra/docs/ROADMAP.md](https://github.com/kmlebedev/rosstat-infra/blob/main/docs/ROADMAP.md) | staging-деплой (Ansible) вынесен в `kmlebedev/rosstat-infra`; роадмап и трекер — в rosstat-infra, здесь остаются импортёры/данные; старые `make deploy-staging*` — заглушки | `0.x`–`8.x` (внешний трекер); регистрация — [#648](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/648) |
| `rosstat` | [ROADMAP_ROSSTAT.md](ROADMAP_ROSSTAT.md) | публичная статистика для широкой аудитории: демография, рынок труда, нацсчета и классификаторы Росстата; бюджет и госдолг как публичные данные Минфина; налоговая отчётность ФНС | `0`, `1.1`–`1.13` |

Слаг выведен из имени файла (у `GOLD_THESIS_DATA_ROADMAP.md` — `gold-thesis`). Шестой роадмап (`real-estate`) заведён решением владельца 2026-10-23; `ofz-market` — решением владельца 2026-10-24; `rosstat` — решением владельца 2026-11-01 с расширенной границей (Росстат + публичные бюджет/госдолг Минфина + налоговая отчётность ФНС); следующий новый роадмап — снова только решением владельца.

**Правило владения:** пункт живёт ровно в одном роадмапе — том, чья шапка или §1 объявляет его своим. В других файлах — только ссылка. Если работа упомянута в двух файлах, канонический владелец определяется по этому правилу, а второй файл получает ссылку на issue владельца.

Примеры границ:

- `fred`/`bls`/`bea`/`wgc`/`eia`/`bold` — владелец `gold-thesis`; `dcf-polyus` фаза 1 ссылается, своих issue не заводит.
- Прогноз ключевой ставки — владелец `key-rate`; `dcf-polyus` §13.1 потребляет его как вход.
- Металлурги — владелец `dcf-metals`; `dcf-polyus` §12 (peers) ссылается.
- Росстат, бюджет и госдолг Минфина, налоговая отчётность ФНС — владелец `rosstat`; рынок ОФЗ, аукционы и стресс-витрины долга — владелец `ofz-market`.
- Архив, приёмка, дашборды, деплой — владелец `infra`; трековые роадмапы ссылаются.

## 2. Составной ID и заголовок issue

Канонический ключ пункта: `<slug>/<item-id>`.

Примеры формата:

- `infra/1.1`, `key-rate/1.9`, `dcf-polyus/7.3`, `dcf-metals/step-4`;
- `gold-thesis/phase-3-followup-2`;
- `gold-thesis/analytics-v-gold-floor`;
- `dcf-polyus/7.1`.

Labels: `roadmap:<slug>` — группировка до появления Project V2; `role:<role>` — роль исполнения (`go`, `python`, `ml`, `research`, `mixed`, `shared`), ровно один на issue; `needs-answer` — пока в issue есть открытый вопрос Q&A. Обязательных labels у шаблона нет: до шага `infra/3.2` форма работает без предварительной настройки репозитория.

Заголовок issue: `[<slug>/<item-id>] <короткое имя пункта>`.

- `[key-rate/1.9] Telegram-молния Интерфакса и винтажные версии`
- `[infra/1.1] Винтажная база: архив версий файлов источников`
- `[dcf-metals/step-4] Парсер CHMF + NLMK`

Слаг в заголовке обязателен: он снимает коллизию одинаковых номеров (`1.1` есть и в `infra`, и в `key-rate`) и делает issue читаемой без Project.

## 3. Краткая карта статусов

| В роадмапе | В Project V2 |
|---|---|
| `❌`, «не начато», «план, не начато», нет маркера | `Todo` |
| `⏳`, `🔶`, «срез сделан», «остаток пункта», «в работе» | `In Progress` |
| PR открыт, «статус финализируется после мержа PR» | `In Review` |
| `✅` + протокол приёмки в PR + PR смержен | `Done` |
| внешний блокер | `Blocked` |

`✅ сделан этим PR` до мержа — это `In Review`, не `Done`. `✅` с оговоркой «статус финализируется после мержа PR» до мержа читается как `In Review`; `Done` — только после мержа и протокола. Статус в роадмапе обновляется тем же PR, что и реализация.

## 4. Порядок добавления нового пункта

1. **Сначала правка владеющего роадмапа**: пункт, его критерий приёмки и место в фазах появляются в файле.
2. **Затем issue** с составным ID и заголовком `[<slug>/<item-id>] <короткое имя>` (шаблон — [`.github/ISSUE_TEMPLATE/roadmap-item.yml`](../.github/ISSUE_TEMPLATE/roadmap-item.yml)).
3. **Новый роадмап** — только решением владельца: сначала он попадает в этот реестр строкой (слаг, файл, граница владения, схема ID), потом в нём появляются пункты.
4. **После мержа PR, изменившего этот реестр или владеющий роадмап, — синхронизация.** Агент сверяет открытые пункты с issue, создаёт отсутствующие, обновляет заголовок/тело/поля Project V2; issue автоматически не закрывает, расхождения и кандидатов на закрытие выносит в отчёт. Запуск — в той же сессии; если мерж был вне сессии, при следующем старте по merge-коммиту. Повторный запуск идемпотентен; операции — скил `github-tracker` §10, GitHub-вызовы — через MCP `mcp__github__*` (`gh` CLI — фолбэк).

Незапланированная работа не делается «попутно»: она становится пунктом владеющего роадмапа, а уже потом — issue.

## 5. Где лежат правила и операции

- Модель трекера, поля и виды Project V2 — спека [2026-10-17-github-tracker-design.md](superpowers/specs/2026-10-17-github-tracker-design.md) (§6–§7 — поля и виды).
- Пошаговые операции: issue, Project V2, sub-issues, Q&A, PR, аудит — скил [`.kimi-code/skills/github-tracker/SKILL.md`](../.kimi-code/skills/github-tracker/SKILL.md). GitHub-вызовы — через MCP `mcp__github__*` (`issue_read`/`issue_write`, `search_issues`/`list_issues`, `projects_list`/`projects_write`, `pull_request_read`); `gh` CLI — фолбэк, если MCP-инструменты недоступны.
- Обязательная норма для ассистента — правило 12 [AGENTS.md](../AGENTS.md); шаблон PR — [`.github/pull_request_template.md`](../.github/pull_request_template.md).
- Приёмка пункта и протокол живой приёмки — [IMPORTER_PACKAGE_STANDARD.md](IMPORTER_PACKAGE_STANDARD.md) §16.1 п. 8 и [ROADMAP_INFRA.md](ROADMAP_INFRA.md) §7.

## 6. Живой Project V2

- **Project:** [clickhouse-import-rosstat — Roadmap](https://github.com/users/kmlebedev/projects/11) (number 11), привязан к репозиторию.
- **Items:** 76 — 57 новых issue открытого фронта (#109–#165) + 19 существующих; #105 (`infra/3.3`) и #47 (`gold-thesis/phase-5`) не дублируются.
- **Inbox:** 11 issue без роадмапа — #90, #89, #88, #85, #81, #77, #76, #58, #52, #51, #48.
- **Закрыты как принятые:** #86, #75, #74, #42; в Project отмечены `Done`.
- **Поля и виды:** по спеке [2026-10-18-github-project-v2-design.md](superpowers/specs/2026-10-18-github-project-v2-design.md) §3–§4.
- **`ofz-market`:** пункты этого роадмапа ведутся в отдельном приватном Project V2 `Treasury Autopilot — Roadmap`; ссылка не публикуется, состав и статусы — в GitHub issue с label `roadmap:ofz-market`.

До появления Project issue и labels работали без него; live-режим — шаг `infra/3.2`.
