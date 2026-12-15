ROSSTAT_ENV ?= $(HOME)/.config/rosstat/env
-include $(ROSSTAT_ENV)
export

# Staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra (Ansible).
# Цели deploy-staging*, staging-precheck, deploy, upgrade-staging, grafana-provision-*,
# grafana-deploy-staging, mcp-user-staging, mcp-auth-test оставлены заглушками с exit 1.
# Новые команды — site.yml/verify.yml/clickhouse-upgrade.yml/mlflow-upgrade.yml/grafana-dashboards.yml
# в rosstat-infra (ansible/README.md, docs/RUNBOOK.md).


BINARY    := clickhouse-import-rosstat
BUILD_DIR := build
TARGET    := $(BUILD_DIR)/$(BINARY)

CH_BIN       ?= $(or $(shell command -v clickhouse 2>/dev/null),$(lastword $(sort $(wildcard $(HOME)/.clickhouse/versions/*/clickhouse))))
CH_DIR       ?= $(HOME)/clickhouse-dev/.clickhouse/servers/dev
CH_DATA      := $(CH_DIR)/data
CH_PID       := $(CH_DIR)/clickhouse.pid
CH_LOG       := $(CH_DIR)/clickhouse.log
CH_HTTP_PORT ?= 8123
CH_TCP_PORT  ?= 9000

# Локальный стенд Grafana (make grafana-up/down): данные, логи и плагины лежат вне
# репозитория в $(GF_DIR), в репозитории — только провижининг датасорса.
GF_BIN       ?= $(shell command -v grafana 2>/dev/null)
GF_PREFIX    := $(realpath $(dir $(realpath $(GF_BIN)))/..)
# И CLI, и серверу нужен homepath: без него они не находят conf/defaults.ini
# («Could not find config defaults»). У brew-раскладки homepath — share/grafana рядом
# с bin/grafana, у tarball — сам префикс.
GF_HOMEPATH  ?= $(or $(wildcard $(GF_PREFIX)/share/grafana),$(GF_PREFIX))
GF_DIR       ?= $(HOME)/grafana-dev
GF_PORT      ?= 3000
# Версия плагина: формат запроса дашборда подтверждён живым экспортом 4.3.2 (grafana/clickhouse.go).
GRAFANA_PLUGIN_VERSION ?= 4.3.2
# Business Charts (Volkov Labs) для ECharts-панелей (infra/5.14): формат options подтверждён
# живым экспортом 7.2.5 (grafana/echarts.go); плагин загружается при старте — после установки
# dev-стенд перезапускается.
GRAFANA_ECHARTS_PLUGIN_VERSION ?= 7.2.5
GF_PID       := $(GF_DIR)/grafana.pid
GF_LOG       := $(GF_DIR)/grafana.log
GF_PLUGINS   := $(GF_DIR)/plugins

# Деплой дашбордов на тест-стенд и smoke (make grafana-deploy-test / grafana-check).
# gcx работает на переменных окружения: конфиг ~/.config/gcx не нужен, контексты не сохраняются,
# поэтому в CI достаточно GRAFANA_SERVER/GRAFANA_TOKEN. Для on-prem gcx 1.5.0 дополнительно
# требует org-id — без него «missing stacks.default.grafana.org-id» (проверено на стенде 13.2.3).
# Токен подставляется в GRAFANA_TOKEN на уровне make, а не префиксом команды в рецепте: тогда он
# уходит в окружение процесса gcx (make экспортирует переменные) и не светится в командной строке.
# Список uid всех дашбордов контура — источник истины для деплоя и smoke: цели ниже идут по нему
# циклом, поэтому новый дашборд добавляется здесь одной строкой (свои uid генератор grafana/ знает сам).
DASHBOARDS       := gold-thesis key-rate-publications finance-polyus transaq-trades urals-budget-rule bond-attractiveness bond-calculator
GRAFANA_TEST_URL ?= http://localhost:3000
GRAFANA_ORG_ID   ?= 1
GRAFANA_TOKEN    ?= $(GRAFANA_TEST_TOKEN)

# Staging-стенд Grafana (make grafana-deploy-staging): доступ только через ssh-туннель на :3001 —
# порт 3001, чтобы не конфликтовать с локальным стендом на :3000; туннель поднимает владелец руками
# (конвенция та же, что у make mcp-check).
GRAFANA_STAGING_URL ?= http://localhost:3001

# Grafana MCP: локально — stdio (.kimi-code/mcp.json), на staging — loopback-сервис
# mcp-grafana на 127.0.0.1:$(GRAFANA_MCP_PORT). Наружу порт не публикуется: доступ через
# ssh-туннель (конвенция та же, что у Grafana :3001). Токен — Admin: gcx-дашборды не видны
# ролям Viewer/Editor (403 на Grafana 13), а --disable-write оставляет MCP read-only.
# Локально обычно подходит GRAFANA_TEST_TOKEN, если его сервис-аккаунт Admin.
GRAFANA_MCP_VERSION   ?= 2.2.0
GRAFANA_MCP_PORT      ?= 8000
# Локальный порт ssh-туннеля к MCP; он же входит в --allowed-hosts юнита.
GRAFANA_MCP_TUNNEL_PORT ?= 8001
GRAFANA_MCP_TOKEN     ?= $(GRAFANA_TEST_TOKEN)
# Пусто — stdio к $(GRAFANA_TEST_URL); URL вида http://localhost:8001/mcp — staging через туннель.
GRAFANA_MCP_URL       ?=
GRAFANA_MCP_CHECK_UID ?= gold-thesis

MCP_USER     ?= kimi_reader
MCP_PY       ?= 3.12
MCP_VERSION  ?= 0.7.0
MCP_CMD      := uv run --with mcp-clickhouse==$(MCP_VERSION) --python $(MCP_PY) mcp-clickhouse

# Адрес MCP-проверки. Для staging поднимите туннель и переопределите:
#   ssh -N -L 8123:127.0.0.1:8123 palmshell &
#   make mcp-check MCP_CHECK_HOST=127.0.0.1 MCP_CHECK_PORT=8123
MCP_CHECK_HOST ?= localhost
MCP_CHECK_PORT ?= $(CH_HTTP_PORT)

# MLflow staging: версия сервера для deploy-staging-mlflow. Клиентские цели
# (mlflow-up/export/backfill/register/promote, ml-gate, ml-live-check) живут
# в kmlebedev/bi-ml-models; здесь остаётся только staging-юнит.
MLFLOW_VERSION ?= 3.17.1

# Деплой на staging (см. deploy/staging/README.md). Хост задаётся без правок Makefile.
STAGING_HOST     ?= palmshell
STAGING_BIN_DIR  ?= /root/.local/bin
STAGING_ENV_FILE ?= /etc/clickhouse-import-rosstat.env
# Публичный MCP (HTTPS прямо в mcp-clickhouse, см. deploy/staging/mcp_clickhouse_tls.py).
STAGING_MCP_LIB_DIR ?= /usr/local/lib/clickhouse-import-rosstat
MCP_PUBLIC_HOST  ?= mcp.selfinvesting.ru
MCP_PUBLIC_PORT  ?= 8443
MCP_PUBLIC_URL   := https://$(MCP_PUBLIC_HOST):$(MCP_PUBLIC_PORT)
MCP_CERT_EMAIL   ?=
# smoke на хосте: публичное имя → loopback, чтобы проверять сертификат и имя без выхода наружу
MCP_SMOKE_CURL   := --resolve $(MCP_PUBLIC_HOST):$(MCP_PUBLIC_PORT):127.0.0.1
STAGING_DAGU_BASE ?= deploy/staging/dagu-base.yaml
DAGU_VERSION     ?= v2.18.2
# Ansible-обновление ClickHouse на staging (см. deploy/staging/ansible/README.md).
ANSIBLE_PLAYBOOK ?= ansible-playbook
CLICKHOUSE_UPGRADE_PLAYBOOK := deploy/staging/ansible/clickhouse-upgrade.yml
ANSIBLE_ARGS ?=

# Docs-портал GitHub Pages: версия mkdocs-material общая с .github/workflows/pages.yml.
MKDOCS_VERSION ?= 9.7.7
MKDOCS := uv run --with mkdocs-material==$(MKDOCS_VERSION) --python 3.12 mkdocs

.PHONY: BINARY BUILD_DIR TARGET CH_DATA CH_PID CH_LOG GF_PREFIX GF_PID GF_LOG GF_PLUGINS DASHBOARDS MCP_CMD MCP_PUBLIC_URL MCP_SMOKE_CURL MKDOCS all lint fmt vet test build run ch-up ch-down ch-status ch-sql dev-check env-check STATS_key_rate_sources STATS_gold_thesis_sources STATS_rosstat_sources import mp-llm-eval archive-registry archive-list archive-restore build-ingest run-ingest mcp-run mcp-user edisclosure-login edisclosure-collect mcp-check grafana-mcp-run grafana-mcp-check mcp-auth-test staging-precheck deploy-staging-binary deps clean DAGU_URL deploy-staging-dagu-base deploy-staging-dagu deploy-staging-mcp deploy-staging-mcp-grafana deploy-staging-mlflow deploy-staging-data deploy deploy-staging deploy-staging-preflight deploy-staging-mcp-cert deploy-staging-smoke deploy-staging-notify-test upgrade-staging deploy-staging-clickhouse mcp-user-staging grafana-build grafana-validate grafana-up grafana-down grafana-deploy-test grafana-check grafana-test-token grafana-provision-staging grafana-provision-alerting-staging grafana-deploy-staging info docs-check docs-build docs-serve graphify-update

all: lint test build build-ingest

# lint падает, если что-то не отформатировано, затем запускает golangci-lint,
# если он установлен. CI выполняет те же проверки.
lint:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "gofmt needed:"; echo "$$unformatted"; exit 1; fi
	@if command -v golangci-lint >/dev/null 2>&1; then golangci-lint run ./...; \
	else echo "golangci-lint not installed, skipping"; fi

fmt:
	gofmt -w .

vet:
	go vet ./...

test:
	go vet ./...
	go test -race ./...

# Статическая сборка linux/amd64 без cgo: сервер ClickHouse + Dagu (ARCHITECTURE.md §5).
build:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o $(TARGET) .

# Нужен CLICKHOUSE_URL в окружении; CLICKHOUSE_IMPORT_STAT фильтрует импортёры.
run: build
	./$(TARGET)

# Локальный ClickHouse для проверок; данные вне репозитория (CH_DIR), бинарник ищется в PATH или ~/.clickhouse.
ch-up:
	@if curl -sf -m 2 http://localhost:$(CH_HTTP_PORT)/ping >/dev/null 2>&1; then \
		echo "ClickHouse уже отвечает на порту $(CH_HTTP_PORT)"; \
	elif [ -f "$(CH_PID)" ] && kill -0 $$(cat "$(CH_PID)") 2>/dev/null; then \
		echo "ClickHouse уже запускается/запущен (PID $$(cat "$(CH_PID)")), второй сервер не поднимается"; \
	else \
		test -n "$(CH_BIN)" || { echo "clickhouse не найден: задайте CH_BIN=/путь/к/clickhouse"; exit 1; }; \
		mkdir -p "$(CH_DATA)"; \
		cd "$(CH_DIR)"; \
		nohup "$(CH_BIN)" server -- --path="$(CH_DATA)/" --http_port=$(CH_HTTP_PORT) --tcp_port=$(CH_TCP_PORT) >"$(CH_LOG)" 2>&1 & \
		echo $$! > "$(CH_PID)"; \
		for i in $$(seq 1 60); do kill -0 $$(cat "$(CH_PID)") 2>/dev/null || break; curl -sf -m 1 http://localhost:$(CH_HTTP_PORT)/ping >/dev/null 2>&1 && break; sleep 1; done; \
		if kill -0 $$(cat "$(CH_PID)") 2>/dev/null && curl -sf -m 2 http://localhost:$(CH_HTTP_PORT)/ping >/dev/null 2>&1; then \
			echo "ClickHouse запущен, PID $$(cat "$(CH_PID)"), лог $(CH_LOG)"; \
		else \
			echo "ClickHouse не поднялся, смотрите $(CH_LOG)"; exit 1; \
		fi; \
	fi

# Останавливает сервер и ждёт завершения до 60 с. Если процесс пережил сигнал, pid-файл
# НЕ удаляется: иначе следующий ch-down не найдёт процесс, а ch-up скажет «уже отвечает».
ch-down:
	@if [ -f "$(CH_PID)" ] && kill -0 $$(cat "$(CH_PID)") 2>/dev/null; then \
		kill $$(cat "$(CH_PID)"); \
		for i in $$(seq 1 60); do kill -0 $$(cat "$(CH_PID)") 2>/dev/null || break; sleep 1; done; \
		if kill -0 $$(cat "$(CH_PID)") 2>/dev/null; then \
			echo "ClickHouse не завершился за 60 с, PID-файл $(CH_PID) сохранён: повторите make ch-down"; \
		else \
			rm -f "$(CH_PID)"; echo "ClickHouse остановлен"; \
		fi; \
	else \
		echo "PID-файл $(CH_PID) не найден или процесс не запущен (сервер, поднятый вне make, не останавливается)"; \
	fi

ch-status:
	@curl -sf -m 2 http://localhost:$(CH_HTTP_PORT)/ping >/dev/null 2>&1 && echo "ClickHouse отвечает на порту $(CH_HTTP_PORT)" || echo "ClickHouse не отвечает на порту $(CH_HTTP_PORT)"

# Прогон SQL-файла в локальный ClickHouse: make ch-sql FILE=sql/events_calendar_q4_2026.sql
# Файл должен лежать в репозитории (путь относительный). Многострочные скрипты — через --multiquery.
# Подключается пользователем CH_USER (по умолчанию default, локальный dev-сервер без пароля);
# CH_USER_PASSWORD задавайте, только если пользователю нужен пароль.
FILE ?=
CH_USER ?= default
CH_USER_PASSWORD ?=
ch-sql:
	@test -n "$(FILE)" || { echo "укажите файл: make ch-sql FILE=sql/events_calendar_q4_2026.sql"; exit 1; }
	@test -f "$(FILE)" || { echo "файл не найден: $(FILE)"; exit 1; }
	@test -n "$(CH_BIN)" || { echo "clickhouse не найден: задайте CH_BIN=/путь/к/clickhouse"; exit 1; }
	@curl -sf -m 2 http://localhost:$(CH_HTTP_PORT)/ping >/dev/null 2>&1 || { echo "ClickHouse не отвечает: make ch-up"; exit 1; }
	"$(CH_BIN)" client --user "$(CH_USER)" --password "$(CH_USER_PASSWORD)" --multiquery < "$(FILE)"

# Локальный MLflow (infra/4.2). Сервер запускается через uv run --with: mlflow не попадает
# в зависимости репозитория. Окружение прогревается до старта, чтобы 60-секундный цикл
# готовности не тратился на первое скачивание пакета.
#
# Артефакты — через прокси сервера: --artifacts-destination задаёт каталог хранения, а
# --default-artifact-root НЕ передаётся, чтобы новый эксперимент получил корень
# mlflow-artifacts:/ и --serve-artifacts действительно проксировал upload с клиента.
# С --default-artifact-root <локальный путь> MLflow возвращает его как artifact_location,
# и удалённый клиент (staging через SSH-туннель) писал бы в несуществующий локальный путь.
# ⚠️ Уже созданный default experiment хранит старый artifact_location в SQLite: его нужно
# сбросить/пересоздать (или завести новый эксперимент) — иначе проксирование не включится.
#
# PID-файл проверяется по идентичности процесса (`ps -p PID -o command=` содержит mlflow):
# устаревший/чужой PID не считается работающим сервером.
# Проверка окружения разработчика: наличие инструментов и версий.
dev-check:
	@for t in go gofmt golangci-lint uv curl; do \
		if command -v $$t >/dev/null 2>&1; then echo "OK   $$t: $$(command -v $$t)"; else echo "НЕТ  $$t (установка: см. README, раздел «Зависимости для разработки»)"; fi; \
	done
	@test -n "$(CH_BIN)" && echo "OK   clickhouse: $(CH_BIN)" || echo "НЕТ  clickhouse (задайте CH_BIN или установите ClickHouse)"

# Показывает, какие ключи заданы в окружении (файл $(ROSSTAT_ENV)); значения не выводятся.
env-check:
	@echo "файл окружения: $(ROSSTAT_ENV) $$(test -f $(ROSSTAT_ENV) && echo найден || echo НЕ НАЙДЕН)"
	@for v in BEA_API_KEY BLS_API_KEY EIA_API_KEY CLICKHOUSE_URL CLICKHOUSE_PASSWORD; do \
		if [ -n "$$(printenv $$v)" ]; then echo "OK   $$v задан"; else echo "НЕТ  $$v не задан (см. README, раздел «Ключи и окружение»)"; fi; \
	done
	@if [ -n "$$ARCHIVE_YANDEX_TOKEN" ]; then echo "OK   ARCHIVE_YANDEX_TOKEN задан"; else echo "НЕТ  ARCHIVE_YANDEX_TOKEN не задан (нужен при ARCHIVE_BACKEND=yandex)"; fi
	@if [ -n "$$GRAFANA_TEST_TOKEN" ]; then echo "OK   GRAFANA_TEST_TOKEN задан"; else echo "НЕТ  GRAFANA_TEST_TOKEN не задан (нужен для make grafana-deploy-test: сервис-аккаунт Editor на $(GRAFANA_TEST_URL))"; fi
	@if [ -n "$$GRAFANA_STAGING_TOKEN" ]; then echo "OK   GRAFANA_STAGING_TOKEN задан"; else echo "НЕТ  GRAFANA_STAGING_TOKEN не задан (нужен для make grafana-deploy-staging: сервис-аккаунт Editor на staging, доступ через туннель $(GRAFANA_STAGING_URL))"; fi
	@if [ -n "$$GRAFANA_MCP_TOKEN" ]; then echo "OK   GRAFANA_MCP_TOKEN задан"; else echo "НЕТ  GRAFANA_MCP_TOKEN не задан (нужен для make grafana-mcp-check: Admin-токен; локально обычно GRAFANA_TEST_TOKEN, на staging — mcp-grafana-admin)"; fi

# Локальный прогон одного импортёра или группы: make import STAT=bea / STAT=key_rate_sources
# (нужны CLICKHOUSE_URL и ключи источников из $(ROSSTAT_ENV)).
STAT ?=

# Группа «источники контура ключевой ставки»: make import STAT=key_rate_sources.
# Группа — не импортёр, а именованный список Name() через запятую: main.go принимает
# список (CLICKHOUSE_IMPORT_STAT=a,b), запускает выбранные импортёры в одном процессе и
# одном соединении, а ошибка одного не останавливает остальные (итоговый код — 1).
# Порядок исполнения — порядок регистрации в chimport.Stats, а не порядок списка; пробелы
# после запятых (перенос строки) parseImportFilter срезает TrimSpace. Новая группа — новая
# переменная STATS_<имя>, рецепт import её подхватывает без правок.
# Состав — контракт публикации (docs/KEY_RATE_PUBLICATIONS.md §6) и карта каналов
# (docs/KEY_RATE_CHANNELS.md §8/§8.1); обоснование состава — docs/publications/README.md.
STATS_key_rate_sources := \
	cbr_key_rate,cbr_currency_usd,cbr_m2,cbr_credit_m2x,\
	cbr_loans_to_corporations,cbr_loans_to_individuals,cbr_households_b_mes,\
	cbr_infl_exp,cbr_bank_int_rate,cbr_int_rate_loans,cbr_ruania,cbr_indicators_cpd,\
	cbr_zcyc,cbr_mp_survey,cbr_mo_br,cbr_mp_summary,cbr_bop_est,cbr_bop_standard,\
	cbr_dip_bulletin,cbr_mt_forecast,cbr_form101,cbr_ccyb_indicators,\
	cbr_risk_weight_addons,cbr_mpl,cbr_mp_bsu_map,cbr_publication_calendar,\
	rosstat_ipc_mes,rosstat_ipc_weeks,rosstat_bi_cpi_weekly,rosstat_ipc_weeks_bulletins,\
	rosstat_labour_force_mes,rosstat_salaries_mes,rosstat_vvp_kvartal,\
	minfin_fed_bud_mes,minfin_fed_bud_mesyats,minfin_oil_gas_mes,\
	minfin_debt_stock,minfin_debt_service,minfin_ofz_auction,\
	moex_market,keyrate_futures,ofz_curve,\
	sber_consumper_spending_index,sber_izmenenie_trat,bank_company_metrics,domrf_mortgage,\
	fedstat_weekly_prices,fedstat_ipc,news_watch,events_calendar
# В Makefile выше стоит голый export (строка 2): без unexport имя группы с запятыми и
# пробелами уехало бы в окружение дочернего процесса.
unexport STATS_key_rate_sources

# Группа «источники дашборда gold-thesis»: make import STAT=gold_thesis_sources.
# Состав — по рядам дашборда: цена (панели 1–3) → ставки США (DFII10/DGS10/T5YIE,
# панель 3 и 10) → дизельный канал (панель 4) → CPI/PPI (панель 5) → ETF WGC (панель 6)
# → резервы ЦБ (панели 7 и 13) → дневной ETF-контур bold (панель 12). Дашборд читает
# витрины этих импортёров (ARCHITECTURE §6.7). Осознанно вне группы: moex_market
# (Brent brent_front обновляет контур MOEX / key_rate_sources), manual/webbridge-ряды
# v_gold_dashboard (dxy, crack_ulsd_proxy, fedwatch_dec_hike, etf_flows_month —
# сессионный сбор WebBridge/ручной ввод), прогнозы v_gold_forecasts/v_forecast_accuracy
# (запись через ingest). Спека — docs/superpowers/specs/2026-11-05-gold-thesis-sources-echarts-design.md.
STATS_gold_thesis_sources := \
	gold_prices,fred,eia,bls,\
	wgc_etf_flows,wgc_cb_reserves,bold_etf_flows
unexport STATS_gold_thesis_sources

# Группа «все ряды Росстата»: make import STAT=rosstat_sources. Порядок — как в
# dagu/rosstat.yaml, чтобы проверка совпадала с расписанием: недельный ИПЦ первым,
# хвост (ИЦП по ВЭД/товарам, веса) последним. Это диагностическая группа, а не
# контракт публикации: в key_rate_sources входят семь рядов Росстата, здесь — все
# одиннадцать, включая бюллетени недельного ИПЦ и ОКВЭД2. Ошибка источника не
# останавливает остальные импортёры (main.go идёт по списку), поэтому прогон на
# частично недоступном сайте даёт полную картину, а не первый отказ.
STATS_rosstat_sources := \
	rosstat_ipc_mes,rosstat_ipc_weeks,rosstat_salaries_mes,rosstat_vvp_kvartal,\
	rosstat_labour_force_mes,rosstat_ipc_weeks_bulletins,rosstat_okved2,\
	rosstat_ppi_ved,rosstat_bi_cpi_weekly,rosstat_ppi_product,rosstat_ppi_weights
unexport STATS_rosstat_sources

import:
	@test -n "$(STAT)" || { echo "укажите импортёр: make import STAT=bea"; exit 1; }
	@if [ -n "$(STATS_$(STAT))" ]; then echo "группа $(STAT): $(STATS_$(STAT))"; fi
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(BINARY)-native .
	CLICKHOUSE_IMPORT_STAT="$(or $(STATS_$(STAT)),$(STAT))" ./$(BUILD_DIR)/$(BINARY)-native

# Offline replay of an explicit MCP export; no database or model calls.
.PHONY: mp-channel-replay
mp-channel-replay:
	go test ./cbr -run '^TestMPChannelPolarityReplay$$' -v -count=1

# Живой harness сравнения LLM-моделей разметки cbr_mp_summary (спека §3.4): читает документы
# ЦБ и ClickHouse, пишет артефакты в $(CURDIR)/build/mp-llm-eval (MP_LLM_EVAL_OUT).
# Требует MP_LLM_EVAL=1 и MP_SUMMARY_LLM_MODELS в командной строке make; без первого тест
# пропускается. Ключи провайдеров — из $(ROSSTAT_ENV) (в командной строке их не передают).
mp-llm-eval:
	MP_LLM_EVAL_OUT=$(or $(MP_LLM_EVAL_OUT),$(CURDIR)/build/mp-llm-eval) \
	go test -tags mpeval ./cbr -run TestMPLLMEvalLive -v -count=1 -timeout 3h

# Git-зеркало реестра винтажного архива (make archive-registry [ARCHIVE_BACKEND=yandex]):
# скачивает registry.jsonl из хранилища в docs/archive/; коммит — ручной/периодический.
archive-registry:
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(BINARY)-native .
	ARCHIVE_ACTION=registry ./$(BUILD_DIR)/$(BINARY)-native

# Листинг версий винтажного архива (make archive-list [ARCHIVE_BACKEND=yandex]
# [ARCHIVE_LIST_SOURCE=…] [ARCHIVE_RECONCILE=1]): печатает строки реестра, помечает дубли
# содержимого, а с ARCHIVE_RECONCILE=1 сверяет хранилище с реестром (нужен бэкенд с листингом —
# сегодня local) и завершается кодом 1 при объектах без строк. Значения env не печатаются.
archive-list:
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(BINARY)-native .
	ARCHIVE_ACTION=list ./$(BUILD_DIR)/$(BINARY)-native

# Восстановление БД из винтажного архива (make archive-restore STAT=<импортёр> [ARCHIVE_BACKEND=…]):
# байты версии берутся из архива, префлайт и повторная архивация не выполняются — сеть источника
# не вызывается вовсе (сам архив может быть сетевым: yandex). STAT обязателен: случайный
# «восстановить всё» недопустим.
archive-restore:
	@test -n "$(STAT)" || { echo "укажите импортёр: make archive-restore STAT=rosstat_ipc_weeks_bulletins"; exit 1; }
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(BINARY)-native .
	ARCHIVE_ACTION=restore CLICKHOUSE_IMPORT_STAT=$(STAT) ./$(BUILD_DIR)/$(BINARY)-native

# Ingest-сервис контура прогноза (единственный путь записи в model_runs/forecast_log/macro_series).
# Нужны CLICKHOUSE_URL и INGEST_TOKEN из $(ROSSTAT_ENV); INGEST_ADDR по умолчанию :8081.
build-ingest:
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/ingest ./cmd/ingest

run-ingest: build-ingest
	./$(BUILD_DIR)/ingest

# MCP-сервер mcp-clickhouse в режиме stdio (обычно его запускает Kimi сам; здесь — для ручной отладки).
# Пароль берётся из CLICKHOUSE_PASSWORD окружения, в Makefile не хранится.
mcp-run:
	@test -n "$$CLICKHOUSE_PASSWORD" || { echo "задайте CLICKHOUSE_PASSWORD (пароль пользователя $(MCP_USER))"; exit 1; }
	CLICKHOUSE_HOST=localhost CLICKHOUSE_PORT=$(CH_HTTP_PORT) CLICKHOUSE_SECURE=false CLICKHOUSE_VERIFY=false \
	CLICKHOUSE_USER=$(MCP_USER) CLICKHOUSE_DATABASE=default CLICKHOUSE_MCP_SERVER_TRANSPORT=stdio \
	$(MCP_CMD)

# Создание пользователя MCP и грантов из sql/mcp_kimi_reader.sql на локальном ClickHouse.
# Пароль берётся из CLICKHOUSE_PASSWORD и подставляется в памяти, в файлы не пишется.
# Запускать после импорта витрин (make import STAT=...): GRANT на несуществующую витрину падает.
mcp-user:
	@test -n "$$CLICKHOUSE_PASSWORD" || { echo "задайте CLICKHOUSE_PASSWORD (пароль пользователя $(MCP_USER))"; exit 1; }
	@curl -sf -m 2 http://localhost:$(CH_HTTP_PORT)/ping >/dev/null 2>&1 || { echo "ClickHouse не отвечает: make ch-up"; exit 1; }
	python3 scripts/mcp_setup_user.py

# Сид поактивного AISC Полюса, экстраполированный на LOM: калибровка по пресс-релизам
# 4Q/FY 2018-2021 (фикстуры в scripts/testdata), факт добычи из databook_polyus.
# Пишет sql/dcf_mine_plans_seed.sql и polyus_lom_reconciled_long.csv, в ClickHouse НЕ пишет —
# вставка отдельно: make ch-sql FILE=sql/dcf_mine_plans_seed.sql.
# Документы e-disclosure.ru: headed Chrome с постоянным профилем build/edisclosure-profile
# (gitignored, 0700). Капчу решает владелец вручную; коллектор только ждёт её --wait секунд.
# login — сохранить профиль; collect — собрать build/edisclosure/{manifest.json,documents.jsonl}
# (каталог переопределяется EDISCLOSURE_OUT или ARGS="--out ..."). Секреты не печатаются.
edisclosure-login:
	uv run --with playwright --with beautifulsoup4 --with lxml --with requests --python 3.12 \
		python3 scripts/edisclosure_collect.py login

edisclosure-collect:
	uv run --with playwright --with beautifulsoup4 --with lxml --with requests --python 3.12 \
		python3 scripts/edisclosure_collect.py collect $(ARGS)

# Smoke-проверка MCP end-to-end: поднимает сервер, вызывает list_tables и run_query по витринам,
# проверяет, что сырая таблица закрыта. Нужен запущенный ClickHouse (make ch-up) и CLICKHOUSE_PASSWORD.
mcp-check:
	@test -n "$$CLICKHOUSE_PASSWORD" || { echo "задайте CLICKHOUSE_PASSWORD (пароль пользователя $(MCP_USER))"; exit 1; }
	@curl -sf -m 2 http://$(MCP_CHECK_HOST):$(MCP_CHECK_PORT)/ping >/dev/null 2>&1 || { echo "ClickHouse на $(MCP_CHECK_HOST):$(MCP_CHECK_PORT) не отвечает: make ch-up (или поднимите туннель)"; exit 1; }
	CLICKHOUSE_HOST=$(MCP_CHECK_HOST) CLICKHOUSE_PORT=$(MCP_CHECK_PORT) CLICKHOUSE_SECURE=false CLICKHOUSE_VERIFY=false \
	CLICKHOUSE_USER=$(MCP_USER) CLICKHOUSE_DATABASE=default MCP_VERSION=$(MCP_VERSION) \
	uv run --with mcp-clickhouse==$(MCP_VERSION) --with mcp --python $(MCP_PY) python scripts/mcp_check.py

# Grafana MCP: ручной stdio-запуск (аналог mcp-run) и end-to-end smoke.
# Сервер стартует с --disable-write и не открывает порт; токен — тот же,
# что у деплоя дашбордов (GRAFANA_TEST_TOKEN).
grafana-mcp-run:
	@test -n "$$GRAFANA_MCP_TOKEN" || { echo "задайте Admin-токен в GRAFANA_MCP_TOKEN (или GRAFANA_TEST_TOKEN, если он Admin)"; exit 1; }
	@curl -sf -m 2 $(GRAFANA_TEST_URL)/api/health >/dev/null 2>&1 || { echo "Grafana на $(GRAFANA_TEST_URL) не отвечает: make grafana-up"; exit 1; }
	GRAFANA_URL=$(GRAFANA_TEST_URL) GRAFANA_SERVICE_ACCOUNT_TOKEN="$$GRAFANA_MCP_TOKEN" \
	uv tool run --python $(MCP_PY) --from mcp-grafana==$(GRAFANA_MCP_VERSION) mcp-grafana --disable-write --usage-stats=disabled

# Smoke Grafana MCP. Без GRAFANA_MCP_URL — stdio к локальной Grafana; с URL — streamable HTTP
# к staging через туннель (например, GRAFANA_MCP_URL=http://localhost:8001/mcp), токен не нужен.
grafana-mcp-check:
	@if [ -z "$(GRAFANA_MCP_URL)" ]; then \
		test -n "$$GRAFANA_MCP_TOKEN" || { echo "задайте Admin-токен в GRAFANA_MCP_TOKEN (или GRAFANA_TEST_TOKEN, если он Admin)"; exit 1; }; \
		curl -sf -m 2 $(GRAFANA_TEST_URL)/api/health >/dev/null 2>&1 || { echo "Grafana на $(GRAFANA_TEST_URL) не отвечает: make grafana-up"; exit 1; }; \
	fi
	GRAFANA_URL=$(GRAFANA_TEST_URL) GRAFANA_MCP_TOKEN="$$GRAFANA_MCP_TOKEN" GRAFANA_MCP_URL="$(GRAFANA_MCP_URL)" \
	GRAFANA_MCP_VERSION=$(GRAFANA_MCP_VERSION) GRAFANA_MCP_CHECK_UID=$(GRAFANA_MCP_CHECK_UID) \
	uv run --with mcp --python $(MCP_PY) python scripts/grafana_mcp_check.py

# Офлайн-тесты Google OAuth allowlist-провайдера (без сети и без ClickHouse).
mcp-auth-test:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Проверки перед деплоем: env-файл на хосте существует, ClickHouse отвечает.
# Секреты не читаются и не печатаются: проверяется только наличие файла.
staging-precheck:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Бинарник импортёра: сборка, атомарная подмена, пропуск копирования при совпадении sha256.
# Подмена через .new + mv: scp поверх работающего файла даёт Text file busy.
deploy-staging-binary:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

deps:
	go mod download
	go mod tidy

clean:
	rm -rf $(BUILD_DIR)

DAGU_URL := https://github.com/dagu-org/dagu/releases/download/$(DAGU_VERSION)/dagu_$(DAGU_VERSION:v%=%)_linux_amd64.tar.gz

# Base DAG (env шагов + SMTP-уведомления): /root/.config/dagu/base.yaml.
# Без env шаг `run: "$ROSSTAT_IMPORT_BIN"` — пустая команда: dagu рапортует
# succeeded, импорт не выполняется (инцидент staging 2026-10-25).
# SMTP-поля dagu 2.18.2 не раскрывает ${…} (в отличие от env шагов), поэтому
# шаблон рендерится на хосте из env-файла render-dagu-base.py; секреты не
# покидают хост и не попадают в git. Идемпотентно по cmp; старый файл — .bak;
# перезапуск только активного dagu, чтобы первый deploy не начал выполнять
# DAG-и до preflight/smoke.
deploy-staging-dagu-base:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# dagu: скачать релизный tarball, подменить бинарник, поставить юнит. Идемпотентно по версии.
# Старый бинарник сохраняется в .bak — им пользуется откат (см. deploy/staging/README.md).
deploy-staging-dagu:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# mcp-clickhouse: юнит, OAuth allowlist-провайдер + прогрев кэша uv.
# Отдельного «скачивания» нет: uv разрешает пакет по пину MCP_VERSION.
deploy-staging-mcp:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Grafana MCP: loopback-юнит (127.0.0.1:$(GRAFANA_MCP_PORT)), обёртка с токеном и прогрев кэша uv.
# Версия в юните обязана совпадать с GRAFANA_MCP_VERSION: расхождение — ошибка деплоя (grep ниже),
# иначе сервис молча поднялся бы на другой версии, чем Makefile/инструкция отката.
deploy-staging-mcp-grafana:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# MLflow: юнит + каталоги состояния + прогрев кэша uv. Версия в юните обязана совпадать
# с MLFLOW_VERSION: расхождение — ошибка деплоя (grep ниже), иначе сервис молча
# поднялся бы на другой версии, чем Makefile/бэкап-инструкция.
# Прогрев не роняет деплой: пакет всё равно разрешится при старте сервиса.
deploy-staging-mlflow:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Данные-артефакты DCF/датапаков и выгрузки WGC: без них падают databook_polyus,
# databook_ugk и wgc_cb_reserves (импортёры читают относительный путь polyus/data/...,
# financial/data/... и wgc/data/...).
# Копируются в оба возможных рабочих каталога: CLI-прогон из /root и DAG-и dagu,
# которым /root/dagu задан полем working_dir (dagu/financial.yaml, dagu/wgc.yaml): без него dagu
# запускает шаги в каталоге прогона dag-run-work/<dag>/<id>, а не в WorkingDirectory сервиса.
deploy-staging-data:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Алиас: единственный стенд проекта — staging (см. deploy/staging/README.md).
deploy:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Полный деплой: бинарь → dagu → mcp-clickhouse → mcp-grafana → mlflow → DAG'и → проверка ДО включения → включение → smoke.
#
# Порядок критичен. Сервисы включаются последними: dagu после `enable --now` немедленно
# начинает выполнять DAG'и по расписанию, поэтому сначала проверяется, что бинарь и
# DAG-файлы на месте (deploy-staging-preflight), и только потом сервисы запускаются.
deploy-staging:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Проверки ДО включения сервисов: бинарь исполняем, DAG-файлы на месте, OAuth-переменные непусты.
# Сервисы ещё не запущены, поэтому их проверяет deploy-staging-smoke.
# Значения переменных не печатаются: проверяется только непустота.
deploy-staging-preflight:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Сертификат Let's Encrypt для публичного MCP (HTTP-01, certbot standalone).
# Требует проброса внешнего :80 на хост — и для выпуска, и для продления (certbot.timer).
# deploy-hook перезапускает mcp-clickhouse после каждого продления.
deploy-staging-mcp-cert:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Smoke после включения сервисов. Токен читается на хосте и не выводится.
deploy-staging-smoke:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Контролируемое падение DAG: проверка письма на шлюз CMC (email→SMS).
# В deploy не входит: запускается вручную после заполнения SMTP_* в env-файле.
deploy-staging-notify-test:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Обновление ТОЛЬКО dagu, mcp-clickhouse, mcp-grafana и mlflow до версий из репозитория.
# apt upgrade сюда НЕ входит: ClickHouse (данные) и Grafana обновляются вручную.
#
# ⚠️ MLflow: этот таргет только копирует юнит и перезапускает сервис. Обновление
# ВЕРСИИ MLflow обязано идти документированной последовательностью
# stop → `mlflow db upgrade` → start (deploy/staging/README.md, «MLflow на staging»):
# новая версия на непромигрированной SQLite не поднимется, а `db upgrade` под живым
# сервером трогает БД, которой владеет процесс (SQLite — один писатель).
# Обновление ClickHouse на staging через Ansible: офлайн-бэкап данных, точные версии пакетов,
# автоматический откат при ошибке (подробности — deploy/staging/ansible/README.md).
deploy-staging-clickhouse:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

upgrade-staging:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Создание kimi_reader на staging. Пароль исполнителя (default) и пароль создаваемого
# пользователя (kimi_reader) — разные сущности, поэтому две переменные.
# Секреты идут через stdin ssh (не через argv): аргументы видны в ps на обеих машинах.
mcp-user-staging:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Дашборды Grafana как код: отдельный Go-модуль grafana/ (SDK не тянется в ETL-бинарь).
# Артефакты dashboard/<uid>.json для всех дашбордов ($(DASHBOARDS)) коммитятся; генерация
# детерминирована — повторный прогон не меняет файлы (иначе CI-проверка diff вечно красная).
# `-out-dir ../dashboard` и дефолт `-dashboard all` собирают весь список модуля; пересобрать один
# дашборд — `cd grafana && go run . -dashboard <uid> -out-dir ../dashboard` (каталог должен существовать).
grafana-build:
	cd grafana && go run . -out-dir ../dashboard

# Валидация дашбордов как кода: vet + тесты модуля grafana/ (в т.ч. таблица негативных правил Validate).
# Серверная `gcx resources validate` в цель НЕ входит: gcx 1.5.0 проверяет ресурс на живом инстансе
# (server-side dry-run), то есть требует сервер, org-id и креды — в CI секретов нет и шаг всегда падал бы.
# Рабочая форма проверена живьём на стенде 13.2.3 (gcx 1.5.0) и оставлена тут, а не в рецепте
# (команда берёт один файл — при желании прогоняется циклом по $(DASHBOARDS)):
#   GRAFANA_SERVER=$(GRAFANA_TEST_URL) GRAFANA_ORG_ID=$(GRAFANA_ORG_ID) \
#     gcx resources validate dashboards --path dashboard/gold-thesis.json   # ✔ No errors found
# Без конфига/кредов команда падает: «context references no stack with grafana config» (exit 1),
# с неверными кредами — 401 (exit 3); basic auth поддержан (GRAFANA_USER/GRAFANA_PASSWORD).
# Офлайновая альтернатива в CI (тоже gcx, без секретов) — линтер по файлам артефактов:
# `gcx dev lint run PATH...` принимает несколько путей и линтит их одним прогоном (на gcx 1.5.0 —
# «5 files linted. No violations found.», exit 0):
#   gcx dev lint run --disable uneditable-dashboard --disable panel-title-description \
#     dashboard/gold-thesis.json dashboard/key-rate-publications.json dashboard/finance-polyus.json \
#     dashboard/transaq-trades.json dashboard/urals-budget-rule.json
grafana-validate:
	cd grafana && go vet ./... && go test ./...
	@go test ./views -run TestMLLiveAlertProvisioning
	@uv run --python 3.12 python3 scripts/grafana_alert_check_test.py

# Локальный стенд Grafana для проверки дашборда: тот же провижининг, что уедет в деплой.
# Плагин ставится CLI Grafana в $(GF_PLUGINS) (флаг --pluginsDir), сервер читает его
# оттуда же через GF_PATHS_PLUGINS. Установка идемпотентна по наличию каталога плагина.
# И CLI, и серверу нужен --homepath: у brew-бинаря не найти conf/defaults.ini ни из
# рабочего каталога репозитория, ни по GF_PATHS_HOME (проверено на 13.2.3).
grafana-up:
	@if curl -sf -m 2 http://localhost:$(GF_PORT)/api/health >/dev/null 2>&1; then \
		echo "Grafana уже отвечает на порту $(GF_PORT)"; \
	elif [ -f "$(GF_PID)" ] && kill -0 $$(cat "$(GF_PID)") 2>/dev/null; then \
		echo "Grafana уже запускается/запущена (PID $$(cat "$(GF_PID)")), второй сервер не поднимается"; \
	else \
		test -n "$(GF_BIN)" || { echo "grafana не найден: задайте GF_BIN=/путь/к/grafana"; exit 1; }; \
		if [ ! -d "$(GF_PLUGINS)/grafana-clickhouse-datasource" ]; then \
			"$(GF_BIN)" cli --homepath "$(GF_HOMEPATH)" --pluginsDir "$(GF_PLUGINS)" \
				plugins install grafana-clickhouse-datasource $(GRAFANA_PLUGIN_VERSION) || exit 1; \
		fi; \
		if [ ! -d "$(GF_PLUGINS)/volkovlabs-echarts-panel" ]; then \
			"$(GF_BIN)" cli --homepath "$(GF_HOMEPATH)" --pluginsDir "$(GF_PLUGINS)" \
				plugins install volkovlabs-echarts-panel $(GRAFANA_ECHARTS_PLUGIN_VERSION) || exit 1; \
		fi; \
		mkdir -p "$(GF_DIR)/data" "$(GF_DIR)/logs"; \
		nohup env GF_PATHS_DATA="$(GF_DIR)/data" GF_PATHS_LOGS="$(GF_DIR)/logs" GF_PATHS_PLUGINS="$(GF_PLUGINS)" \
			GF_PATHS_PROVISIONING="$(CURDIR)/grafana/provisioning" GF_SERVER_HTTP_PORT=$(GF_PORT) \
			GF_ANALYTICS_REPORTING_ENABLED=false GF_ANALYTICS_CHECK_FOR_UPDATES=false \
			"$(GF_BIN)" server --homepath "$(GF_HOMEPATH)" >"$(GF_LOG)" 2>&1 & \
		echo $$! > "$(GF_PID)"; \
		for i in $$(seq 1 60); do kill -0 $$(cat "$(GF_PID)") 2>/dev/null || break; curl -sf -m 1 http://localhost:$(GF_PORT)/api/health >/dev/null 2>&1 && break; sleep 1; done; \
		if kill -0 $$(cat "$(GF_PID)") 2>/dev/null && curl -sf -m 2 http://localhost:$(GF_PORT)/api/health >/dev/null 2>&1; then \
			echo "Grafana запущена, PID $$(cat "$(GF_PID)"), лог $(GF_LOG)"; \
		else \
			echo "Grafana не поднялась, хвост $(GF_LOG):"; tail -20 "$(GF_LOG)"; exit 1; \
		fi; \
	fi

# Останавливает сервер и ждёт завершения до 60 с. Если процесс пережил сигнал, pid-файл
# НЕ удаляется: иначе следующий grafana-down не найдёт процесс, а grafana-up скажет «уже отвечает».
grafana-down:
	@if [ -f "$(GF_PID)" ] && kill -0 $$(cat "$(GF_PID)") 2>/dev/null; then \
		kill $$(cat "$(GF_PID)"); \
		for i in $$(seq 1 60); do kill -0 $$(cat "$(GF_PID)") 2>/dev/null || break; sleep 1; done; \
		if kill -0 $$(cat "$(GF_PID)") 2>/dev/null; then \
			echo "Grafana не завершилась за 60 с, PID-файл $(GF_PID) сохранён: повторите make grafana-down"; \
		else \
			rm -f "$(GF_PID)"; echo "Grafana остановлена"; \
		fi; \
	else \
		echo "PID-файл $(GF_PID) не найден или процесс не запущен (сервер, поднятый вне make, не останавливается)"; \
	fi

# Выгрузка артефактов dashboard/<uid>.json всех четырёх дашбордов на тест-стенд и smoke-проверка панелей.
# Рабочая форма вызова подобрана живьём на стенде Grafana 13.2.3 (gcx 1.5.0): selector dashboards
# + --path на файл-артефакт; push принимает apiVersion dashboard.grafana.app/v1beta1 и идемпотентен
# (повторный прогон обновляет тот же ресурс metadata.name=<uid>, дубль не создаётся).
# Фолбэки (тоже проверены живьём, в цели не нужны):
#   gcx resources push -p dashboard/<uid>.json
#   gcx api /api/dashboards/db -d @payload.json   # REST-фолбэк; payload = {"dashboard": <spec из артефакта>,
#                                                 # "overwrite": true} — сама spec без обёртки не принимается
# Полезно перед живым прогоном: gcx resources push dashboards --path dashboard/<uid>.json --dry-run
grafana-deploy-test:
	@test -n "$$GRAFANA_TOKEN" || { echo "задайте GRAFANA_TEST_TOKEN в $(ROSSTAT_ENV) (сервис-аккаунт Editor на $(GRAFANA_TEST_URL))"; exit 1; }
	@for uid in $(DASHBOARDS); do \
		echo "push dashboard/$$uid.json"; \
		GRAFANA_SERVER=$(GRAFANA_TEST_URL) GRAFANA_ORG_ID=$(GRAFANA_ORG_ID) \
			gcx resources push dashboards --path dashboard/$$uid.json || exit 1; \
	done
	@$(MAKE) grafana-check --no-print-directory

# Smoke задеплоенных дашбордов: каждый виден по uid и первые панели отдают данные.
# Проверка читает дашборд со стенда, поэтому ловит и «артефакт не доехал», и «панель пустая».
# Цикл по $(DASHBOARDS) останавливается на первой ошибке: чинить и передеплоивать по одному дашборду проще,
# чем разбирать три перемешанных отчёта (SQL каждого дашборда скрипт берёт из снятого со стенда артефакта).
grafana-check:
	@test -n "$$GRAFANA_TOKEN" || { echo "задайте GRAFANA_TEST_TOKEN в $(ROSSTAT_ENV) (сервис-аккаунт Editor на $(GRAFANA_TEST_URL))"; exit 1; }
	@for uid in $(DASHBOARDS); do \
		echo "smoke uid=$$uid"; \
		GRAFANA_URL=$(GRAFANA_TEST_URL) python3 scripts/grafana_check.py --uid $$uid || exit 1; \
	done
	@echo "smoke alert rules"
	@GRAFANA_URL=$(GRAFANA_TEST_URL) python3 scripts/grafana_alert_check.py

# Токен локального стенда одной командой: сервис-аккаунт создаётся идемпотентно (повторный прогон
# переиспользует $(GRAFANA_SA_NAME) и говорит «уже есть»), а токен — всегда новый: Grafana показывает
# ключ один раз, поэтому старый не переиспользуется (отозвать — в UI: Administration → Users and
# access → Service accounts → $(GRAFANA_SA_NAME) → Tokens). Токен проверяется GET /api/user (Bearer)
# ДО печати и в argv не попадает: уходит в curl конфигом на stdin (-K -), python3 читает JSON по pipe.
# Имя токена — deploy-<UTC-метка>-<pid>, а не фиксированное `deploy`: Grafana 13.2.3 на повтор имени
# отвечает 400 ErrTokenAlreadyExists «service account token with given name already exists in the
# organization» (проверено живьём), поэтому фиксированное имя сломало бы второй прогон цели. Префикс
# `deploy` — чтобы токены цели были узнаваемы в UI при отзыве, метка/pid — чтобы имя было уникальным
# без окна гонки (два запуска в одну секунду не столкнутся).
# Последние две строки — готовая строка для $(ROSSTAT_ENV); остальное в stdout (id аккаунта, служебные
# сообщения, подсказка про GRAFANA_TOKEN для ручных вызовов gcx), чтобы владелец видел только то, что копирует.
# Админ-креды — дефолт локального одноразового стенда (admin/admin, см. README §Grafana),
# переопределяются окружением, в т.ч. $(ROSSTAT_ENV). В рецепте стоят ссылки на переменные
# окружения, а не их значения, поэтому `make -n` секретов не печатает.
# Список аккаунтов — /api/serviceaccounts/search: GET /api/serviceaccounts на Grafana 13.2.3 отвечает
# 404 «Not found» (проверено живьём), поиск и есть документированный list-эндпоинт; точное сравнение
# имени делает python3 (query у Grafana — подстрока, совпадение по подстроке дало бы чужой id).
GRAFANA_ADMIN_USER     ?= admin
GRAFANA_ADMIN_PASSWORD ?= admin
GRAFANA_SA_NAME        ?= dashboards-cd
GRAFANA_SA_ROLE        ?= Editor
grafana-test-token:
	@curl -sf -m 2 $(GRAFANA_TEST_URL)/api/health >/dev/null 2>&1 || { echo "стенд не отвечает: make grafana-up"; exit 1; }
	@sa_json=$$(curl -sf -m 5 -u "$$GRAFANA_ADMIN_USER:$$GRAFANA_ADMIN_PASSWORD" "$(GRAFANA_TEST_URL)/api/serviceaccounts/search?perpage=100") \
		|| { echo "не удалось прочитать список сервис-аккаунтов $(GRAFANA_TEST_URL): проверьте GRAFANA_ADMIN_USER/GRAFANA_ADMIN_PASSWORD"; exit 1; }; \
	sa_id=$$(printf '%s' "$$sa_json" | python3 -c "import json,sys; name=sys.argv[1]; accounts=json.load(sys.stdin).get('serviceAccounts') or []; found=[a for a in accounts if a.get('name') == name]; print(found[0]['id'] if found else '')" "$(GRAFANA_SA_NAME)") \
		|| { echo "ответ $(GRAFANA_TEST_URL)/api/serviceaccounts/search не разобран (ждали JSON с serviceAccounts)"; exit 1; }; \
	if [ -n "$$sa_id" ]; then \
		echo "сервис-аккаунт $(GRAFANA_SA_NAME) уже есть (id $$sa_id)"; \
	else \
		sa_json=$$(curl -sf -m 5 -u "$$GRAFANA_ADMIN_USER:$$GRAFANA_ADMIN_PASSWORD" -X POST \
			-H "Content-Type: application/json" -d '{"name":"$(GRAFANA_SA_NAME)","role":"$(GRAFANA_SA_ROLE)"}' \
			"$(GRAFANA_TEST_URL)/api/serviceaccounts") \
			|| { echo "не удалось создать сервис-аккаунт $(GRAFANA_SA_NAME) на $(GRAFANA_TEST_URL)"; exit 1; }; \
		sa_id=$$(printf '%s' "$$sa_json" | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])") \
			|| { echo "в ответе на создание сервис-аккаунта нет id"; exit 1; }; \
		echo "сервис-аккаунт $(GRAFANA_SA_NAME) создан (id $$sa_id, роль $(GRAFANA_SA_ROLE))"; \
	fi; \
	token_name=deploy-$$(date -u +%Y%m%dT%H%M%SZ)-$$$$; \
	token_json=$$(curl -sf -m 10 -u "$$GRAFANA_ADMIN_USER:$$GRAFANA_ADMIN_PASSWORD" -X POST \
		-H "Content-Type: application/json" -d "$$(printf '{"name":"%s"}' "$$token_name")" \
		"$(GRAFANA_TEST_URL)/api/serviceaccounts/$$sa_id/tokens") \
		|| { echo "не удалось создать токен $$token_name для сервис-аккаунта $$sa_id"; exit 1; }; \
	token=$$(printf '%s' "$$token_json" | python3 -c "import json,sys; key=json.load(sys.stdin).get('key') or ''; key.startswith('glsa_') or sys.exit('в ответе нет ключа glsa_...'); print(key)") \
		|| { echo "в ответе на создание токена нет ключа glsa_..."; exit 1; }; \
	code=$$(printf 'url = "%s"\nheader = "Authorization: Bearer %s"\n' "$(GRAFANA_TEST_URL)/api/user" "$$token" | curl -s -o /dev/null -w "%{http_code}" -m 10 -K -); \
	[ "$$code" = "200" ] || { echo "токен не прошёл проверку GET /api/user (HTTP $$code) — в $(ROSSTAT_ENV) вставлять нельзя"; exit 1; }; \
	echo "Ручные вызовы gcx читают только GRAFANA_TOKEN (не GRAFANA_TEST_TOKEN); make-цели подставляют его сами."; \
	echo "Добавьте строку в ~/.config/rosstat/env (секрет, не коммитить):"; \
	echo "GRAFANA_TEST_TOKEN=$$token"

# Провижининг датасорса на staging (идемпотентный). Шаблон с плейсхолдером копируется в /tmp хоста,
# пароль подставляется НА ХОСТЕ из $(STAGING_ENV_FILE) — python3, а не sed (у sed сломались бы / & \ и др.).
# Пароль стоит в YAML-скаляре в двойных кавычках, поэтому перед подстановкой экранируются \ и " —
# без этого `a\b"c` делает YAML невалидным, а `x\\y` молча превращается в `x\y` (проверено на фикстурах).
# Пароль с управляющим символом (перевод строки, таб, 0x7f) отвергается с понятной ошибкой, а не портит YAML.
# После подстановки файл перечитывается: значение датасорса декодируется обратно (json.loads — те же
# \\ и \" , что в YAML-скаляре) и сравнивается с паролем, то есть round-trip обязан сойтись.
# Результат сравнивается с установленным файлом по sha256 и переустанавливается только при отличии,
# поэтому повторный прогон ничего не пишет.
# Пароль не печатается; временные копии (root, 600) удаляются по trap, в т.ч. при ошибке.
# ВАЖНО (проверено на Grafana 13.1.1): каталог provisioning/datasources читается ТОЛЬКО при старте
# сервера (pkg/services/provisioning: ProvisionDatasources вызывается из starting(); поллинг есть лишь
# у дашбордов). Поэтому новый/изменённый файл датасорса сам по себе не активируется: нужен admin-reload
# (POST /api/admin/provisioning/datasources/reload) или перезапуск Grafana — руками владельца; наша цель
# Grafana не рестартует. Цель вызывается из grafana-deploy-staging, но запускается и отдельно.
GRAFANA_DATASOURCE_TMPL   ?= deploy/staging/grafana-datasource.yaml
GRAFANA_DATASOURCE_REMOTE ?= /etc/grafana/provisioning/datasources/clickhouse.yaml
GRAFANA_DATASOURCE_TMP    ?= /tmp/grafana-datasource.staging.yaml
grafana-provision-staging:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Provisioning алертов live-мониторинга ML (infra/4.3) на staging: файл кладётся
# в /etc/grafana/provisioning/alerting/ рядом с датасорсом. Grafana применяет
# alerting-provisioning при старте; после копирования нужен admin-reload
# (POST /api/admin/provisioning/alert-rules/reload) или рестарт grafana-server.
# Админ-пароль не хранится в репозитории: цель только печатает команду.
grafana-provision-alerting-staging:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

# Деплой всех четырёх дашбордов ($(DASHBOARDS)) на staging: провижининг датасорса → push → smoke.
# Токен (GRAFANA_STAGING_TOKEN, сервис-аккаунт Editor на staging) живёт только у владельца
# в $(ROSSTAT_ENV); gcx общается с инстансом через туннель, а панели — с ClickHouse хоста.
# Grafana и systemd на хосте не трогаются: нужен только поднятый туннель.
grafana-deploy-staging:
	@echo "Цель '$@' устарела: staging-деплой перенесён в https://github.com/kmlebedev/rosstat-infra"
	@echo "Новые команды: ansible-playbook -i ansible/inventory.yml ansible/site.yml | verify.yml | clickhouse-upgrade.yml | mlflow-upgrade.yml | grafana-dashboards.yml"
	@echo "Документация: https://github.com/kmlebedev/rosstat-infra/blob/main/ansible/README.md и docs/RUNBOOK.md"
	@exit 1

info:
	@echo "BINARY    = $(TARGET)"
	@echo "GOOS      = linux"
	@echo "GOARCH    = amd64"
	@echo "CGO_ENABLED = 0"

# Docs-портал: генератор (stdlib) собирает build/site-docs и build/mkdocs.yml,
# mkdocs-material строит статический сайт. Сеть нужна только для скачивания mkdocs-material через uv.
docs-check:
	python3 scripts/docs_build.py --check
	python3 scripts/docs_build_test.py

docs-build:
	python3 scripts/docs_build.py --out build/site-docs
	$(MKDOCS) build -f build/mkdocs.yml --strict

docs-serve:
	python3 scripts/docs_build.py --out build/site-docs
	$(MKDOCS) serve -f build/mkdocs.yml

# Обновление графового индекса graphify (graphify-out/): инкрементальная переэкстракция
# новых/изменённых/удалённых файлов. Запускать после pull main с влитым PR. Команда
# `graphify update` — code-only (AST по коду, без LLM и ключей); семантика документов
# обновляется только полным прогоном скилла graphify. Первый индекс строится полным
# прогоном скилла, эта цель — только обновление существующего graphify-out/graph.json.
# `make graphify-update ARGS=--force` — перезаписать graph.json, даже если узлов стало
# меньше (после массовых удалений файлов).
ARGS ?=
graphify-update:
	@command -v graphify >/dev/null 2>&1 || { echo "graphify не найден: установите uv tool install graphifyy"; exit 1; }
	@test -f graphify-out/graph.json || { echo "индекс graphify-out/ не построен: выполните полный прогон скилла graphify"; exit 1; }
	graphify update . $(ARGS)

