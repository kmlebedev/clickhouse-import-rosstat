# Деплой на staging (Фаза 1)

> **УСТАРЕЛО (2026-12-16).** Staging-деплой перенесён в [rosstat-infra](https://github.com/kmlebedev/rosstat-infra)
> (Ansible: `ansible/site.yml`, runbook `docs/RUNBOOK.md`, протокол приёмки `docs/acceptance-2026-12-16.md`).
> Файлы этого каталога — архив; старые make-цели `deploy-staging*`, `staging-precheck`, `deploy`,
> `upgrade-staging`, `grafana-provision-*`, `grafana-deploy-staging`, `mcp-user-staging`, `mcp-auth-test`
> теперь заглушки с сообщением и `exit 1`.

Артефакты деплоя на хост `palmshell` (Ubuntu 24.04, x86_64, вход `root`). Разворачивает пять
компонентов: бинарник `clickhouse-import-rosstat`, планировщик `dagu`, MCP-сервер
`mcp-clickhouse` (HTTPS `:8443`, read-only, Google OAuth + email allowlist), MCP-сервер
`mcp-grafana` (loopback `127.0.0.1:8000`, read-only, Admin-токен) и MLflow (SQLite + локальные
артефакты). ClickHouse на хосте
обычным деплоем **не трогается** — обновляется отдельной целью `make deploy-staging-clickhouse`
(Ansible, см. `deploy/staging/ansible/README.md`); у Grafana — только
файл провижининга датасорса для дашбордов `gold-thesis` и `key-rate-publications` (раздел
[«Grafana на staging»](#grafana-на-staging-датасорс-провижининг-и-деплой-дашбордов)),
сам сервис не перезапускается.

Спецификация: [docs/superpowers/specs/2026-10-10-staging-deploy-phase1-design.md](../../docs/superpowers/specs/2026-10-10-staging-deploy-phase1-design.md).

## Что где лежит на хосте

| Путь | Что |
|---|---|
| `/root/.local/bin/clickhouse-import-rosstat` | бинарник импортёра (запускают DAG'и) |
| `/root/.local/bin/dagu` | планировщик (+ `.bak` для отката) |
| `/etc/systemd/system/dagu.service` | юнит dagu (копия из этого каталога) |
| `/root/.config/dagu/base.yaml` | base DAG dagu: `env` шагов и SMTP-уведомления (копия `dagu-base.yaml` из этого каталога) |
| `/etc/systemd/system/mcp-clickhouse.service` | юнит MCP (копия из этого каталога) |
| `/usr/local/lib/clickhouse-import-rosstat/mcp_clickhouse_tls.py` | запускальщик MCP с TLS (копия из этого каталога) |
| `/usr/local/lib/clickhouse-import-rosstat/rosstat_mcp_auth.py` | Google OAuth provider с allowlist (копия из этого каталога) |
| `/etc/systemd/system/mcp-grafana.service` | юнит Grafana MCP (копия из этого каталога) |
| `/usr/local/lib/clickhouse-import-rosstat/mcp_grafana_launch.sh` | обёртка mcp-grafana: Admin-токен + loopback-запуск (копия из этого каталога) |
| `/etc/letsencrypt/live/mcp.selfinvesting.ru/` | сертификат публичного MCP (`make deploy-staging-mcp-cert`) |
| `/etc/systemd/system/mlflow.service` | юнит MLflow (копия из этого каталога) |
| `/var/lib/mlflow/` | SQLite `mlflow.db` и артефакты MLflow (бэкап — см. «MLflow на staging») |
| `/etc/clickhouse-import-rosstat.env` | секреты, права `600`, **вне git** |
| `/root/dagu/` | DAG-файлы из `dagu/` репозитория |
| `/root/polyus/data/polyus_datapack_fy2025_new.xlsx` | датапак Полюса для `databook_polyus`/`dcf_mine_plans` (копия из репозитория, `make deploy-staging-data`) |
| `/root/financial/data/ЮГК_databook_2024.xlsx` | датапак ЮГК для `databook_ugk` (копия из репозитория, `make deploy-staging-data`) |
| `/root/dagu/wgc/data/*.xlsx` | выгрузки WGC ЦБ для `wgc_cb_reserves` (`Changes_latest_as_of_*.xlsx`, `World_official_gold_holdings_as_of_*.xlsx`) и фолбэк ETF-канала (копия локального `wgc/data/`, `make deploy-staging-data`; каталог в `.gitignore`, без файлов цель печатает `WARN`) |

В юнитах пути **абсолютные**: systemd не читает `.bashrc`, его `PATH` не содержит `.local/bin`.

## Порядок развёртывания

```bash
# 1. Создать файл секретов на хосте (один раз). Значения задаёт владелец.
ssh palmshell 'install -m 600 /dev/null /etc/clickhouse-import-rosstat.env'
# вписать переменные по образцу clickhouse-import-rosstat.env.example
# (включая GOST_APP_ID — токен gtn.access.appid портала Росстандарта: без него падает часовой шаг
#  gost_vehicle_safety_certificate из dagu/craw.yaml; режимные GOST_MODE/GOST_FROM/GOST_TO/
#  GOST_SETTLE_DAYS здесь не хранят — их задаёт сам DAG)
# OAuth: FASTMCP_SERVER_AUTH_GOOGLE_CLIENT_ID/… + ROSSTAT_MCP_ALLOWED_GOOGLE_EMAILS;
# static bearer CLICKHOUSE_MCP_AUTH_TOKEN удалён — OAuth и токен взаимоисключающие
# SMTP_HOST/SMTP_PORT/SMTP_USER/SMTP_PASSWORD/MAIL_FROM/MAIL_TO — уведомления dagu;
# MAIL_TO — шлюз CMC (email→SMS), иначе deploy-staging-preflight упадёт
# GRAFANA_MCP_TOKEN — Admin-токен mcp-grafana-admin (Viewer/Editor не видят gcx-дашборды, см. «Grafana MCP на staging»);
# без него deploy-staging-preflight падает

# 2. Поставить poppler-utils на staging-хост: pdftotext нужен PDF-импортёрам
#    cbr_mt_forecast и polyus_financial_metrics; no-op-прогоны утилиту не вызывают
ssh palmshell 'apt install -y poppler-utils'

# 3. Поставить R и пакет seasonal для шага ppi_sa (dagu/ppi.yaml, X-13):
#    без них шаг падает до записи; Go-тесты и остальные импортёры R не требуют.
#    Для сборки пакета может понадобиться r-base-dev и системные библиотеки.
ssh palmshell 'apt install -y r-base r-base-dev'
ssh palmshell 'Rscript -e "install.packages(\"seasonal\", repos=\"https://cloud.r-project.org\")"'

# 4. Развернуть (make deploy — алиас: единственный стенд проекта — staging)
make deploy-staging

# 5. Создать пользователя kimi_reader (если ещё нет)
CH_SETUP_PASSWORD=<пароль default> make mcp-user-staging
```

`deploy-staging` **падает**, если env-файла нет, и никогда его не создаёт: секреты не должны
рождаться в деплой-скрипте.

## Base DAG и уведомления dagu

`deploy/staging/dagu-base.yaml` — base DAG dagu. Он ставится в `/root/.config/dagu/base.yaml`
целью `make deploy-staging-dagu-base` (её вызывает `deploy-staging-dagu`, отдельно — при обновлении
только конфигурации). Без секции `env` шаг `run: "$ROSSTAT_IMPORT_BIN"` раскрывается в пустую
команду: шаг завершается кодом 0 без вывода, DAG рапортует `succeeded`, а импорт не выполняется.
Этот тихий отказ и был причиной пустого staging 2026-10-25.

`env` содержит только ссылки `${…}`; значения берутся из `/etc/clickhouse-import-rosstat.env`
(права `600`), который systemd передаёт процессу dagu:

- `ROSSTAT_IMPORT_BIN`, `CLICKHOUSE_URL`;
- `BEA_API_KEY`, `BLS_API_KEY`, `EIA_API_KEY`, `GOST_APP_ID`, `LLM_API_KEY`, `LLM_BASE_URL`,
  `MP_SUMMARY_LLM_MODEL`;
- `ARCHIVE_BACKEND`, `ARCHIVE_YANDEX_TOKEN`, `ARCHIVE_YANDEX_DIR`;
- `CERT_FILES` — три российских CA из корня репозитория (`russian_trusted_*.crt`) плюс `litessl_rsa_ca_2025.pem` (промежуточный CA `sberindex.ru`); `deploy-staging-dagu-base` копирует их в `/root/dagu/certs/`. Без первых `rosstat.gov.ru` отдаёт `x509: certificate signed by unknown authority`, без LiteSSL — `sber_consumper_spending_index`; dev спасает системное хранилище macOS, staging — только эти файлы.

Уведомления: `smtp` + `mail_on.failure: true`; Dagu 2.18.2 не раскрывает `${…}` в smtp-полях, поэтому `render-dagu-base.py` при установке подставляет литералы из env-файла на хосте (в шаблоне — плейсхолдеры `__SMTP_*__`/`__MAIL_*__`). При падении DAG после 3 ретраев шага dagu
отправляет письмо с префиксом `[DAGU palmshell]` и логами на `MAIL_TO` — адрес шлюза CMC,
который пересылает письмо в SMS. Для этого в env-файле обязательны `SMTP_HOST`, `SMTP_PORT`,
`SMTP_USER`, `SMTP_PASSWORD`, `MAIL_FROM`, `MAIL_TO`; `deploy-staging-preflight` проверяет их
непустоту и наличие `ROSSTAT_IMPORT_BIN` в установленном base.yaml, а `deploy-staging-smoke`
запускает временный DAG и убеждается, что шаг видит окружение.

После изменения SMTP-переменных перезапустите dagu (`systemctl restart dagu`): сам `base.yaml` не меняется, идемпотентная установка его не тронет, а значения `${…}` раскрываются при старте процесса.

Проверка письма (в deploy не входит):

```bash
make deploy-staging-notify-test   # заведомо падающий DAG; проверьте письмо и SMS
```

Откат: `ssh palmshell 'mv /root/.config/dagu/base.yaml.bak /root/.config/dagu/base.yaml && systemctl restart dagu'`.

## Что произойдёт после деплоя

**`dagu` начнёт выполнять DAG'и по расписанию при первом совпадении времени** — это реальные
запросы к внешним источникам (ЦБ, Росстат, FRED, BLS, BEA, MOEX, ФАО, ФТС, Минфин, банки).
Расписания — в `dagu/*.yaml`. Если часть источников требует ключей, которых на хосте нет,
соответствующие DAG'и упадут; ошибки видны в `journalctl -u dagu`.

Cron dagu считает в часовом поясе процесса, а расписания в `dagu/*.yaml` заданы по МСК, поэтому
юнит ставит `TZ=Europe/Moscow`. Без него на хосте с `America/New_York` каждый DAG сдвигался на
7 часов: `cbr` шёл в 16:17 МСК вместо 09:17, `moex` — в 02:13 вместо 19:13, а шаг
`transaq_net_flows` попадал вне торговой сессии.

## После деплоя

**Одноразово: миграция таблицы домохозяйств.** На staging старое имя `households_b_mes` не
переименовано: рефакторинг `cbr/` пишет в `cbr_households_b_mes` (её читает витрина
`v_cbr_macro`), а таблица прежних прогонов осталась отдельной. Гейт тот же, что прошла
dev-приёмка 2026-10-13: сначала прогнать импорт домохозяйств новым бинарём, затем сверить
обе таблицы

```sql
SELECT 'old' AS t, count(), uniqExact(name), min(date), max(date) FROM households_b_mes FINAL
UNION ALL
SELECT 'new',      count(), uniqExact(name), min(date), max(date) FROM cbr_households_b_mes FINAL
```

и **только при совпадении** удалять старую (`DROP TABLE households_b_mes`). На dev тот же гейт
дал `7350 / 70 / 2018-01-01 / 2026-09-01`; на staging сверять с его собственной базовой линией —
снимком старой таблицы до деплоя (если выгрузка ЦБ с тех пор обновилась, у новой таблицы будет
больше точек, и сверять надо срез до `max(date)` старой). Запрос идёт под пользователем с
доступом к сырым таблицам — у `kimi_reader` его нет (ему выданы только витрины), — и не через
`make`: Makefile и SQL-файл на хост не попадают (то же ограничение, что у `make ch-sql` в
README репозитория).

## Обновление

```bash
make upgrade-staging     # dagu, mcp-clickhouse и mlflow, до версий из репозитория
```

`apt upgrade` сюда **не входит**: ClickHouse (данные) обновляется отдельной целью
`make deploy-staging-clickhouse` (см. ниже), Grafana — вручную.

### Обновление ClickHouse (Ansible)

Playbook `deploy/staging/ansible/clickhouse-upgrade.yml` (цель `make deploy-staging-clickhouse`)
обновляет ClickHouse на staging до версии из `deploy/staging/ansible/roles/clickhouse_upgrade/defaults/main.yml`
(сейчас **26.11.19.9**; материализованные CTE `WITH … AS MATERIALIZED` появились в 26.3 и в
26.11 требуют `enable_materialized_cte=1`, который playbook включает в профиле `default` через
`users.d/zz-materialized-cte.xml`).

Перед установкой playbook останавливает `dagu` и делает офлайн-бэкап при остановленном
`clickhouse-server`: `rsync -aHAX --numeric-ids` без пересжатия данных (они уже сжаты ClickHouse) в
`/var/backups/clickhouse/<версия>-<UTC-метка>/` вместе с конфигом и старыми `.deb`. Сервер
недоступен на время копирования ~54 ГБ данных, `dagu` возвращается после проверки или отката.
После запуска playbook проверяет версию, настройку `enable_materialized_cte=1`, ошибки в
journald и `/var/log/clickhouse-server/clickhouse-server.err.log`, отсутствие пропавших таблиц
(суммарное число строк активных частей выводится информационно), дымовой запрос
материализованного CTE.
При ошибке установки/проверки автоматически восстанавливает конфиг, данные и пакеты из бэкапа.
Бэкап остаётся на хосте до ручной очистки. Подробности, ручной откат и команды — в
`deploy/staging/ansible/README.md`.

## Проверка

```bash
# через туннель — MCP end-to-end из репозитория
ssh -N -L 8123:127.0.0.1:8123 palmshell &
CLICKHOUSE_PASSWORD=<пароль kimi_reader> make mcp-check MCP_CHECK_HOST=127.0.0.1 MCP_CHECK_PORT=8123
```

Публичный MCP — `https://mcp.selfinvesting.ru:8443/mcp`. Авторизация — Google OAuth;
доступ только для адресов из `ROSSTAT_MCP_ALLOWED_GOOGLE_EMAILS` (allowlist, fail closed).

Первый запуск:

```bash
# 1. Google Cloud: APIs & Services → Credentials → OAuth client ID (Web application).
#    Authorized redirect URI: https://mcp.selfinvesting.ru:8443/auth/callback
#    OAuth consent screen: External; scopes openid, email, profile.
# 2. В /etc/clickhouse-import-rosstat.env (600) вписать OAuth-блок:
#    FASTMCP_SERVER_AUTH=rosstat_mcp_auth.RosstatGoogleProvider
#    FASTMCP_SERVER_AUTH_GOOGLE_CLIENT_ID=...
#    FASTMCP_SERVER_AUTH_GOOGLE_CLIENT_SECRET=...
#    FASTMCP_SERVER_AUTH_GOOGLE_BASE_URL=https://mcp.selfinvesting.ru:8443
#    FASTMCP_SERVER_AUTH_GOOGLE_REQUIRED_SCOPES=openid,email,profile
#    FASTMCP_SERVER_AUTH_GOOGLE_JWT_SIGNING_KEY=<openssl rand -hex 32>
#    ROSSTAT_MCP_ALLOWED_GOOGLE_EMAILS=user@example.com,second@example.com
#    CLICKHOUSE_MCP_ALLOWED_ORIGINS=https://mcp.selfinvesting.ru:8443
# 3. на роутере: внешние :80 и :8443 → хост (:80 нужен и для продления сертификата)
# 4. сертификат Let's Encrypt (certbot standalone, certbot.timer, deploy-hook перезапускает MCP)
make deploy-staging-mcp-cert MCP_CERT_EMAIL=<почта для уведомлений LE>
# 5. юнит, провайдер и env-проверки; затем restart
make deploy-staging-mcp && ssh palmshell 'systemctl restart mcp-clickhouse'
make deploy-staging-smoke
```

Smoke-проверки внутри `deploy-staging`: наличие бинарей и DAG-файлов, непустые OAuth-переменные
и `GRAFANA_MCP_TOKEN` (до включения сервисов), затем `dagu` отвечает, MCP `/health` = 200 по HTTPS с проверкой сертификата и имени
(`curl --resolve mcp.selfinvesting.ru:8443:127.0.0.1`), MCP **без токена → 401** и
`WWW-Authenticate` содержит `resource_metadata`, оба `/.well-known/oauth-*` = 200,
`mcp-grafana /healthz` = 200 на loopback, MLflow `/health` = 200.

Полный Google-вход smoke **не** автоматизирует: его проверяют в клиенте (Kimi Code: `/mcp` или
`/mcp-config login <server>`) либо вручную по authorization URL из `WWW-Authenticate`. Успешный вход
даёт `run_query`; аккаунт не из allowlist получает отказ. OAuth-сессии FastMCP хранит в зашифрованном
файле в data dir; при смене `FASTMCP_SERVER_AUTH_GOOGLE_JWT_SIGNING_KEY` пользователи входят заново.

## MLflow на staging

Трекер экспериментов и реестр моделей (infra/4.2). Хранилище — SQLite
`sqlite:////var/lib/mlflow/mlflow.db` и каталог артефактов `/var/lib/mlflow/artifacts`,
который сервер проксирует: юнит запускает `mlflow server` с
`--artifacts-destination /var/lib/mlflow/artifacts --serve-artifacts` и **без**
`--default-artifact-root` (новый эксперимент получает корень `mlflow-artifacts:/`,
и upload идёт через сервер — это единственный корректный режим для клиента,
подключённого по SSH-туннелю). Если БД создана раньше со старым локальным
artifact root, у default experiment остался локальный `artifact_location` —
сбросьте/пересоздайте default experiment или заведите новый. `--workers 1`,
потому что у SQLite один писатель. Сервер слушает только `127.0.0.1:5000`,
**аутентификации нет** — наружу порт не выставляется, доступ только через ssh-туннель.

```bash
# туннель; UI и REST API — http://localhost:5000
ssh -N -L 5000:127.0.0.1:5000 palmshell

# состояние и логи
ssh palmshell 'systemctl status mlflow'
ssh palmshell 'journalctl -u mlflow -n 50 --no-pager'
```

Бэкап (обязателен до обновления версии). `.backup` — корректный онлайн-бэкап SQLite:
копирование файла живой БД `cp`/`scp` может дать битую копию.

```bash
STAMP=$(date +%F)   # одна метка на оба бэкапа: часы локальной машины и хоста могут расходиться
ssh palmshell "sqlite3 /var/lib/mlflow/mlflow.db \".backup '/root/mlflow-$STAMP.db'\""
ssh palmshell "tar czf /root/mlflow-artifacts-$STAMP.tgz -C /var/lib/mlflow artifacts"
```

Обновление версии: бэкап → поменять версию **в двух местах** — `ExecStart` в
`deploy/staging/mlflow.service` и `MLFLOW_VERSION` в Makefile (они обязаны совпадать;
`make deploy-staging-mlflow` перед `scp` проверяет это `grep`-ом и падает при
расхождении) → `make deploy-staging-mlflow` (он копирует юнит и греет кэш uv, но
**не перезапускает** уже работающий сервис) → остановить сервис, выполнить миграцию
на остановленной БД, запустить сервис заново и прогнать smoke:

```bash
make deploy-staging-mlflow
ssh palmshell 'systemctl stop mlflow'
ssh palmshell '/root/.local/bin/uv run --with mlflow==<версия> --python 3.12 \
  mlflow db upgrade sqlite:////var/lib/mlflow/mlflow.db'
ssh palmshell 'systemctl start mlflow'
make deploy-staging-smoke
```

`systemctl enable --now` (его выполняет `deploy-staging`) не перезапускает уже запущенный
сервис: без stop/start новый юнит не вступит в силу, а `mlflow db upgrade` под живым сервером
трогает ту же SQLite, которой владеет процесс (один писатель). `make upgrade-staging`
для смены версии MLflow **недостаточно** — он только копирует юнит и перезапускает сервис;
всегда используйте последовательность stop → `db upgrade` → start выше.

Dev-сервер (`make mlflow-up`) хранит БД и артефакты в `build/mlflow/`; staging и dev
независимы — переносить данные между ними не нужно.

## Grafana на staging: датасорс-провижининг и деплой дашбордов

Все дашборды контура — `gold-thesis`, `key-rate-publications` и `finance-polyus` — едут на staging как код: артефакты
`dashboard/<uid>.json` пушутся в Grafana через ssh-туннель, а датасорс описывается шаблоном
`grafana-datasource.yaml` в этом каталоге.

```bash
# 1. Туннель к Grafana хоста (:3001, чтобы не конфликтовать с локальным стендом на :3000)
ssh -N -L 3001:127.0.0.1:3000 palmshell &

# 2. Токен сервис-аккаунта Editor на staging — в ~/.config/rosstat/env, в репозиторий не попадает:
#      GRAFANA_STAGING_TOKEN=<токен>

# 3. Провижининг датасорса → push всех дашбордов → smoke панелей
make grafana-deploy-staging
```

Цель по шагам: проверяет непустой `GRAFANA_STAGING_TOKEN` → проверяет туннель
(`curl $(GRAFANA_STAGING_URL)/api/health`, `GRAFANA_STAGING_URL ?= http://localhost:3001`) →
идемпотентный провижининг датасорса → цикл по `DASHBOARDS` (`gold-thesis`, `key-rate-publications`, `finance-polyus`):
`gcx resources push dashboards --path dashboard/<uid>.json`
против `GRAFANA_SERVER=$(GRAFANA_STAGING_URL)` → smoke `python3 scripts/grafana_check.py --uid <uid>`
(дашборд виден по uid + первые панели отдают точки). Цикл останавливается на первой ошибке.
Grafana и systemd на хосте цель **не трогает**: только `scp` файла и HTTP-запросы через туннель.

### Датасорс

- Шаблон: `grafana-datasource.yaml` — `host: localhost`, `port: 8123`, `protocol: http`,
  пользователь `kimi_reader` (тот же readonly-пользователь, что у MCP; `readonly = 2` — запись
  запрещена, но плагин Grafana может менять настройки сессии, в т.ч. `max_execution_time`), uid `ch-rosstat`
  (совпадает с `grafana/clickhouse.go` и с таргетами панелей дашборда).
- Пароля в репозитории нет: плейсхолдер `__CLICKHOUSE_PASSWORD__` подставляет **на хосте**
  `make grafana-provision-staging` из `/etc/clickhouse-import-rosstat.env` (600). Подстановка —
  через `python3`, а не `sed`: пароль может содержать `/ & \` и другие спецсимволы. Скаляр в шаблоне
  стоит в двойных кавычках, поэтому `\` и `"` экранируются перед подстановкой (иначе `a\b"c`
  делает YAML невалидным, а `x\\y` молча превращается в `x\y`); пароль с управляющим символом
  (перевод строки, таб, `0x7f`) отвергается с понятной ошибкой, а собранный файл перечитывается и
  значение датасорса декодируется обратно и сверяется с паролем (round-trip). Временные копии
  (root, `600`) удаляются сразу, значение пароля не печатается.
- Идемпотентность: sha256 собранного файла сравнивается с
  `/etc/grafana/provisioning/datasources/clickhouse.yaml`; установка через
  `install -o root -g grafana -m 640` выполняется только при отличии. Повторный прогон печатает
  `OK   провижининг датасорса актуален` и файл не трогает.
- Проверить, что датасорс реально авторизуется в ClickHouse, можно так (пароль не печатается):

  ```bash
  ssh palmshell 'pw=$(grep "^ *password:" /etc/grafana/provisioning/datasources/clickhouse.yaml | cut -d\" -f2); \
    printf "header = \"X-ClickHouse-User: kimi_reader\"\nheader = \"X-ClickHouse-Key: %s\"\n" "$pw" | \
    curl -s -K - http://localhost:8123/ --data-binary "SELECT currentUser()"'
  # → kimi_reader
  ```

- **Ловушка (проверено на Grafana 13.1.1):** каталог `provisioning/datasources` читается
  **только при старте** Grafana — поллинг есть лишь у файловых дашбордов
  (`pkg/services/provisioning`: `ProvisionDatasources` вызывается из `starting()`). Поэтому после
  первой установки/правки файла датасорс сам не появится: до тех пор, пока владелец не выполнит
  admin-reload (без перезапуска сервиса) — или не перезапустит `grafana-server`:

  ```bash
  # через уже поднятый туннель; нужен admin-доступ к Grafana (basic auth)
  curl -u admin:<пароль-админа> -X POST http://localhost:3001/api/admin/provisioning/datasources/reload
  # → {"message":"Datasources config reloaded"}
  ```

  До reload датасорса `ch-rosstat` в Grafana нет, и smoke падает на `POST /api/ds/query`
  («datasource not found») — это ожидаемо и лечится одним reload, перезапуск всей Grafana не нужен.

### Что требуется от владельца (одноразово)

- Сервис-аккаунт Grafana на staging (роль **Editor** — нужен push дашбордов) и его токен →
  `GRAFANA_STAGING_TOKEN` в `~/.config/rosstat/env`. На самом хосте токен не нужен: push идёт через туннель.
- admin-reload провижининга датасорса (см. выше) — при первом деплое и после каждой правки
  `grafana-datasource.yaml`. Цель печатает напоминание, когда файл был переустановлен.
- Пользователь ClickHouse `kimi_reader` уже есть на хосте (гранты только на витрины `v_*`,
  `readonly = 2` — запись запрещена; создаётся/обновляется `make mcp-user-staging`).

Приёмка полного прогона: `make grafana-deploy-staging` → по каждому uid из `DASHBOARDS`
(`gold-thesis`, `key-rate-publications`, `finance-polyus`, `transaq-trades`) `OK   дашборд виден` и непустые точки по первым панелям,
затем `gcx dashboards list` показывает все дашборды из `DASHBOARDS` (существующие на staging не затронуты).

## Grafana MCP на staging

`mcp-grafana` даёт агенту read-only доступ к Grafana: поиск и чтение дашбордов, datasources,
alert rules, аннотации. Сервис слушает **только loopback** `127.0.0.1:8000`; наружу порт
не публикуется, поэтому TLS и reverse proxy не нужны. Доступ — через ssh-туннель, как у самой
Grafana (`:3001`).

- Юнит: `deploy/staging/mcp-grafana.service`; обёртка:
  `/usr/local/lib/clickhouse-import-rosstat/mcp_grafana_launch.sh`.
- Версия: `GRAFANA_MCP_VERSION` в `Makefile` (сейчас `2.2.0`); она же в `Environment=` юнита.
  `make deploy-staging-mcp-grafana` падает при расхождении.
- Host-проверка: юнит разрешает `127.0.0.1:8000`, `localhost:8000` и туннельные
  `127.0.0.1:8001`, `localhost:8001` (`GRAFANA_MCP_ALLOWED_HOSTS`); при смене порта
  туннеля обновите юнит и `GRAFANA_MCP_TUNNEL_PORT` в Makefile.
- Токен: **Admin**-токен отдельного сервис-аккаунта `mcp-grafana-admin`, в env-файле хоста —
  `GRAFANA_MCP_TOKEN`. `--disable-write` оставляет MCP read-only. Viewer/Editor не подходят:
  на Grafana 13 дашборды, залитые через `gcx`/k8s API, видны только Admin (Viewer/Editor — 403;
  проверено на 13.2.3). Токен деплоя дашбордов (`GRAFANA_STAGING_TOKEN`) может остаться Editor.
- Обёртка выставляет `GRAFANA_SERVICE_ACCOUNT_TOKEN`: `mcp-grafana` читает это имя,
  а в env-файле токен лежит как `GRAFANA_MCP_TOKEN`.
- Анонимная телеметрия `mcp-grafana` отключена (`--usage-stats=disabled`).

Одноразово — создать в Grafana staging (через туннель `:3001`) сервис-аккаунт
`mcp-grafana-admin` роли **Admin** и вписать его токен в `/etc/clickhouse-import-rosstat.env`:

```
GRAFANA_MCP_TOKEN=<Admin-токен mcp-grafana-admin>
```

Деплой (входит в `make deploy-staging` / `make deploy`):

```bash
make deploy-staging-mcp-grafana    # юнит + обёртка + проверки + прогрев кэша uv
make deploy-staging                # включит mcp-grafana вместе с остальными сервисами
```

Проверка:

```bash
# 1. healthz на хосте (loopback)
ssh palmshell 'systemctl is-active mcp-grafana && curl -sf http://127.0.0.1:8000/healthz'

# 2. tool-level smoke с ноутбука через туннель
ssh -N -L 8001:127.0.0.1:8000 palmshell &
make grafana-mcp-check GRAFANA_MCP_URL=http://localhost:8001/mcp
```

Ожидается `ПРОВЕРКА ПРОЙДЕНА`: read-only инструменты, `update_dashboard` отключён,
`list_datasources` видит `ch-rosstat`, `search_dashboards` находит `gold-thesis`,
`get_dashboard_summary` читает сводку. Дашборды должны быть задеплоены
(`make grafana-deploy-staging`): MCP читает их из Grafana, а не из репозитория.

Если smoke падает на `search_dashboards` (`{"dashboards":[],"total":0}`) и
`get_dashboard_summary` (`403 Forbidden`), токен не Admin. На Grafana 13 дашборды, залитые
через `gcx`/k8s API, видны только роли **Admin** (Viewer/Editor → 403; проверено на 13.2.3).
Исправление: сервис-аккаунт Admin (или смена роли существующего на Admin), его токен —
в `GRAFANA_MCP_TOKEN` на хосте, затем `ssh palmshell 'systemctl restart mcp-grafana'`.
`--disable-write` по-прежнему запрещает запись через MCP.

Клиент Kimi (опционально, только при поднятом туннеле) — добавить в
`~/.kimi-code/mcp.json`:

```json
{
  "mcpServers": {
    "grafana-staging": {
      "url": "http://localhost:8001/mcp"
    }
  }
}
```

Логи и откат:

```bash
ssh palmshell 'journalctl -u mcp-grafana -n 50 --no-pager'
# откат версии: вернуть прежний GRAFANA_MCP_VERSION в Makefile и юните,
# make deploy-staging-mcp-grafana && ssh palmshell 'systemctl restart mcp-grafana'
# полное отключение: ssh palmshell 'systemctl disable --now mcp-grafana'
```

## Отладка и откат

```bash
ssh palmshell 'journalctl -u dagu -n 50 --no-pager'
ssh palmshell 'journalctl -u mcp-clickhouse -n 50 --no-pager'
ssh palmshell 'journalctl -u mcp-grafana -n 50 --no-pager'
ssh palmshell 'journalctl -u mlflow -n 50 --no-pager'

# откат dagu на предыдущую версию
ssh palmshell 'mv /root/.local/bin/dagu.bak /root/.local/bin/dagu && systemctl restart dagu'

# откат mcp-clickhouse: вернуть прежний MCP_VERSION в Makefile и повторить make deploy-staging-mcp
# откат OAuth: вернуть static bearer (CLICKHOUSE_MCP_AUTH_TOKEN) и юнит без UnsetEnvironment/
# PYTHONPATH; убрать FASTMCP_SERVER_AUTH* из env; make deploy-staging-mcp + restart.
# Внимание: 0.4.x плагины снова начнут работать, 0.5.0 — нет.

# откат mcp-grafana: вернуть прежний GRAFANA_MCP_VERSION в Makefile и юните,
# make deploy-staging-mcp-grafana && ssh palmshell 'systemctl restart mcp-grafana'
# полное отключение: ssh palmshell 'systemctl disable --now mcp-grafana'

# откат mlflow: бэкап (см. «MLflow на staging»), вернуть прежнюю версию в юните и Makefile,
# повторить make deploy-staging-mlflow; откат схемы SQLite не автоматизирован
```

## Что осознанно не делается

Юнит `clickhouse-import-rosstat.service` не создаётся: импортёр — короткоживущий процесс,
его запускают DAG'и. Наружу опубликован только MCP ClickHouse (HTTPS `:8443`, TLS в самом
`mcp-clickhouse`, без reverse proxy); `mcp-grafana`, dagu, MLflow и Grafana слушают только
`127.0.0.1`. У Grafana MCP нет TLS-листенера, поэтому публичного HTTPS-эндпоинта нет:
доступ к нему — только через ssh-туннель.
