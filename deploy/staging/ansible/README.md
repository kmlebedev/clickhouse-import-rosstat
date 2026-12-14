# Ansible: обновление ClickHouse на staging

Playbook обновляет ClickHouse на `palmshell` с текущей версии (**26.2.4.23**) до версии из
`roles/clickhouse_upgrade/defaults/main.yml` (**26.11.19.9**) и включает материализованные CTE
(`WITH … AS MATERIALIZED`, появились в ClickHouse 26.3; в 26.11 требуют
`enable_materialized_cte=1`).

## Что делает playbook

1. **preflight** — проверяет ОС, наличие env-файла и `rsync`/`clickhouse-client`/`python3`,
   свободные apt/dpkg-замки, наличие целевых версий пакетов в apt-кэше, свободное место на ФС
   данных и бэкапов (данные × 2 + 20 ГБ), что путь данных из `system.server_settings` совпадает
   с `/var/lib/clickhouse` и это реальный каталог, отсутствие активных мутаций и слияний, не
   является ли целевая версия даунгрейдом. Снимает список таблиц, суммарное число строк активных
   частей и состояние сервисов `dagu`/`mcp-clickhouse`/`mcp-grafana`. Если целевая версия уже
   стоит, обновление пропускается, но проверки и настройка выполняются (идемпотентно).
2. **backup** — создаёт `/var/backups/clickhouse/<старая-версия>-<UTC-метка>/`: список пакетов,
   старые `.deb` для офлайн-отката, копию `/etc/clickhouse-server`, манифест. Останавливает
   `dagu` (если был активен), ждёт завершения запущенных `clickhouse-import-rosstat` (до 150 с),
   обновляет снимок таблиц/строк, затем останавливает
   `clickhouse-server` и копирует `/var/lib/clickhouse` через `rsync -aHAX --numeric-ids` без
   пересжатия (колонки ClickHouse уже сжаты) с проверкой числа файлов/размера и пустого
   `rsync --dry-run --itemize-changes` diff. На это время ClickHouse недоступен; `dagu` не
   запускает импорты.
3. **upgrade** — ставит точные версии `clickhouse-server`, `clickhouse-client`,
   `clickhouse-common-static` (`--allow-downgrades`, `--force-confold`).
4. **configure** — создаёт при необходимости `users.d`, кладёт
   `users.d/zz-materialized-cte.xml` с `<enable_materialized_cte>1</enable_materialized_cte>` в
   профиль `default`, запускает сервис.
5. **verify** — ждёт `SELECT 1` (до 5 минут), делает `SYSTEM RELOAD USERS`, проверяет
   `SELECT version()`, активность сервиса, отсутствие ошибок в journald и в
   `/var/log/clickhouse-server/clickhouse-server.err.log` с начала обновления, совпадение
   отсутствие пропавших таблиц и отсутствие новых ошибок в логах, значение
   `system.settings.enable_materialized_cte = 1`, дымовой запрос `WITH a AS MATERIALIZED (...) → 10`.
   Суммарное число строк активных частей фиксируется до и после и выводится информационно:
   TTL-мерджи могут легально уменьшить его, поэтому это не повод для отката. Сравнения таблиц
   и логов выполняются только при фактическом обновлении (повторный прогон на целевой версии
   идемпотентен и не падает из-за живых импортов).
6. **rescue** — при любой ошибке после начала установки: останавливает сервис, сохраняет
   неудачный каталог данных в `/var/lib/clickhouse.failed-upgrade-<метка>`, возвращает конфиг и
   данные из бэкапа, удаляет профиль `zz-materialized-cte.xml`, переустанавливает старые `.deb`,
   запускает сервис и проверяет возврат версии и `SELECT 1`; старые пакеты ставятся офлайн через
   `dpkg --unpack`/`dpkg --configure -a`. Бэкап не удаляется. При ошибке до установки пакетов
   ClickHouse просто запускается обратно; `dagu` возобновляется после успешного завершения
   установки, отката или восстановления. Сбой внутри самого отката останавливает play с
   сообщением с путями к бэкапу и инструкцией ручного восстановления.
7. **always** — возвращает `dagu` в работу после успешной проверки, отката или восстановления
   (при падении посреди отката остаётся остановленным), проверяет, что он активен, и что ранее
   активные `mcp-clickhouse`/`mcp-grafana` остались активны (эта проверка идёт уже вне
   rollback-блока и не откатывает успешный ClickHouse).

Секреты ClickHouse не коммитятся и не печатаются: playbook читает `CLICKHOUSE_URL` из
`/etc/clickhouse-import-rosstat.env` на хосте и разбирает (с percent-decoding) логин/пароль/хост/
порт внутри shell-команды.

## Запуск

Локально нужен `ansible-playbook` (например,
`/Users/whitefox/PycharmProjects/storage/.venv/bin/ansible-playbook`).

```bash
# синтаксис
ANSIBLE_CONFIG=deploy/staging/ansible/ansible.cfg \
  ansible-playbook -i deploy/staging/ansible/inventory.yml \
  deploy/staging/ansible/clickhouse-upgrade.yml --syntax-check

# только preflight в check-режиме (ничего не меняет; полный --check запрещён)
ANSIBLE_CONFIG=deploy/staging/ansible/ansible.cfg \
  ansible-playbook -i deploy/staging/ansible/inventory.yml \
  deploy/staging/ansible/clickhouse-upgrade.yml --check --tags preflight

# полное обновление через Makefile
make deploy-staging-clickhouse
# либо напрямую:
ANSIBLE_CONFIG=deploy/staging/ansible/ansible.cfg \
  ansible-playbook -i deploy/staging/ansible/inventory.yml \
  deploy/staging/ansible/clickhouse-upgrade.yml
```

Если `ansible-playbook` не в `PATH`: `make deploy-staging-clickhouse
ANSIBLE_PLAYBOOK=/Users/whitefox/PycharmProjects/storage/.venv/bin/ansible-playbook`.
Полный прогон обязателен целиком; теги `backup`/`upgrade`/`verify` по отдельности не
предназначены для ручного запуска (остановка `dagu`/ClickHouse рассчитана на полный цикл с
возвратом в `always`). `--check` допустим только с `--tags preflight`.

## Бэкап, откат и очистка

Бэкап лежит в `/var/backups/clickhouse/<старая-версия>-<метка>/` (`manifest.txt`, `data/`,
`etc-clickhouse-server/`, `packages/*.deb`, `tables-before.tsv`). После успешной приёмки его
можно удалить вручную:

```bash
ssh palmshell 'rm -rf /var/backups/clickhouse/<старая-версия>-<метка>'
```

Ручной откат, если нужно вернуться на 26.2.4.23 вне playbook (meta `mode uid gid` каталога данных
— в `manifest.txt`, строка `data_dir_meta`):

```bash
ssh palmshell
systemctl stop dagu clickhouse-server
mv /var/lib/clickhouse /var/lib/clickhouse.failed-manual
mkdir -p /var/lib/clickhouse
chmod "$(awk -F= '/^data_dir_meta=/{print $2}' /var/backups/clickhouse/<бэкап>/manifest.txt | awk '{print $1}')" /var/lib/clickhouse
chown "$(awk -F= '/^data_dir_meta=/{print $2}' /var/backups/clickhouse/<бэкап>/manifest.txt | awk '{print $2":"$3}')" /var/lib/clickhouse
rsync -aHAX --numeric-ids --delete /var/backups/clickhouse/<бэкап>/data/ /var/lib/clickhouse/
rsync -aHAX --numeric-ids --delete /var/backups/clickhouse/<бэкап>/etc-clickhouse-server/ /etc/clickhouse-server/
rm -f /etc/clickhouse-server/users.d/zz-materialized-cte.xml
cd /var/backups/clickhouse/<бэкап>/packages
DEBIAN_FRONTEND=noninteractive dpkg --unpack --force-confdef --force-confold \
  ./clickhouse-common-static_*.deb ./clickhouse-client_*.deb ./clickhouse-server_*.deb
DEBIAN_FRONTEND=noninteractive dpkg --configure -a --force-confdef --force-confold
systemctl start clickhouse-server
systemctl start dagu
```

Проверка после обновления: `SELECT version()` → `26.11.19.9`; `SYSTEM RELOAD USERS`; значение
`enable_materialized_cte` в `system.settings` = `1`; дымовой запрос материализованного CTE
возвращает `10`; `journalctl -u clickhouse-server -p err` и новые `<Error>`/`<Fatal>` в
`/var/log/clickhouse-server/clickhouse-server.err.log` с начала обновления отсутствуют; список
таблиц и сумма строк активных частей совпадают со снимком до остановки.
