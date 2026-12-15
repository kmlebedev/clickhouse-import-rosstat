# deploy/staging — удалено

> **УСТАРЕЛО.** Все артефакты staging-деплоя (systemd-юниты, шаблоны, ansible, env-пример,
> скрипты) удалены из этого репозитория в рамках шага `staging-ansible/8.3`.
>
> Единственная точка staging-деплоя — Ansible-репозиторий
> [kmlebedev/rosstat-infra](https://github.com/kmlebedev/rosstat-infra):
> `ansible/site.yml`, `verify.yml`, `clickhouse-upgrade.yml`, `mlflow-upgrade.yml`,
> `grafana-dashboards.yml`; runbook — [docs/RUNBOOK.md](https://github.com/kmlebedev/rosstat-infra/blob/main/docs/RUNBOOK.md),
> протокол приёмки — [docs/acceptance-2026-12-16.md](https://github.com/kmlebedev/rosstat-infra/blob/main/docs/acceptance-2026-12-16.md).
>
> Старые make-цели `deploy-staging*`, `staging-precheck`, `deploy`, `upgrade-staging`,
> `grafana-provision-*`, `grafana-deploy-staging`, `mcp-user-staging`, `mcp-auth-test` оставлены
> заглушками с `exit 1`.
