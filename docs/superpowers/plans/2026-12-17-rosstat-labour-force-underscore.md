# План: `rosstat_labour_force_mes` — приём обеих форм имени файла

**Пункт:** `key-rate/phase-2-source-fixes` (follow-up #658).
**Issue:** [#658](https://github.com/kmlebedev/clickhouse-import-rosstat/issues/658).
**Спека:** [2026-12-17-rosstat-labour-force-underscore-design.md](../specs/2026-12-17-rosstat-labour-force-underscore-design.md).
**Ветка:** `fix/rosstat-labour-force-underscore`, worktree `.worktrees/rosstat-labour-force-underscore`.

---

## 1. Задачи

### Task 1 — селектор (`rosstat/labour_force.go`)

1. `labourForceLinkSelector` → `` `a[href$="trud-1_15-s.xlsx" i], a[href$="trud_1_15-s.xlsx" i]` ``.
2. Обновить комментарий: регистр и разделитель в имени файла источник менял (`trud-1_15-s.xlsx` → `Trud-1_15-s.xlsx` 14.10.2026 → `trud_1_15-s.xlsx` 12.2026); полное имя отсекает `trud_1_15-72.xlsx` и `Trud-2/3_15-s.xlsx`; иное переименование — громкая ошибка.
3. Текст ошибки в `labourForceDataUrl`: «ссылка на trud-1_15-s.xlsx или trud_1_15-s.xlsx (любой регистр) не найдена на …».

### Task 2 — фикстуры и тесты

1. `rosstat/testdata/labour_force_page.html` — заменить href нашей выгрузки на `/storage/mediabank/trud_1_15-s.xlsx`, обновить шапку-комментарий (проверка 2026-12-17, обе формы имени).
2. `rosstat/labour_force_test.go`:
   - `TestLabourForceFindLink`: ожидаемый href `/storage/mediabank/trud_1_15-s.xlsx`; проверить наличие в фикстуре соседа `trud_1_15-72.xlsx`; добавить подстановку старой ссылки `trud-1_15-s.xlsx` (и заглавного варианта `Trud-1_15-s.xlsx`) — селектор находит и её; отрицательный кейс сохраняется.
   - Остальные тесты разбора не менять (фикстура книги прежняя, 696 точек).

### Task 3 — документация

1. `ARCHITECTURE.md` — строка `rosstat_labour_force_mes` (§6.1): новый селектор с двумя формами, причина, отметка о проверке 2026-12-17.
2. `rosstat/series_meta.go` — `origin` шести рядов рынка труда: `trud_1_15-s.xlsx` (регистр и разделитель в имени источник менял).
3. `docs/ROADMAP_KEY_RATE.md` — дописать в абзац `phase-2-source-fixes` запись о фиксе #658 со ссылками на спеку/план.

### Task 4 — проверки и процесс

1. `make all` — зелёный; `make docs-check` — зелёный; `dagu validate dagu/rosstat.yaml` — exit 0.
2. Ревью второй моделью `qwencloud/qwen3.8-flash` (субагент-ревьюер, только чтение); замечания разобрать и исправить.
3. PR с `Closes #658` вне backticks; merge владельцем; деплой на staging через `rosstat-infra`; живая приёмка на staging протоколом в PR.

## 2. Протокол живой приёмки (заполняется после деплоя)

```text
Пункт: key-rate/phase-2-source-fixes (#658)
Ветка: fix/rosstat-labour-force-underscore

- make all — <результат>; make docs-check — <результат>; dagu validate — <exit code>
- staging: rosstat_labour_force_mes — <Imported N rows / no-op>; повтор — <no-op>
- v_rosstat_macro — <N строк / 6 рядов / max(date)>; series_catalog — <6>
- dagu rosstat — <статус цепочки>
```
