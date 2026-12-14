package domrf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Фикстуры резервного пути — живые артефакты источника (стандарт §11.1): ответ API-листинга
// раздела 823 и тексты `pdftotext -layout` двух недельных выпусков (16.10.2026 — сверен с блоком
// JSON и таблицей domrf_mortgage_weekly; 04.12.2026 — текущая вёрстка). Выбор выпуска и разбор
// ставок проверяются офлайн, сеть в тестах не нужна (§11.3).
const (
	domrfWeeklyListFixture    = "testdata/domrf_weekly_list_823.json"
	domrfWeeklyPDFOct16       = "testdata/domrf_weekly_rates_2026-10-16.txt"
	domrfWeeklyPDFDec04       = "testdata/domrf_weekly_rates_2026-12-04.txt"
	domrfWeeklyPDFOct16Rates  = "18,76 / 10,00 / 18,69 / 18,39"
	domrfWeeklyPDFDec04Rates  = "18,75 / 10,00 / 18,69 / 18,40"
	domrfWeeklyFixtureProblem = "фикстура %s не читается: %v"
)

// domrfReadFixture читает фикстуру как текст: ошибка чтения — провал теста, а не пустой разбор.
func domrfReadFixture(t *testing.T, file string) string {
	t.Helper()
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf(domrfWeeklyFixtureProblem, file, err)
	}
	return string(body)
}

// TestDomrfWeeklyPeriodDate: дата недели берётся из props.period листинга («Данные на 4 декабря
// 2026 г.»), а не из имени файла. Ошибки называют исходный период: смена формулировки не должна
// выглядеть «нет новых недель».
func TestDomrfWeeklyPeriodDate(t *testing.T) {
	date, err := domrfWeeklyPeriodDate("Данные на 4 декабря 2026 г.")
	if err != nil {
		t.Fatalf("domrfWeeklyPeriodDate: %v", err)
	}
	if want := time.Date(2026, time.December, 4, 0, 0, 0, 0, time.UTC); !date.Equal(want) {
		t.Errorf("дата %s, want %s", date.Format(domrfWeeklyDateLayout), want.Format(domrfWeeklyDateLayout))
	}
	for name, period := range map[string]string{
		"пусто":       "",
		"чужой месяц": "Данные на 4 декабрик 2026 г.",
		"без года":    "Данные на 4 декабря",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := domrfWeeklyPeriodDate(period); err == nil {
				t.Fatalf("ожидалась ошибка для периода %q", period)
			} else if !strings.Contains(err.Error(), period) {
				t.Errorf("ошибка %q не называет исходный период %q", err, period)
			}
		})
	}
}

// TestDomrfWeeklyPDFRates: ставки четырёх активных продуктов разбираются из строки «% годовых»
// первой страницы. Значения сверены с таблицей domrf_mortgage_weekly: 16.10.2026 —
// 18,76/10,00/18,69/18,39, 04.12.2026 — 18,75/10,00/18,69/18,40.
func TestDomrfWeeklyPDFRates(t *testing.T) {
	for name, tc := range map[string]struct {
		file string
		want string
	}{
		"16.10.2026": {file: domrfWeeklyPDFOct16, want: domrfWeeklyPDFOct16Rates},
		"04.12.2026": {file: domrfWeeklyPDFDec04, want: domrfWeeklyPDFDec04Rates},
	} {
		t.Run(name, func(t *testing.T) {
			rates, err := domrfWeeklyPDFRates([]byte(domrfReadFixture(t, tc.file)))
			if err != nil {
				t.Fatalf("domrfWeeklyPDFRates: %v", err)
			}
			if len(rates) != 4 {
				t.Fatalf("ставок %d, want 4", len(rates))
			}
			got := make([]string, len(rates))
			for i, rate := range rates {
				got[i] = strings.Replace(fmt.Sprintf("%.2f", rate), ".", ",", 1)
			}
			if strings.Join(got, " / ") != tc.want {
				t.Errorf("ставки %s, want %s", strings.Join(got, " / "), tc.want)
			}
		})
	}
}

// TestDomrfWeeklyPDFRatesFailFast: смена вёрстки и пропуск значения не должны привязать ставку к
// чужому продукту. Нет якоря таблицы; нет строки «% годовых»; нет продукта в шапке; у продукта
// «-» вместо ставки (число доходности ОФЗ правее не должно встать на его место); два числа в полосе
// продукта — ошибка с причиной, а не «0 строк» (стандарт §6.4).
func TestDomrfWeeklyPDFRatesFailFast(t *testing.T) {
	base := domrfReadFixture(t, domrfWeeklyPDFDec04)
	valuesLine := func(mutate func(string) string) string {
		lines := strings.Split(base, "\n")
		for i, line := range lines {
			if strings.HasPrefix(strings.TrimSpace(line), "% годовых") {
				lines[i] = mutate(line)
			}
		}
		return strings.Join(lines, "\n")
	}
	noRow := make([]string, 0)
	for _, line := range strings.Split(base, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "% годовых") {
			continue
		}
		noRow = append(noRow, line)
	}
	noAnchor := strings.Replace(base, "Средневзвешенные ставки по ТОП-20 банков", "Прочие показатели", 1)
	missing := strings.Replace(base, "Семейная", "Неизвестная", 1)
	dash := valuesLine(func(line string) string { return strings.Replace(line, "18,40", "  -  ", 1) })
	double := valuesLine(func(line string) string { return strings.Replace(line, "18,40", "18,40   18,41", 1) })
	short := valuesLine(func(line string) string {
		return "% годовых                                    18,75                   10,00"
	})
	for name, tc := range map[string]struct {
		text string
		want string
	}{
		"нет якоря":        {text: noAnchor, want: "якорь"},
		"нет строки":       {text: strings.Join(noRow, "\n"), want: "годовых"},
		"нет продукта":     {text: missing, want: "нет продукта"},
		"прочерк у ставки": {text: dash, want: "Рефинансирование"},
		"два значения":     {text: double, want: "два значения"},
		"мало значений":    {text: short, want: "не найдена"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := domrfWeeklyPDFRates([]byte(tc.text)); err == nil {
				t.Fatal("ожидалась ошибка разбора")
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ошибка %q не содержит %q", err, tc.want)
			}
		})
	}
}

// TestDomrfWeeklyPDFItemsFromPage: из живой страницы листинга берутся только недельные PDF, чужие
// записи (ИЖС, «Топ ипотечных банков», квартальные обзоры) пропускаются, а обход останавливается
// на первой неделе не новее since.
func TestDomrfWeeklyPDFItemsFromPage(t *testing.T) {
	var list domrfWeeklyListResponse
	if err := json.Unmarshal([]byte(domrfReadFixture(t, domrfWeeklyListFixture)), &list); err != nil {
		t.Fatalf("разбор фикстуры листинга: %v", err)
	}
	if !list.Success || len(list.Data) == 0 {
		t.Fatalf("фикстура листинга пуста: success=%v, записей %d", list.Success, len(list.Data))
	}
	since := time.Date(2026, time.October, 16, 0, 0, 0, 0, time.UTC)
	items, matched, stop, err := domrfWeeklyPDFItemsFromPage(list, since)
	if err != nil {
		t.Fatalf("domrfWeeklyPDFItemsFromPage: %v", err)
	}
	if stop {
		t.Error("обход остановлен на первой странице, хотя неделя 16.10.2026 на ней не встречается")
	}
	want := []string{"04.12.2026", "27.11.2026", "20.11.2026", "13.11.2026", "06.11.2026", "30.10.2026"}
	if len(items) != len(want) {
		t.Fatalf("выпусков %d, want %d: %v", len(items), len(want), items)
	}
	for i, item := range items {
		if got := item.Date.Format(domrfWeeklyDateLayout); got != want[i] {
			t.Errorf("выпуск %d: дата %s, want %s", i, got, want[i])
		}
		if !strings.HasPrefix(item.Src, "/api/v2/content/download/") {
			t.Errorf("выпуск %d: адрес %q не похож на файл API", i, item.Src)
		}
	}

	// Неделя 27.11 новее since=20.11 — берутся две записи; since=04.12 — стоп без записей.
	items, _, _, err = domrfWeeklyPDFItemsFromPage(list, time.Date(2026, time.November, 20, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("domrfWeeklyPDFItemsFromPage: %v", err)
	}
	if len(items) != 2 {
		t.Errorf("выпусков %d, want 2 (04.12 и 27.11)", len(items))
	}
	items, _, stop, err = domrfWeeklyPDFItemsFromPage(list, time.Date(2026, time.December, 4, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("domrfWeeklyPDFItemsFromPage: %v", err)
	}
	if len(items) != 0 || !stop || matched == 0 {
		t.Errorf("выпусков %d, matched=%d, stop=%v; want 0, matched>0 и stop=true (04.12 уже в таблице)", len(items), matched, stop)
	}
}

// TestDomrfWeeklyPDFItemsFromPageErrors: пустой адрес PDF и неразобранный период — ошибка с
// выпуском в тексте, а не тихий пропуск: пропущенная неделя выглядела бы «нет новых недель».
func TestDomrfWeeklyPDFItemsFromPageErrors(t *testing.T) {
	var list domrfWeeklyListResponse
	if err := json.Unmarshal([]byte(domrfReadFixture(t, domrfWeeklyListFixture)), &list); err != nil {
		t.Fatalf("разбор фикстуры листинга: %v", err)
	}
	since := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	for name, mutate := range map[string]func(*domrfWeeklyListResponse){
		"пустой адрес": func(l *domrfWeeklyListResponse) {
			for i := range l.Data {
				if l.Data[i].Props.Title == domrfWeeklyPDFTitle {
					l.Data[i].Props.File.Src = ""
					return
				}
			}
		},
		"период не разобран": func(l *domrfWeeklyListResponse) {
			for i := range l.Data {
				if l.Data[i].Props.Title == domrfWeeklyPDFTitle {
					l.Data[i].Props.Period = "04.12.2026"
					return
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			mutated := list
			mutated.Data = append([]domrfWeeklyListItem(nil), list.Data...)
			mutate(&mutated)
			if _, _, _, err := domrfWeeklyPDFItemsFromPage(mutated, since); err == nil {
				t.Fatal("ожидалась ошибка разбора листинга")
			}
		})
	}
}

// TestDomrfMortgageMarketPageUnavailable: недоступность страницы аналитики оборачивается
// errDomrfSourceUnavailable — по этой причине Import пропускает месячное обновление, а не
// валит шаг (ошибки разметки блока остаются обычными ошибками).
func TestDomrfMortgageMarketPageUnavailable(t *testing.T) {
	restore := domrfPageFetcher
	domrfPageFetcher = func(string) ([]byte, error) {
		return nil, fmt.Errorf("%w: JS-оболочка антибота ServicePipe (1822 байт)", errDomrfSourceUnavailable)
	}
	t.Cleanup(func() { domrfPageFetcher = restore })

	err := (&domrfMortgageMarket{}).beforeImport(context.Background(), nil)
	if err == nil {
		t.Fatal("ожидалась ошибка недоступности страницы")
	}
	if !errors.Is(err, errDomrfSourceUnavailable) {
		t.Errorf("ошибка %v не оборачивает errDomrfSourceUnavailable: Import не отличит антибот от поломки разметки", err)
	}
	if !strings.Contains(err.Error(), domrfMarketTable) {
		t.Errorf("ошибка %q не называет таблицу", err)
	}
}

// domrfFakeConn — минимальное соединение для проверки domrfSkipUnavailable: тест не ходит в БД
// (стандарт §11.3), отвечает только на QueryRow числа строк.
type domrfFakeConn struct {
	driver.Conn
	rows    uint64
	scanErr error
}

func (c *domrfFakeConn) QueryRow(_ context.Context, _ string, _ ...any) driver.Row {
	return &domrfFakeRow{rows: c.rows, err: c.scanErr}
}

type domrfFakeRow struct {
	driver.Row
	rows uint64
	err  error
}

func (r *domrfFakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	value, ok := dest[0].(*uint64)
	if !ok {
		return fmt.Errorf("фейковый ответ: приёмник %T, ожидался *uint64", dest[0])
	}
	*value = r.rows
	return nil
}

// TestDomrfSkipUnavailable: недоступность источника при наполненной таблице превращается в
// предупреждение (nil), при пустой таблице и на любой другой ошибке — остаётся ошибкой: пропуск
// не должен скрывать поломку разметки или базы (стандарт §12.3).
func TestDomrfSkipUnavailable(t *testing.T) {
	sourceErr := fmt.Errorf("%w: статус 403", errDomrfSourceUnavailable)
	layoutErr := errors.New("блок statistical_series не найден")
	for name, tc := range map[string]struct {
		err     error
		rows    uint64
		scanErr error
		wantErr error
	}{
		"ошибки нет":             {err: nil, rows: 0, wantErr: nil},
		"поломка разметки":       {err: layoutErr, rows: 100, wantErr: layoutErr},
		"источник, таблица":      {err: sourceErr, rows: 5, wantErr: nil},
		"источник, пусто":        {err: sourceErr, rows: 0, wantErr: sourceErr},
		"счёт строк не прочитан": {err: sourceErr, scanErr: errors.New("нет связи с базой"), wantErr: nil},
	} {
		t.Run(name, func(t *testing.T) {
			conn := &domrfFakeConn{rows: tc.rows, scanErr: tc.scanErr}
			got := domrfSkipUnavailable(context.Background(), conn, domrfWeeklyTable, tc.err)
			switch {
			case name == "счёт строк не прочитан":
				if got == nil || !strings.Contains(got.Error(), "число строк таблицы не прочитано") {
					t.Errorf("ошибка %v не называет сбой чтения строк", got)
				}
			case tc.wantErr == nil && got != nil:
				t.Errorf("ожидался пропуск (nil), получено %v", got)
			case tc.wantErr != nil && !errors.Is(got, tc.wantErr):
				t.Errorf("ошибка %v не оборачивает исходную %v", got, tc.wantErr)
			}
		})
	}
}

// TestDomrfGetPageChallengeIsUnavailable: JS-оболочка ServicePipe после всех попыток обязана
// прийти с errDomrfSourceUnavailable — иначе Import не отличит антибот от поломки разметки и
// уронит шаг (эта ветка ломалась при первом прогоне правки: обёртка стояла только у 403).
func TestDomrfGetPageChallengeIsUnavailable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<html><script src=\"//servicepipe.tech/loaders/x.js\"></script><js-challenge-loader></js-challenge-loader></html>"))
	}))
	defer srv.Close()
	oldAttempts, oldDelay := domrfMaxAttempts, domrfRetryDelay
	domrfMaxAttempts, domrfRetryDelay = 2, time.Millisecond
	t.Cleanup(func() { domrfMaxAttempts, domrfRetryDelay = oldAttempts, oldDelay })

	if _, err := domrfGetPage(srv.URL); err == nil {
		t.Fatal("ожидалась ошибка: сервер отдаёт только JS-оболочку")
	} else if !errors.Is(err, errDomrfSourceUnavailable) {
		t.Errorf("ошибка %v не оборачивает errDomrfSourceUnavailable", err)
	}
}

// TestDomrfTransportError: недоступностью считается только блокировка (403, 429, 5xx) и сетевой
// сбой; 400 и 404 — контрактные ошибки, которые нельзя глушить пропуском обновления.
func TestDomrfTransportError(t *testing.T) {
	for name, tc := range map[string]struct {
		err         error
		unavailable bool
	}{
		"403":          {err: errors.New("GET u: статус 403: <html>"), unavailable: true},
		"429":          {err: errors.New("GET u: статус 429: slow down"), unavailable: true},
		"503":          {err: errors.New("GET u: статус 503: unavailable"), unavailable: true},
		"сетевой сбой": {err: errors.New("dial tcp: i/o timeout"), unavailable: true},
		"400":          {err: errors.New("POST u: status 400: Поле Regions"), unavailable: false},
		"404":          {err: errors.New("GET u: статус 404: not found"), unavailable: false},
	} {
		t.Run(name, func(t *testing.T) {
			wrapped := domrfTransportError(tc.err)
			if got := errors.Is(wrapped, errDomrfSourceUnavailable); got != tc.unavailable {
				t.Errorf("errors.Is(errDomrfSourceUnavailable) = %v, want %v (ошибка: %v)", got, tc.unavailable, wrapped)
			}
		})
	}
}

// domrfFixtureListJSON — фикстура листинга как байты: страница 1 раздела 823.
func domrfFixtureListJSON(t *testing.T) []byte {
	t.Helper()
	var list domrfWeeklyListResponse
	if err := json.Unmarshal([]byte(domrfReadFixture(t, domrfWeeklyListFixture)), &list); err != nil {
		t.Fatalf("разбор фикстуры листинга: %v", err)
	}
	out, err := json.Marshal(list)
	if err != nil {
		t.Fatalf("сериализация фикстуры: %v", err)
	}
	return out
}

// TestDomrfWeeklyPDFItems: обход листинга (домrfWeeklyPDFItems). Тихий день (since = 04.12 —
// последняя неделя уже в таблице) обязан вернуть 0 выпусков и nil: именно эта ветка ломалась при
// первом прогоне правки и валила шаг в обычный понедельник. Новые недели возвращаются старыми
// первыми; дубль даты на второй странице не даёт двух скачиваний; пустая первая страница и
// листинг без недельных записей — ошибки разметки.
func TestDomrfWeeklyPDFItems(t *testing.T) {
	page1 := domrfFixtureListJSON(t)
	emptyPage := []byte(`{"success":true,"data":[]}`)
	nonWeekly := []byte(`{"success":true,"data":[{"id":"1","name":"Топ ипотечных банков","props":{"title":"Топ ипотечных банков","period":"Октябрь 2026","file":{"src":"/api/v2/content/download/1/2/","extension":"xlsx"}}}]}`)
	restore := domrfWeeklyListFetcher
	t.Cleanup(func() { domrfWeeklyListFetcher = restore })
	stub := func(pages map[int][]byte) {
		domrfWeeklyListFetcher = func(url string) ([]byte, error) {
			page := 1
			if i := strings.Index(url, "&page="); i >= 0 {
				if _, err := fmt.Sscanf(url[i:], "&page=%d", &page); err != nil {
					page = 1
				}
			}
			if body, ok := pages[page]; ok {
				return body, nil
			}
			return emptyPage, nil
		}
	}

	stub(map[int][]byte{1: page1})
	items, err := domrfWeeklyPDFItems(time.Date(2026, time.December, 4, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("тихий день: %v", err)
	}
	if len(items) != 0 {
		t.Errorf("тихий день: выпусков %d, want 0", len(items))
	}

	items, err = domrfWeeklyPDFItems(time.Date(2026, time.November, 20, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("domrfWeeklyPDFItems: %v", err)
	}
	if len(items) != 2 || items[0].Date.Format(domrfWeeklyDateLayout) != "27.11.2026" || items[1].Date.Format(domrfWeeklyDateLayout) != "04.12.2026" {
		t.Errorf("выпуски %v, want [27.11.2026, 04.12.2026] (старые первыми)", items)
	}

	// Вторая страница повторяет первую: since=01.01.2026 не даёт остановиться на первой, дубли
	// дат отбрасываются — выпусков столько же, сколько на одной странице (6).
	stub(map[int][]byte{1: page1, 2: page1})
	items, err = domrfWeeklyPDFItems(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("дубль даты: %v", err)
	}
	if len(items) != 6 {
		t.Errorf("дубль даты: выпусков %d, want 6 (страница 1 без повторов)", len(items))
	}

	// Пустая первая страница — ошибка разметки, а не «нет недель».
	stub(map[int][]byte{1: emptyPage})
	if _, err = domrfWeeklyPDFItems(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)); err == nil {
		t.Error("ожидалась ошибка: первая страница листинга пуста")
	}

	// Листинг без единой недельной записи — ошибка после domrfWeeklyPDFSearchPages страниц.
	stub(map[int][]byte{1: nonWeekly})
	_, err = domrfWeeklyPDFItems(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	if err == nil {
		t.Fatal("ожидалась ошибка: в листинге нет недельных записей")
	}
	if !strings.Contains(err.Error(), "недельного PDF") {
		t.Errorf("ошибка %q не называет причину (нет недельного PDF)", err)
	}
}
