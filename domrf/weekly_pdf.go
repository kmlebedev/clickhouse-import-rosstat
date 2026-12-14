package domrf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

// Резервный путь недельных ставок, когда страница аналитики закрыта JS-оболочкой ServicePipe.
//
// Блок mortgage-dinamika-stavok живёт только в HTML страницы (JSON в атрибутах main#app), а API
// отдаёт лишь листинги разделов. При этом те же ставки топ-20 банков ДОМ.РФ публикует недельным
// PDF «Анализ развития конкурентной среды» (раздел аналитики 823): на его первой странице таблица
// «Средневзвешенные ставки по ТОП-20 банков» с теми же четырьмя продуктами и той же датой недели.
// Сверено на выпуске 16.10.2026: 18,76 / 10,00 / 18,69 / 18,39 совпадают с блоком JSON (и с
// таблицей domrf_mortgage_weekly строк 2026-10-16). PDF — официальная публикация источника.
const (
	// domrfWeeklyListUrl — JSON-листинг раздела 823 («Рыночные ставки предложения…»): те же
	// выпуски, что на странице аналитики. page добавляется к запросу.
	domrfWeeklyListUrl = domrfSite + "/api/v2/content/analytics/list/?section=823&include=Y"
	// domrfWeeklyListPageParam — параметр номера страницы листинга (страница сайта — 10 записей).
	domrfWeeklyListPageParam = "&page=%d"
	// domrfWeeklyPDFTitle — props.title недельного выпуска в листинге. Признак — заголовок, а не
	// имя выпуска: имя несёт дату недели («… на 4 декабря 2026 г.») и меняется с каждым файлом.
	domrfWeeklyPDFTitle = "Рыночные ставки предложения на рынке ипотечного кредитования"
	// domrfWeeklyPDFMaxPages — потолок обхода листинга: раздел 823 — 532 записи (недельные PDF,
	// «Топ ипотечных банков», квартальные обзоры; ~половина — недельные). 80 страниц покрывают
	// всю историю с 2021-09; потолок нужен только чтобы зависший листинг не крутил прогон.
	domrfWeeklyPDFMaxPages = 80
	// domrfWeeklyPDFSearchPages — сколько первых страниц листинга допускается пройти без единой
	// недельной записи, прежде чем признать смену разметки: страница раздела может целиком
	// состоять из месячных обзоров и рейтингов, но 10 страниц (100 записей) без недель — это
	// уже смена заголовка.
	domrfWeeklyPDFSearchPages = 10
	// domrfWeeklyPDFAnchor — якорь таблицы ставок на первой странице PDF-выпуска. Разбор ищет
	// строку значений «% годовых» только ниже якоря: в документе есть и другие числа и «%».
	domrfWeeklyPDFAnchor = "средневзвешенные ставки по топ-20 банков"
)

// domrfWeeklyPDFColumn — продукт недельного ряда и опорная часть его подписи в шапке PDF.
// Один литерал, а не два параллельных списка: перестановка в одном без другого молча подменила бы
// ряд. Подписи источника разбиты переносом на две строки («Семейная» / «ипотека1»,
// «Рефинанси-» / «рование-»), поэтому ищется основа слова.
type domrfWeeklyPDFColumn struct {
	Product string
	Stem    string
}

var domrfWeeklyPDFColumns = []domrfWeeklyPDFColumn{
	{Product: "Новостройка", Stem: "новостройка"},
	{Product: "Семейная ипотека", Stem: "семейная"},
	{Product: "Вторичный рынок", Stem: "вторичный"},
	{Product: "Рефинансирование", Stem: "рефинанси"},
}

// domrfWeeklyPDFReferenceStems — подписи колонок «Справочно» правее продуктов: их первая
// позиция задаёт правую границу полосы последнего продукта.
var domrfWeeklyPDFReferenceStems = []string{"доходность", "индекс", "инфляция"}

// domrfWeeklyPeriodRe — дата недели в props.period листинга: «Данные на 4 декабря 2026 г.».
// Месяц в родительном падеже разбирает util.MonthsToNum; дата — пятница отчётной недели.
var domrfWeeklyPeriodRe = regexp.MustCompile(`(?i)на\s+(\d{1,2})\s+([а-яё]+)\s+(\d{4})`)

// domrfWeeklyNumberRe — значение ставки в строке «% годовых»: десятичная запятая, 1–3 знака
// после неё (ставки — 2, инфляция в той же строке — 3), с границей токена.
var domrfWeeklyNumberRe = regexp.MustCompile(`\b\d{1,3},\d{1,3}\b`)

// domrfWeeklyListResponse — ответ JSON-листинга раздела. Поля прод-контракта: success и data.
type domrfWeeklyListResponse struct {
	Success bool                  `json:"success"`
	Data    []domrfWeeklyListItem `json:"data"`
}

// domrfWeeklyListItem — запись листинга: id, имя выпуска и props с файлом и периодом.
type domrfWeeklyListItem struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Props struct {
		Title  string `json:"title"`
		Period string `json:"period"`
		File   struct {
			Src       string `json:"src"`
			Extension string `json:"extension"`
			Name      string `json:"name"`
			Date      string `json:"date"`
		} `json:"file"`
	} `json:"props"`
}

// domrfWeeklyPDFItem — недельный выпуск для резервного пути: дата недели и адрес PDF.
type domrfWeeklyPDFItem struct {
	ID   string
	Date time.Time
	Src  string
}

// domrfWeeklyPeriodDate разбирает период листинга в дату недели. Чистая функция: ошибка называет
// исходный текст, чтобы смена формата периода не выглядела «нет новых недель».
func domrfWeeklyPeriodDate(period string) (time.Time, error) {
	m := domrfWeeklyPeriodRe.FindStringSubmatch(period)
	if m == nil {
		return time.Time{}, fmt.Errorf("период %q не вида «Данные на <день> <месяц> <год> г.»", period)
	}
	day, err := strconv.Atoi(m[1])
	if err != nil {
		return time.Time{}, fmt.Errorf("период %q: день %q: %w", period, m[1], err)
	}
	month, ok := util.MonthsToNum[strings.ToLower(m[2])]
	if !ok {
		return time.Time{}, fmt.Errorf("период %q: месяц %q не разобран", period, m[2])
	}
	year, err := strconv.Atoi(m[3])
	if err != nil {
		return time.Time{}, fmt.Errorf("период %q: год %q: %w", period, m[3], err)
	}
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC), nil
}

// domrfWeeklyPDFItemsFromPage разбирает одну страницу листинга: собирает недельные выпуски новее
// since, считает все недельные записи страницы (matched — по нему видно, что разметка листинга
// жива, даже если новых недель нет) и говорит, пора ли остановить обход (первая запись недельного
// выпуска не новее since). Чистая функция: страницу качает domrfWeeklyPDFItems, поэтому выбор
// выпуска проверяется офлайн на живом ответе API (стандарт §11.3).
func domrfWeeklyPDFItemsFromPage(list domrfWeeklyListResponse, since time.Time) (items []domrfWeeklyPDFItem, matched int, stop bool, err error) {
	for _, entry := range list.Data {
		if entry.Props.Title != domrfWeeklyPDFTitle || !strings.EqualFold(entry.Props.File.Extension, "pdf") {
			continue
		}
		matched++
		date, err := domrfWeeklyPeriodDate(entry.Props.Period)
		if err != nil {
			return nil, matched, false, fmt.Errorf("выпуск %s: %w", entry.ID, err)
		}
		if !date.After(since) {
			return items, matched, true, nil
		}
		if entry.Props.File.Src == "" {
			return nil, matched, false, fmt.Errorf("выпуск %s (%s): пустой адрес PDF", entry.ID, entry.Props.Period)
		}
		items = append(items, domrfWeeklyPDFItem{ID: entry.ID, Date: date, Src: entry.Props.File.Src})
	}
	return items, matched, false, nil
}

// domrfWeeklyListFetcher — загрузчик страницы листинга; переменная ради теста обхода: подмена
// офлайн-фикстурой проверяет остановку по since, дедуп и ошибки разметки без сети.
var domrfWeeklyListFetcher = util.GetFileBytesChecked

// domrfWeeklyPDFItems листает раздел 823 от новых выпусков к старым и собирает недельные PDF
// новее since (при пустой таблице since — эпоха из max(date), и собирается вся доступная история).
// Обход останавливается на первой записи недельного выпуска не новее since — это штатный тихий
// день: новых недель нет, ошибки нет. Чужие записи раздела («Топ ипотечных банков», квартальные
// обзоры) пропускаются по заголовку и расширению.
//
// Fail-fast: ошибка листинга, неразобранный период, пустая первая страница, и листинг, в котором
// за domrfWeeklyPDFSearchPages страниц не нашлось ни одной недельной записи (источник сменил
// заголовок). Иначе смена разметки выглядела бы «нет новых недель» при живом источнике. Дубли
// дат отбрасываются: страницы листинга могут перекрываться, и один выпуск скачался бы дважды.
func domrfWeeklyPDFItems(since time.Time) ([]domrfWeeklyPDFItem, error) {
	var items []domrfWeeklyPDFItem
	seen := make(map[string]bool)
	matched := 0
	stop := false
	capped := false
	for page := 1; page <= domrfWeeklyPDFMaxPages; page++ {
		url := fmt.Sprintf(domrfWeeklyListUrl+domrfWeeklyListPageParam, page)
		// Статус проверяется до разбора: WAF отвечает 403 HTML-страницей блокировки, и без этой
		// проверки она ушла бы в json.Unmarshal обычной ошибкой разметки.
		body, err := domrfWeeklyListFetcher(url)
		if err != nil {
			return nil, fmt.Errorf("листинг недельных выпусков: %w", domrfTransportError(err))
		}
		var list domrfWeeklyListResponse
		if err = json.Unmarshal(body, &list); err != nil {
			return nil, fmt.Errorf("листинг %s: разбор JSON: %w", url, err)
		}
		if !list.Success {
			return nil, fmt.Errorf("листинг %s ответил success=false", url)
		}
		if len(list.Data) == 0 {
			if page == 1 {
				return nil, fmt.Errorf("листинг %s пуст: раздел 823 не отдал ни одной записи", url)
			}
			break
		}
		pageItems, pageMatched, pageStop, err := domrfWeeklyPDFItemsFromPage(list, since)
		if err != nil {
			return nil, err
		}
		matched += pageMatched
		for _, item := range pageItems {
			key := item.Date.Format(domrfWeeklyDateLayout)
			if seen[key] {
				continue
			}
			seen[key] = true
			items = append(items, item)
		}
		if pageStop {
			stop = true
			break
		}
		if matched == 0 && page == domrfWeeklyPDFSearchPages {
			return nil, fmt.Errorf("в первых %d страницах листинга раздела 823 нет ни одного недельного PDF с заголовком %q: источник сменил разметку листинга",
				domrfWeeklyPDFSearchPages, domrfWeeklyPDFTitle)
		}
		if page == domrfWeeklyPDFMaxPages {
			capped = true
		}
	}
	if matched == 0 && !stop {
		return nil, fmt.Errorf("в листинге раздела 823 нет ни одного недельного PDF с заголовком %q: источник сменил разметку листинга",
			domrfWeeklyPDFTitle)
	}
	if capped {
		log.Warnf("%s: листинг пройден на %d страниц, а недель новее %s могло остаться больше — история может быть неполной",
			domrfWeeklyTable, domrfWeeklyPDFMaxPages, since.Format(domrfWeeklyDateLayout))
	}
	// Старые выпуски первыми: порядок записи не важен, но прогон читается в хронологии.
	for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
		items[i], items[j] = items[j], items[i]
	}
	return items, nil
}

// domrfWeeklyPDFRates разбирает первую страницу PDF-выпуска (`util.PDFText` с `-layout`) и
// возвращает ставки продуктов в порядке domrfWeeklyPDFColumns. Чистая функция (§6.1): текст
// приходит от вызывающего.
//
// Привязка значения к продукту — по полосе колонок: под каждой подписью шапки ровно одно число
// строки «% годовых»; правая граница полосы — следующая подпись продукта, у последнего — первая
// подпись «Справочно». Так значение «-» в колонке продукта не сдвигает соседей (иначе в
// «Рефинансирование» попало бы число доходности ОФЗ), а лишняя колонка или перестановка шапок
// ловятся, а не привязываются молча.
//
// Опорные проверки (стандарт §6.4): в тексте есть якорь таблицы и под ним строка «% годовых»;
// найдены все четыре подписи продуктов; у каждого продукта в его полосе ровно одно число; число
// левее первого продукта — ошибка; ставка в диапазоне (0, 100). Числа правее полосы последнего
// продукта — справочные колонки (ОФЗ, FRG100, инфляция) — не читаются.
func domrfWeeklyPDFRates(text []byte) ([]float64, error) {
	lines := strings.Split(string(text), "\n")
	anchorLine := -1
	for i, line := range lines {
		if strings.Contains(strings.ToLower(line), domrfWeeklyPDFAnchor) {
			anchorLine = i
			break
		}
	}
	if anchorLine < 0 {
		return nil, fmt.Errorf("якорь таблицы «Средневзвешенные ставки по ТОП-20 банков» не найден")
	}
	valueLine := -1
	for i := anchorLine + 1; i < len(lines); i++ {
		if strings.HasPrefix(strings.TrimSpace(lines[i]), "% годовых") {
			valueLine = i
			break
		}
	}
	if valueLine < 0 {
		return nil, fmt.Errorf("строка «%% годовых» ниже якоря таблицы не найдена")
	}
	header := lines[anchorLine:valueLine]

	// Сдвиги — в рунах: шапка кириллическая, и байтовый сдвиг уехал бы на число многобайтовых
	// символов левее подписи (2 байта на букву).
	columnOffset := func(stem string) int {
		for _, line := range header {
			lower := strings.ToLower(line)
			// Руны считаются от той же строки, в которой искали: ToLower может менять длину
			// (лигатуры, составные буквы), и срез исходной строки по чужому индексу уехал бы.
			if idx := strings.Index(lower, stem); idx >= 0 {
				return utf8.RuneCountInString(lower[:idx])
			}
		}
		return -1
	}
	starts := make([]int, len(domrfWeeklyPDFColumns))
	for i, column := range domrfWeeklyPDFColumns {
		starts[i] = columnOffset(column.Stem)
		if starts[i] < 0 {
			return nil, fmt.Errorf("в шапке таблицы нет продукта %q", column.Product)
		}
		if i > 0 && starts[i] <= starts[i-1] {
			return nil, fmt.Errorf("подпись продукта %q не правее предыдущей: колонки не разобрать", column.Product)
		}
	}
	rightBound := -1
	for _, stem := range domrfWeeklyPDFReferenceStems {
		if offset := columnOffset(stem); offset > starts[len(starts)-1] && (rightBound < 0 || offset < rightBound) {
			rightBound = offset
		}
	}
	if rightBound < 0 {
		return nil, fmt.Errorf("правая граница таблицы не найдена: нет подписей «Справочно» (%s)",
			strings.Join(domrfWeeklyPDFReferenceStems, ", "))
	}

	rates := make([]float64, len(starts))
	filled := make([]bool, len(starts))
	for _, loc := range domrfWeeklyNumberRe.FindAllStringIndex(lines[valueLine], -1) {
		columnAt := utf8.RuneCountInString(lines[valueLine][:loc[0]])
		if columnAt < starts[0] {
			return nil, fmt.Errorf("значение %q левее первого продукта — не привязано к колонке", lines[valueLine][loc[0]:loc[1]])
		}
		if columnAt >= rightBound {
			continue
		}
		column := -1
		for i := range starts {
			if columnAt >= starts[i] && (i+1 == len(starts) || columnAt < starts[i+1]) {
				column = i
				break
			}
		}
		if column < 0 {
			return nil, fmt.Errorf("значение %q не попало ни в одну полосу продукта", lines[valueLine][loc[0]:loc[1]])
		}
		if filled[column] {
			return nil, fmt.Errorf("у продукта %q два значения в строке «%% годовых»: %g и %q",
				domrfWeeklyPDFColumns[column].Product, rates[column], lines[valueLine][loc[0]:loc[1]])
		}
		raw := lines[valueLine][loc[0]:loc[1]]
		rate, err := strconv.ParseFloat(strings.Replace(raw, ",", ".", 1), 64)
		if err != nil {
			return nil, fmt.Errorf("продукт %q: значение %q не число: %w", domrfWeeklyPDFColumns[column].Product, raw, err)
		}
		if rate <= 0 || rate >= 100 {
			return nil, fmt.Errorf("продукт %q: значение %q вне диапазона (0, 100)%%", domrfWeeklyPDFColumns[column].Product, raw)
		}
		rates[column] = rate
		filled[column] = true
	}
	for i, ok := range filled {
		if !ok {
			return nil, fmt.Errorf("продукт %q: ставка в строке «%% годовых» не найдена (пропуск значения, например «-», не смешивает колонки)",
				domrfWeeklyPDFColumns[i].Product)
		}
	}
	return rates, nil
}

// domrfDownloadPDF — скачивание PDF-выпуска с короткими повторами (3 попытки с паузой 0,5/1 с):
// холодный старт качает до ~260 файлов подряд, и одиночный сетевой сбой не должен обнулять
// прогон. Жёсткий блок WAF (403/429) и контрактная ошибка (404) не ретраятся.
func domrfDownloadPDF(url string) ([]byte, error) {
	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		body, err := util.GetFileBytesChecked(url)
		if err == nil {
			return body, nil
		}
		lastErr = domrfTransportError(err)
		if errors.Is(lastErr, errDomrfSourceUnavailable) && domrfStatusBlocked(err) {
			return nil, lastErr
		}
		if !errors.Is(lastErr, errDomrfSourceUnavailable) && domrfStatusRe.MatchString(err.Error()) {
			return nil, lastErr
		}
		if attempt < 3 {
			time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
		}
	}
	return nil, lastErr
}

// domrfWeeklyBackfillPDF — резервный путь: недели новее последней записанной берутся из PDF-выпусков
// раздела 823. Записи старше последней недели таблицы не трогаются (история уже есть), поэтому
// тихий день стоит одного листинга и ни одного скачивания. Батч один на прогон (стандарт §6.2);
// Append и Send проверяются — иначе точка потерялась бы молча.
//
// Холодный старт (пустая таблица) собирает всю доступную историю — до 80 страниц листинга и
// ~260 PDF; сбой любого скачивания прерывает прогон до записи, и следующий прогон начинает
// заново (данные идемпотентны, но время теряется — бэкфилл лучше гонять отдельным прогоном).
func domrfWeeklyBackfillPDF(ctx context.Context, conn driver.Conn) (count int64, err error) {
	var since time.Time
	if err = conn.QueryRow(ctx, "SELECT max(date) FROM "+domrfWeeklyTable+" FINAL").Scan(&since); err != nil {
		return 0, fmt.Errorf("последняя неделя таблицы не прочитана: %w", err)
	}
	items, err := domrfWeeklyPDFItems(since)
	if err != nil {
		return 0, err
	}
	if len(items) == 0 {
		log.Infof("%s: недель новее %s в листинге нет", domrfWeeklyTable, since.Format(domrfWeeklyDateLayout))
		return 0, nil
	}
	var points []domrfWeeklyPoint
	for _, item := range items {
		body, err := domrfDownloadPDF(domrfSite + item.Src)
		if err != nil {
			return count, fmt.Errorf("выпуск %s: PDF не скачан: %w", item.ID, err)
		}
		text, err := util.PDFText(ctx, body, util.PDFLayout)
		if err != nil {
			return count, fmt.Errorf("выпуск %s: %w", item.ID, err)
		}
		rates, err := domrfWeeklyPDFRates(text)
		if err != nil {
			return count, fmt.Errorf("выпуск %s (%s): %w", item.ID, item.Date.Format(domrfWeeklyDateLayout), err)
		}
		for i, rate := range rates {
			points = append(points, domrfWeeklyPoint{Product: domrfWeeklyPDFColumns[i].Product, Date: item.Date, Rate: rate})
		}
		log.Infof("%s: выпуск %s (%s): %d ставки из PDF", domrfWeeklyTable, item.ID, item.Date.Format(domrfWeeklyDateLayout), len(rates))
	}
	batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+domrfWeeklyTable)
	if err != nil {
		return count, err
	}
	for i, point := range points {
		if err = batch.Append(point.Product, point.Date, point.Rate); err != nil {
			_ = batch.Abort()
			return count, fmt.Errorf("append точки %d (%s, %s): %w", i+1, point.Product, point.Date.Format(domrfWeeklyDateLayout), err)
		}
		count++
	}
	if err = batch.Send(); err != nil {
		return count, err
	}
	return count, nil
}
