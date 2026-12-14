// Package domrf — машиночитаемая аналитика ДОМ.РФ о рынке жилья: месячный рынок ипотеки
// (выдачи, ДДУ, портфель, просрочка, ставки), недельная ставка предложения по продуктам и
// индекс цен на первичном рынке по регионам.
//
// Пакет отвечает на вопрос «идёт ли кредит в недвижимость как в инвестиционный актив», а не
// «сколько семей купили квартиру»: первичка (ДДУ) отделена от вторички, цена кредита дана в
// недельном темпе, цена актива — по регионам и в паре с числом сделок.
//
// Пакет `bank/` не трогается: там остаётся `domrf_mortgage` (месячная ставка предложения по
// банкам, в долях). Новые таблицы хранят проценты, как их отдаёт источник, — смешивать единицы в
// одной витрине запрещено (см. комментарий v_domrf_mortgage).
//
// Источник закрыт антиботом ServicePipe. До 2026-12-14 оболочка приходила вероятностно (повторы
// помогали), с 2026-12-14 — на каждый запрос без браузера, а WAF отвечает 403 и на content-API;
// поэтому страница качается только через domrfGetPage (повторы + детект оболочки), а импортёры
// отличают недоступность источника от поломки разметки (errDomrfSourceUnavailable) и при уже
// наполненной таблице пропускают обновление с предупреждением (domrfSkipUnavailable, стандарт
// §12.3). Недельные ставки при доступном API догружаются из PDF-выпусков раздела 823
// (domrf/weekly_pdf.go). Разведка — docs/research/2026-10-23-domrf-analytics-sources.md.
package domrf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/PuerkitoBio/goquery"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	// domrfSite — домен источника (punycode дом.рф). Литерал: тесты сверяют сборку адресов.
	domrfSite = "https://xn--d1aqf.xn--p1ai"
	// domrfAnalyticsPage — страница, в атрибутах main#app которой лежат оба блока: ссылка на
	// книгу «Общая таблица по РФ» и недельные ставки. JSON-API раздела отдаёт только листинги
	// этих блоков (section=838 — «Топ ипотечных банков»), поэтому страница остаётся входом.
	domrfAnalyticsPage = domrfSite + "/analytics/mortgage/"
	// domrfPriceIndexUrl — JSON-API индекса цен: POST с фильтром регионов, антиботом не закрыт.
	domrfPriceIndexUrl = domrfSite + "/api/v2/priceindex/living/mainchart/"

	// domrfAppSelector — элемент, в атрибутах которого страница несёт JSON-блоки (имена
	// атрибутов — коды блоков: statistical_series, mortgage-dinamika-stavok, …).
	domrfAppSelector = "main#app"

	// domrfChallengeMaxBytes — верхняя граница размера JS-оболочки (1 787–1 795 байт на
	// 2026-10-23); реальная страница — 110–130 КБ. Порог отделяет оболочку от любой настоящей
	// страницы с запасом в 25 раз.
	domrfChallengeMaxBytes = 4096
	// domrfChallengeMarkers — маркеры JS-оболочки ServicePipe: внешний скрипт загрузчика и
	// собственный тег-заглушка. Одного размера мало: пустая страница-ошибка тоже короткая, но
	// её должен увидеть разбор, а не ретрай.
	domrfChallengeMarkers = "servicepipe js-challenge-loader"
)

// domrfIsChallenge — страница является JS-оболочкой антибота, а не содержимым. Чистая функция
// (§6.1): разбор не ходит в сеть, поэтому детект проверяется офлайн на фикстуре.
func domrfIsChallenge(page []byte) bool {
	if len(page) == 0 || len(page) >= domrfChallengeMaxBytes {
		return false
	}
	body := string(page)
	for _, marker := range strings.Fields(domrfChallengeMarkers) {
		if strings.Contains(body, marker) {
			return true
		}
	}
	return false
}

// domrfMaxAttempts / domrfRetryDelay — политика повторов страницы: антибот вероятностный по
// замыслу (2026-10-23: 1–5 успехов из 8–20 попыток), с 2026-12-14 оболочка приходит на каждый
// запрос без браузера, и жёсткий блок WAF (403/429) выходит из цикла сразу. Переменные, а не
// константы, ради тестов: подмена на 2 попытки с паузой 1 мс проверяет ветку без 40 секунд сна.
var (
	domrfMaxAttempts = 20
	domrfRetryDelay  = 2 * time.Second
)

// errDomrfSourceUnavailable — источник не отдал страницу или API: JS-оболочка ServicePipe после
// всех попыток либо WAF-блок (403). Отдельная причина, а не строка: импортёры, у которых есть
// резервный путь или допустим пропуск обновления, отличают её от поломки разметки и не валят шаг
// из-за антибота (стандарт §12.3). С 2026-12-14 WAF блокирует запросы без браузерного JS на всех
// путях (страница, API-листинг, файлы), поэтому «недоступен» — штатное состояние источника.
var errDomrfSourceUnavailable = fmt.Errorf("источник недоступен")

// domrfPageFetcher — загрузчик HTML-страницы; переменная, а не прямой вызов, ради тестов рынка:
// подмена на заведомо падающий загрузчик проверяет резервные ветки без 20 сетевых попыток.
var domrfPageFetcher = domrfGetPage

// domrfGetPage качает страницу, повторяя запрос, пока не придёт содержимое вместо оболочки.
// Ошибка последней попытки возвращается вызывающему: «страница не получена» — это сбой прогона,
// а не «0 строк» (иначе пустая таблица выглядела бы успешным импортом).
func domrfGetPage(pageUrl string) ([]byte, error) {
	var lastErr error
	for attempt := 1; attempt <= domrfMaxAttempts; attempt++ {
		// GetFileBytesChecked, а не GetPage: WAF отвечает 403 страницей блокировки, и без проверки
		// статуса она ушла бы в разбор как «страница без блоков данных» — неотличимо от смены
		// разметки. 403/429/5xx и сетевой сбой — причина недоступности источника, 400/404 — нет.
		page, err := util.GetFileBytesChecked(pageUrl)
		switch {
		case err != nil:
			lastErr = domrfTransportError(err)
			if domrfStatusBlocked(err) {
				// Жёсткий блок WAF (403/429/3xx) не снимется паузой в 2 секунды: 20 повторов
				// только долбили бы закрытый источник. JS-оболочка (200) ретраится как раньше.
				return nil, fmt.Errorf("%s: страница не получена (блокировка WAF): %w", pageUrl, lastErr)
			}
		case domrfIsChallenge(page):
			lastErr = fmt.Errorf("%w: JS-оболочка антибота ServicePipe (%d байт)", errDomrfSourceUnavailable, len(page))
		default:
			return page, nil
		}
		if attempt < domrfMaxAttempts {
			time.Sleep(domrfRetryDelay/2 + rand.N(domrfRetryDelay))
		}
	}
	// Недоступность — по ошибке последней попытки: ранний 503, за которым пришёл 404, означает
	// смену пути, а не блокировку, и пропуск обновления не должен это глушить (lastErr несёт
	// sentinel только у оболочки и классифицированной блокировки).
	return nil, fmt.Errorf("%s: страница не получена за %d попыток: %w", pageUrl, domrfMaxAttempts, lastErr)
}

// domrfStatusRe — код HTTP-статуса в ошибке util.GetFileBytesChecked/PostFileBytes
// («GET …: статус 403: …», «POST …: status 400: …»). Единственный способ отличить блокировку
// (403/429/3xx/5xx) от контрактной ошибки (400/404), которую нельзя глотать как недоступность.
// Строковый контракт с util — до появления типизированной ошибки статуса (прецедент —
// util.SourceReadError); при смене формата сообщения util классификация вернёт «не блокировка».
var domrfStatusRe = regexp.MustCompile(`(?:статус|status) (\d{3})`)

// domrfStatusBlocked — ошибка транспорта несёт жёсткий блок WAF (403/429) или нестандартный
// редирект (3xx): повторять запрос бессмысленно, ответ детерминирован.
func domrfStatusBlocked(err error) bool {
	if err == nil {
		return false
	}
	m := domrfStatusRe.FindStringSubmatch(err.Error())
	if m == nil {
		return false
	}
	code, convErr := strconv.Atoi(m[1])
	return convErr == nil && (code == http.StatusForbidden || code == http.StatusTooManyRequests || (code >= 300 && code < 400))
}

// domrfBlocks возвращает атрибуты main#app: имя атрибута — код блока, значение — JSON блока.
// Отсутствие элемента — ошибка: страница пришла без данных (сменилась вёрстка или источник
// отдал другую страницу), и молчаливый пустой набор блоков скрыл бы это.
func domrfBlocks(page []byte) (map[string]string, error) {
	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(page))
	if err != nil {
		return nil, fmt.Errorf("разбор страницы: %w", err)
	}
	selection := doc.Find(domrfAppSelector).First()
	if selection.Length() == 0 {
		return nil, fmt.Errorf("элемент %s не найден: страница без блоков данных", domrfAppSelector)
	}
	attrs := selection.Get(0).Attr
	blocks := make(map[string]string, len(attrs))
	for _, attr := range attrs {
		if attr.Key == "id" || attr.Key == "class" {
			continue
		}
		blocks[attr.Key] = attr.Val
	}
	if len(blocks) == 0 {
		return nil, fmt.Errorf("у %s нет блоков данных", domrfAppSelector)
	}
	return blocks, nil
}

// domrfBlock разбирает JSON блока по его имени. Ошибка называет блок: у страницы их больше
// десяти, и «invalid character» без имени не подсказывает, какой из них сломался.
func domrfBlock[T any](blocks map[string]string, name string) (out T, err error) {
	raw, ok := blocks[name]
	if !ok {
		return out, fmt.Errorf("блок %q не найден среди атрибутов %s", name, domrfAppSelector)
	}
	if err = json.Unmarshal([]byte(raw), &out); err != nil {
		return out, fmt.Errorf("блок %q: разбор JSON: %w", name, err)
	}
	return out, nil
}

// domrfTransportError классифицирует ошибку транспорта: 403/429/3xx/5xx и сетевой сбой —
// недоступность источника (errDomrfSourceUnavailable), 400/404 и прочие статусы — обычная ошибка
// (контракт, переехавший путь, смена разметки). Без классификации «пропуск обновления» глушил бы
// поломки.
func domrfTransportError(err error) error {
	if err == nil {
		return nil
	}
	if m := domrfStatusRe.FindStringSubmatch(err.Error()); m != nil {
		code, convErr := strconv.Atoi(m[1])
		if convErr == nil && code != http.StatusForbidden && code != http.StatusTooManyRequests && code < 500 && (code < 300 || code >= 400) {
			return err
		}
	}
	return fmt.Errorf("%w: %w", errDomrfSourceUnavailable, err)
}

// domrfSkipUnavailable превращает недоступность источника в предупреждение, если таблица уже
// наполнена: антибот не должен валить шаг и лишать данных следующие импортёры цепочки (стандарт
// §12.3), а пропущенное обновление видно в логе шага. Пустая таблица — по-прежнему ошибка:
// пропускать нечего, и «0 строк» скрыло бы, что источник не прочитан ни разу. Любая другая ошибка
// возвращается как есть — поломка разметки или базы обязана остаться громкой.
func domrfSkipUnavailable(ctx context.Context, conn driver.Conn, table string, err error) error {
	if err == nil || !errors.Is(err, errDomrfSourceUnavailable) {
		return err
	}
	var rows uint64
	if qerr := conn.QueryRow(ctx, "SELECT count() FROM "+table+" FINAL").Scan(&rows); qerr != nil {
		return fmt.Errorf("%s: число строк таблицы не прочитано: %w", table, qerr)
	}
	if rows == 0 {
		return err
	}
	log.Warnf("%v — обновление пропущено, таблица %s остаётся на последней загруженной версии (%d точек)",
		err, table, rows)
	return nil
}

// domrfPriceIndexRequest — тело POST индекса цен. Поля повторяют запрос фронта источника:
// date_from/date_to существуют в контракте, но API их не принимает (400 на любой формат),
// поэтому всегда nil — история отдаётся целиком.
type domrfPriceIndexRequest struct {
	Regions  []domrfPriceIndexRequestRegion `json:"regions"`
	DateTo   *string                        `json:"date_to"`
	DateFrom *string                        `json:"date_from"`
}

// domrfPriceIndexRequestRegion — один слот фильтра: регион, класс жилья и разрез по комнатам.
// Класс источник игнорирует (в ответе всегда «Общий»), но поле обязательно в контракте.
type domrfPriceIndexRequestRegion struct {
	Region      string `json:"region"`
	EstateClass string `json:"estateClass"`
	Rooms       string `json:"rooms"`
	ID          int    `json:"id"`
}

// domrfPostPriceIndex отправляет запрос индекса цен и возвращает тело ответа. Повтор — тот же,
// что у страницы: антибот на API не наблюдался, но ответ-оболочка с кодом 200 неотличима от
// данных без этой проверки. Ошибка статуса приходит из util.PostFileBytes с началом тела: 400
// «поле date_from» — диагностика контракта, а не сетевой сбой.
func domrfPostPriceIndex(payload []byte) ([]byte, error) {
	headers := map[string]string{"Content-Type": "application/json", "Accept": "application/json"}
	var lastErr error
	for attempt := 1; attempt <= domrfMaxAttempts; attempt++ {
		body, err := util.PostFileBytes(domrfPriceIndexUrl, payload, headers)
		switch {
		case err != nil:
			lastErr = domrfTransportError(err)
			if domrfStatusBlocked(err) {
				return nil, fmt.Errorf("%s: ответ не получен (блокировка WAF): %w", domrfPriceIndexUrl, lastErr)
			}
		case domrfIsChallenge(body):
			lastErr = fmt.Errorf("%w: JS-оболочка антибота ServicePipe (%d байт)", errDomrfSourceUnavailable, len(body))
		default:
			return body, nil
		}
		if attempt < domrfMaxAttempts {
			time.Sleep(domrfRetryDelay/2 + rand.N(domrfRetryDelay))
		}
	}
	return nil, fmt.Errorf("%s: ответ не получен за %d попыток: %w", domrfPriceIndexUrl, domrfMaxAttempts, lastErr)
}
