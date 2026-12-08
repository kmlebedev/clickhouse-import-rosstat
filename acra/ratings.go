package acra

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	acraImporter = "acra_ratings"
	acraTable    = "acra_ratings"
	acraInsert   = "INSERT INTO " + acraTable
	acraAgency   = "ACRA"
	acraSource   = "acra-ratings.ru"

	acraPageSize = 100
	acraMaxPages = 200
)

var (
	acraBaseURL   = "https://www.acra-ratings.ru/local/ajax/get_rate_emission.php"
	acraPageDelay = 250 * time.Millisecond
)

var errACRANotSuccess = errors.New("acra: response success=false")

const acraDdl = `CREATE TABLE IF NOT EXISTS %s (
    isin String,
    issuer String,
    sector LowCardinality(String),
    rating String,
    rating_scale LowCardinality(String),
    rating_agency LowCardinality(String),
    action LowCardinality(String),
    rating_date Date,
    press_release_url String,
    is_withdrawn UInt8,
    loaded_at DateTime('Europe/Moscow'),
    source LowCardinality(String)
) ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (isin, rating_date, rating_agency, action)
COMMENT 'Рейтинговые действия ACRA по ISIN: рейтинг, шкала, действие, дата и признак отзыва. Сырая таблица; агенту выдаётся только витрина v_acra_ratings. Не оценка вероятности дефолта и не инвестиционная рекомендация.'`

type acraRatings struct{}

func (s *acraRatings) Name() string { return acraImporter }

func (s *acraRatings) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(acraDdl, acraTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", acraTable, err)
	}
	// Витрины публикуются до загрузки: при WAF/403 источник не должен скрывать
	// витрину, которая честно показывает rating_status='missing'. Успешный
	// прогон ниже заменяет их тем же определением и обновляет данные.
	created, err := util.CreateView(ctx, conn, vAcraRatings)
	if err != nil {
		return 0, fmt.Errorf("%s: view %s: %w", acraTable, vAcraRatings.Name, err)
	}
	if !created {
		return 0, fmt.Errorf("%s: view %s was not created", acraTable, vAcraRatings.Name)
	}
	created, err = util.CreateView(ctx, conn, vVDOIssuer)
	if err != nil {
		return 0, fmt.Errorf("%s: view %s: %w", acraTable, vVDOIssuer.Name, err)
	}
	if !created {
		log.Warnf("%s: view %s skipped: run bonds importers first", acraTable, vVDOIssuer.Name)
	}

	rows, stats, err := fetchACRAPages(ctx, acraBaseURL)
	if err != nil {
		return 0, err
	}

	batch, err := conn.PrepareBatch(ctx, acraInsert)
	if err != nil {
		return 0, fmt.Errorf("%s: prepare batch: %w", acraTable, err)
	}
	for _, row := range rows {
		withdrawn := uint8(0)
		if row.IsWithdrawn {
			withdrawn = 1
		}
		if err = batch.Append(
			row.ISIN,
			row.Issuer,
			row.Sector,
			row.Rating,
			row.RatingScale,
			row.RatingAgency,
			row.Action,
			row.RatingDate,
			row.PressReleaseURL,
			withdrawn,
			row.LoadedAt,
			row.Source,
		); err != nil {
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: append %s %s: %w", acraTable, row.ISIN, row.Action, err)
		}
		count++
	}
	if err = batch.Send(); err != nil {
		return 0, fmt.Errorf("%s: send batch: %w", acraTable, err)
	}

	log.Infof("%s: imported %d rows (pages=%d, items=%d, malformed=%d)", acraTable, count, stats.Pages, stats.Items, stats.Malformed)
	return count, nil
}

type acraFetchStats struct {
	Pages     int
	Items     int
	Malformed int
	Rows      int
}

func fetchACRAPages(ctx context.Context, baseURL string) ([]acraRatingRow, acraFetchStats, error) {
	var stats acraFetchStats
	loadedAt := time.Now().In(acraMoscow)
	rows := make([]acraRatingRow, 0, acraPageSize)
	total := -1
	countPages := -1

	for page := 1; page <= acraMaxPages; page++ {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		url := fmt.Sprintf("%s?count=%d&page=%d", baseURL, acraPageSize, page)
		var response acraPage
		if err := util.GetJSON(url, &response); err != nil {
			return nil, stats, fmt.Errorf("%s: page %d: %w", acraTable, page, err)
		}
		if !response.Success {
			return nil, stats, fmt.Errorf("%s: page %d: %w", acraTable, page, errACRANotSuccess)
		}
		if page == 1 {
			total = response.Data.Total
			countPages = response.Data.CountPages
			if total <= 0 {
				return nil, stats, fmt.Errorf("%s: empty response: total=%d", acraTable, total)
			}
			if countPages <= 0 {
				countPages = (total + acraPageSize - 1) / acraPageSize
			}
			if countPages > acraMaxPages {
				return nil, stats, fmt.Errorf("%s: count_pages=%d exceeds limit %d", acraTable, countPages, acraMaxPages)
			}
		}
		parsed, malformed, err := parseACRAPage(response, loadedAt)
		if err != nil {
			return nil, stats, fmt.Errorf("%s: page %d: %w", acraTable, page, err)
		}
		rows = append(rows, parsed...)
		stats.Pages++
		stats.Items += len(response.Data.Items)
		stats.Malformed += malformed
		if malformed > 0 {
			log.Warnf("%s: page %d: skipped %d malformed rows", acraTable, page, malformed)
		}
		if page >= countPages {
			break
		}
		if len(response.Data.Items) == 0 {
			break
		}
		if acraPageDelay > 0 {
			select {
			case <-time.After(acraPageDelay):
			case <-ctx.Done():
				return nil, stats, ctx.Err()
			}
		}
	}

	if stats.Items < total {
		return nil, stats, fmt.Errorf("%s: fetched %d items, total %d", acraTable, stats.Items, total)
	}
	if stats.Items > total {
		log.Warnf("%s: fetched %d items, total %d", acraTable, stats.Items, total)
	}
	rows = dedupACRARows(rows)
	stats.Rows = len(rows)
	if len(rows) == 0 {
		return nil, stats, fmt.Errorf("%s: no valid emission ratings", acraTable)
	}
	return rows, stats, nil
}

func dedupACRARows(rows []acraRatingRow) []acraRatingRow {
	type key struct {
		ISIN   string
		Date   time.Time
		Agency string
		Action string
	}
	index := make(map[key]int, len(rows))
	result := make([]acraRatingRow, 0, len(rows))
	for _, row := range rows {
		k := key{ISIN: row.ISIN, Date: row.RatingDate, Agency: row.RatingAgency, Action: row.Action}
		if at, ok := index[k]; ok {
			result[at] = row
			continue
		}
		index[k] = len(result)
		result = append(result, row)
	}
	return result
}
