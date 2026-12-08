package acra

import (
	"strings"
	"time"
)

const acraSiteURL = "https://www.acra-ratings.ru"

var acraMoscow = time.FixedZone("MSK", 3*60*60)

type acraPage struct {
	Success bool     `json:"success"`
	Data    acraData `json:"data"`
}

type acraData struct {
	Items      []acraItem `json:"items"`
	Total      int        `json:"total"`
	CountPages int        `json:"count_pages"`
}

type acraItem struct {
	Type  string   `json:"type"`
	Title string   `json:"title"`
	URL   string   `json:"url"`
	Info  acraInfo `json:"info"`
}

type acraInfo struct {
	RatePerson   acraTypedValue[acraRatePerson]   `json:"ratePerson"`
	Rate         acraTypedValue[acraRate]         `json:"rate"`
	Sector       acraTypedValue[acraSector]       `json:"sector"`
	PressRelease acraTypedValue[acraPressRelease] `json:"pressRelease"`
	Emission     acraTypedValue[acraEmission]     `json:"emission"`
}

type acraTypedValue[T any] struct {
	Value T `json:"value"`
}

type acraRatePerson struct {
	Title string `json:"title"`
	ID    string `json:"id"`
	URL   string `json:"url"`
}

type acraRate struct {
	Title       string `json:"title"`
	RatingScale string `json:"rating_scale"`
	ActionName  string `json:"action_name"`
	ActionType  string `json:"action_type"`
	IsWithdrawn bool   `json:"is_withdrawn"`
}

type acraSector struct {
	Title string `json:"title"`
}

type acraPressRelease struct {
	Timestamp int64  `json:"timestamp"`
	URL       string `json:"url"`
	ID        string `json:"id"`
}

type acraEmission struct {
	Title string `json:"title"`
	ISIN  string `json:"isin"`
	ID    string `json:"id"`
	URL   string `json:"url"`
}

type acraRatingRow struct {
	ISIN            string
	Issuer          string
	Sector          string
	Rating          string
	RatingScale     string
	RatingAgency    string
	Action          string
	RatingDate      time.Time
	PressReleaseURL string
	IsWithdrawn     bool
	LoadedAt        time.Time
	Source          string
}

func parseACRAPage(page acraPage, loadedAt time.Time) ([]acraRatingRow, int, error) {
	if !page.Success {
		return nil, 0, errACRANotSuccess
	}
	rows := make([]acraRatingRow, 0, len(page.Data.Items))
	malformed := 0
	for _, item := range page.Data.Items {
		isin := strings.TrimSpace(item.Info.Emission.Value.ISIN)
		rating := strings.TrimSpace(item.Info.Rate.Value.Title)
		action := strings.TrimSpace(item.Info.Rate.Value.ActionName)
		timestamp := item.Info.PressRelease.Value.Timestamp
		if isin == "" || rating == "" || action == "" || timestamp <= 0 {
			malformed++
			continue
		}
		issuer := strings.TrimSpace(item.Info.RatePerson.Value.Title)
		if issuer == "" {
			issuer = strings.TrimSpace(item.Title)
		}
		rows = append(rows, acraRatingRow{
			ISIN:            isin,
			Issuer:          issuer,
			Sector:          strings.TrimSpace(item.Info.Sector.Value.Title),
			Rating:          rating,
			RatingScale:     strings.TrimSpace(item.Info.Rate.Value.RatingScale),
			RatingAgency:    acraAgency,
			Action:          action,
			RatingDate:      dateOnly(time.Unix(timestamp, 0).In(acraMoscow)),
			PressReleaseURL: absoluteACRAURL(item.Info.PressRelease.Value.URL),
			IsWithdrawn:     item.Info.Rate.Value.IsWithdrawn,
			LoadedAt:        loadedAt,
			Source:          acraSource,
		})
	}
	return rows, malformed, nil
}

func absoluteACRAURL(path string) string {
	path = strings.TrimSpace(path)
	switch {
	case path == "":
		return ""
	case strings.HasPrefix(path, "http://"), strings.HasPrefix(path, "https://"):
		return path
	case strings.HasPrefix(path, "/"):
		return acraSiteURL + path
	default:
		return acraSiteURL + "/" + path
	}
}

func dateOnly(value time.Time) time.Time {
	return time.Date(value.Year(), value.Month(), value.Day(), 0, 0, 0, 0, acraMoscow)
}
