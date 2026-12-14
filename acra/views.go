package acra

import "github.com/kmlebedev/clickhouse-import-rosstat/util"

var vAcraRatings = util.View{
	Name:   "v_acra_ratings",
	Tables: []string{acraTable},
	Select: `SELECT isin, issuer, sector, rating, rating_scale, rating_agency,
       last_rating_date AS rating_date, rating_action, last_is_withdrawn AS is_withdrawn,
       rating_status, rating_reason, press_release_url, updated_at, source
FROM (
    SELECT isin,
           argMax(issuer, rating_date) AS issuer,
           argMax(sector, rating_date) AS sector,
           argMax(rating, rating_date) AS rating,
           argMax(rating_scale, rating_date) AS rating_scale,
           argMax(rating_agency, rating_date) AS rating_agency,
           max(rating_date) AS last_rating_date,
           argMax(action, rating_date) AS rating_action,
           argMax(is_withdrawn, rating_date) AS last_is_withdrawn,
           if(argMax(is_withdrawn, rating_date) = 1, 'withdrawn', 'active') AS rating_status,
           if(argMax(is_withdrawn, rating_date) = 1, 'withdrawn', 'ok') AS rating_reason,
           argMax(press_release_url, rating_date) AS press_release_url,
           max(loaded_at) AS updated_at,
           argMax(source, rating_date) AS source
    FROM acra_ratings FINAL
    WHERE isin != ''
    GROUP BY isin
)`,
	Comment: "Последнее рейтинговое действие ACRA по каждому ISIN: рейтинг, шкала, дата, " +
		"действие и признак отзыва. rating_status=active — рейтинг действует; withdrawn — " +
		"отозван; rating_reason объясняет статус. Это минимальный набор полей с атрибуцией " +
		"acra-ratings.ru, а не полный рейтинговый список и не оценка вероятности дефолта. " +
		"Сырая acra_ratings агенту не выдана.",
	Columns: map[string]string{
		"isin":              "ISIN выпуска по данным ACRA",
		"issuer":            "Эмитент из рейтингового действия ACRA",
		"sector":            "Сектор эмитента по классификации ACRA",
		"rating":            "Рейтинг последнего действия, например BBB(RU)",
		"rating_scale":      "Рейтинговая шкала ACRA (национальная или иная)",
		"rating_agency":     "Агентство: ACRA",
		"rating_date":       "Дата последнего рейтингового действия",
		"rating_action":     "Текст действия: присвоен, подтвержден, отозван и т.п.",
		"is_withdrawn":      "1 — последний рейтинг отозван, 0 — действует",
		"rating_status":     "active — рейтинг действует; withdrawn — отозван",
		"rating_reason":     "ok — действует; withdrawn — отозван",
		"press_release_url": "Ссылка на пресс-релиз ACRA",
		"updated_at":        "Время последней загрузки строки (Europe/Moscow)",
		"source":            "Источник: acra-ratings.ru",
	},
}
