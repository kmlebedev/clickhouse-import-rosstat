package acra

import "github.com/kmlebedev/clickhouse-import-rosstat/chimport"

var acraImporters = []chimport.ImportStat{
	&acraRatings{},
}

func init() {
	chimport.Stats = append(chimport.Stats, acraImporters...)
}
