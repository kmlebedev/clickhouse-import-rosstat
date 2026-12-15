package bonds

import "github.com/kmlebedev/clickhouse-import-rosstat/chimport"

// bondImporters — единственная точка регистрации импортёров пакета.
var bondImporters = []chimport.ImportStat{
	&moexBondCashflows{},
	&bondYield{},
	&bondLiquidity{},
	&bondSessionCalendar{},
	&bondInstrumentDaily{},
	&bondFXSnapshot{},
	&bondResearchUniverse{},
}

func init() {
	chimport.Stats = append(chimport.Stats, bondImporters...)
}
