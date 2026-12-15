package bonds

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	bondLiquidityImporter = "bond_liquidity"
	bondLiquidityTable    = "bond_liquidity_daily"
	bondLiquidityInsert   = "INSERT INTO " + bondLiquidityTable
)

const bondLiquidityDdl = `CREATE TABLE IF NOT EXISTS %s (
    date Date,
    sec_code LowCardinality(String),
    board LowCardinality(String),
    instrument_type LowCardinality(String),
    currency LowCardinality(String),
    bid Nullable(Float64),
    ask Nullable(Float64),
    mid Nullable(Float64),
    spread_bp Nullable(Float64),
    turnover Nullable(Float64),
    trade_count UInt32,
    avg_trade_size Nullable(Float64),
    max_trade_size Nullable(Float64),
    last_price Nullable(Float64),
    last_trade_time Nullable(DateTime('Europe/Moscow')),
    days_since_last_trade Nullable(UInt32),
    quote_time Nullable(DateTime('Europe/Moscow')),
    quote_age_sec Nullable(UInt64),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (date, sec_code, board)`

const (
	readLiquidityUniverseQuery = `SELECT seccode, board,
       max(lotsize) AS lotsize,
       anyIf(currency, currency != '') AS currency
FROM transaq_securities FINAL
WHERE board IN ('TQCB', 'TQOB') AND sectype = 'BOND'
GROUP BY seccode, board`

	readLiquidityFacesQuery = `SELECT sec_code, max(toFloat64(facevalue)) AS facevalue
FROM transaq_securities_info FINAL
GROUP BY sec_code`

	// transaq_trades.price — Float32 у transaq-clickhouse-exporter: всё ценовое
	// явно приводится к Float64, иначе Scan в float64 падает на живой таблице.
	readLiquidityTradesQuery = `SELECT sec_code, board,
       toUInt64(countIf(toDate(time) = toDate(now(), 'Europe/Moscow'))) AS trade_count,
       toFloat64(sumIf(toFloat64(price) * quantity, toDate(time) = toDate(now(), 'Europe/Moscow'))) AS day_price_qty,
       toFloat64(maxIf(toFloat64(price) * quantity, toDate(time) = toDate(now(), 'Europe/Moscow'))) AS day_max_price_qty,
       toFloat64(argMax(price, time)) AS last_price,
       max(time) AS last_time
FROM transaq_trades FINAL
WHERE board IN ('TQCB', 'TQOB') AND time >= now() - INTERVAL 90 DAY AND price > 0
GROUP BY sec_code, board`

	// transaq_quotes — поток обновлений уровней стакана: buy/Sell — объём на
	// уровне после обновления, <= 0 — уровень снят. Берём последнее состояние
	// каждого уровня за последние 7 дней: max/min по всей истории дали бы снятые
	// уровни и пересечённый стакан, а окно 1 день теряло бы котировки после
	// выходных и праздников.
	readLiquidityQuotesQuery = `SELECT sec_code, board,
       toFloat64(maxIf(price, level_buy > 0)) AS bid,
       toFloat64(minIf(price, level_sell > 0)) AS ask,
       max(level_time) AS quote_time
FROM (
    SELECT sec_code, board, price, level_buy, level_sell, level_time,
           max(level_time) OVER (PARTITION BY sec_code, board) AS last_time
    FROM (
        SELECT sec_code, board, price,
               argMax(buy, time) AS level_buy,
               argMax(Sell, time) AS level_sell,
               max(time) AS level_time
        FROM transaq_quotes FINAL
        WHERE board IN ('TQCB', 'TQOB') AND time >= now() - INTERVAL 7 DAY AND price > 0
        GROUP BY sec_code, board, price
    )
)
WHERE toDate(level_time, 'Europe/Moscow') = toDate(last_time, 'Europe/Moscow')
GROUP BY sec_code, board`

	// transaq_orderbook_snapshots — агрегированные по источникам снимки L2-книги
	// (transaq-clickhouse-exporter PR #23): bid_px по убыванию, ask_px по
	// возрастанию, полный снимок после каждого реконнекта. Берём последний
	// снимок бумаги за 7 дней; дубли ReplacingMergeTree побайтно равны, поэтому
	// argMax без FINAL. Пустой/односторонний снимок даёт bid или ask = 0 → NULL.
	readLiquiditySnapshotsQuery = `SELECT sec_code, board,
       if(length(bids) > 0, bids[1], 0) AS bid,
       if(length(asks) > 0, asks[1], 0) AS ask,
       quote_time
FROM (
    SELECT sec_code, board,
           argMax(bid_px, (observed_at, source_seq)) AS bids,
           argMax(ask_px, (observed_at, source_seq)) AS asks,
           toDateTime(max(observed_at), 'Europe/Moscow') AS quote_time
    FROM transaq_orderbook_snapshots
    WHERE board IN ('TQCB', 'TQOB') AND observed_at >= now() - INTERVAL 7 DAY
    GROUP BY sec_code, board
)`
)

type bondLiquidity struct{}

func (s *bondLiquidity) Name() string { return bondLiquidityImporter }

type liquidityMeta struct {
	Currency string
	LotSize  uint32
}

type liquidityTrade struct {
	DayPriceQty    float64
	DayMaxPriceQty float64
	LastPrice      float64
	LastTime       time.Time
	TradeCount     uint32
}

type liquidityQuote struct {
	Bid  *float64
	Ask  *float64
	Time time.Time
}

type bondLiquidityRow struct {
	Date               time.Time
	SecCode            string
	Board              string
	InstrumentType     string
	Currency           string
	Bid                *float64
	Ask                *float64
	Mid                *float64
	SpreadBP           *float64
	Turnover           *float64
	TradeCount         uint32
	AvgTradeSize       *float64
	MaxTradeSize       *float64
	LastPrice          *float64
	LastTradeTime      time.Time
	DaysSinceLastTrade *uint32
	QuoteTime          time.Time
	QuoteAgeSec        *uint64
	UpdatedAt          time.Time
}

func (s *bondLiquidity) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondLiquidityDdl, bondLiquidityTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondLiquidityTable, err)
	}
	now := time.Now().In(moscowLocation)
	settle := dateOnly(now)

	universe, err := readLiquidityUniverse(ctx, conn)
	if err != nil {
		return 0, err
	}
	if len(universe) == 0 {
		log.Warnf("%s: transaq_securities не дала ни одной облигации — no-op", bondLiquidityTable)
		return 0, s.publish(ctx, conn)
	}
	faces, err := readLiquidityFaces(ctx, conn)
	if err != nil {
		return 0, err
	}
	trades, err := readLiquidityTrades(ctx, conn)
	if err != nil {
		return 0, err
	}
	quotes, err := readLiquidityQuotes(ctx, conn)
	if err != nil {
		return 0, err
	}
	log.Infof("%s: облигаций=%d, faces=%d, trades=%d, quotes=%d",
		bondLiquidityTable, len(universe), len(faces), len(trades), len(quotes))

	rows := buildLiquidityRows(settle, now, universe, faces, trades, quotes)
	if len(rows) > 0 {
		batch, batchErr := conn.PrepareBatch(ctx, bondLiquidityInsert)
		if batchErr != nil {
			return 0, fmt.Errorf("%s: prepare batch: %w", bondLiquidityTable, batchErr)
		}
		for _, row := range rows {
			if err = batch.Append(
				row.Date,
				row.SecCode,
				row.Board,
				row.InstrumentType,
				row.Currency,
				nullableFloatPtr(row.Bid),
				nullableFloatPtr(row.Ask),
				nullableFloatPtr(row.Mid),
				nullableFloatPtr(row.SpreadBP),
				nullableFloatPtr(row.Turnover),
				row.TradeCount,
				nullableFloatPtr(row.AvgTradeSize),
				nullableFloatPtr(row.MaxTradeSize),
				nullableFloatPtr(row.LastPrice),
				nullableTime(row.LastTradeTime),
				nullableUint32Ptr(row.DaysSinceLastTrade),
				nullableTime(row.QuoteTime),
				nullableUint64Ptr(row.QuoteAgeSec),
				row.UpdatedAt,
			); err != nil {
				_ = batch.Abort()
				return 0, fmt.Errorf("%s: append %s/%s: %w", bondLiquidityTable, row.SecCode, row.Board, err)
			}
			count++
		}
		if err = batch.Send(); err != nil {
			return 0, fmt.Errorf("%s: send batch: %w", bondLiquidityTable, err)
		}
	}

	traded, quoted := 0, 0
	for _, row := range rows {
		if row.TradeCount > 0 {
			traded++
		}
		if row.Bid != nil || row.Ask != nil {
			quoted++
		}
	}
	log.Infof("%s: rows=%d, traded=%d, quoted=%d", bondLiquidityTable, len(rows), traded, quoted)
	return count, s.publish(ctx, conn)
}

func (s *bondLiquidity) publish(ctx context.Context, conn driver.Conn) error {
	if err := util.UpsertSeriesCatalog(ctx, conn, bondLiquiditySeriesMeta()); err != nil {
		return fmt.Errorf("%s: series catalog: %w", bondLiquidityTable, err)
	}
	created, err := util.CreateView(ctx, conn, vBondLiquidity)
	if err != nil {
		return fmt.Errorf("%s: view %s: %w", bondLiquidityTable, vBondLiquidity.Name, err)
	}
	if !created {
		log.Warnf("%s: view %s пропущена — нет исходной таблицы", bondLiquidityTable, vBondLiquidity.Name)
	}
	return nil
}

func readLiquidityUniverse(ctx context.Context, conn driver.Conn) (map[string]liquidityMeta, error) {
	result := make(map[string]liquidityMeta)
	exists, err := transaqTableExists(ctx, conn, "transaq_securities")
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: transaq_securities нет — вселенная пуста", bondLiquidityTable)
		return result, nil
	}
	rows, err := conn.Query(ctx, readLiquidityUniverseQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_securities: %w", bondLiquidityTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode, board, currency string
		var lotsize uint32
		if err = rows.Scan(&seccode, &board, &lotsize, &currency); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_securities: %w", bondLiquidityTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" {
			continue
		}
		result[code+"|"+board] = liquidityMeta{Currency: transaqCurrency(currency), LotSize: lotsize}
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_securities rows: %w", bondLiquidityTable, err)
	}
	return result, nil
}

func readLiquidityFaces(ctx context.Context, conn driver.Conn) (map[string]float64, error) {
	result := make(map[string]float64)
	exists, err := transaqTableExists(ctx, conn, "transaq_securities_info")
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: transaq_securities_info нет — оборот останется NULL", bondLiquidityTable)
		return result, nil
	}
	rows, err := conn.Query(ctx, readLiquidityFacesQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_securities_info: %w", bondLiquidityTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode string
		var face float64
		if err = rows.Scan(&seccode, &face); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_securities_info: %w", bondLiquidityTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" || face <= 0 {
			continue
		}
		result[code] = face
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_securities_info rows: %w", bondLiquidityTable, err)
	}
	return result, nil
}

func readLiquidityTrades(ctx context.Context, conn driver.Conn) (map[string]liquidityTrade, error) {
	result := make(map[string]liquidityTrade)
	exists, err := transaqTableExists(ctx, conn, "transaq_trades")
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: transaq_trades нет — trade_count=0", bondLiquidityTable)
		return result, nil
	}
	rows, err := conn.Query(ctx, readLiquidityTradesQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_trades: %w", bondLiquidityTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode, board string
		var tradeCount uint64
		var dayPriceQty, dayMaxPriceQty, lastPrice float64
		var lastTime time.Time
		if err = rows.Scan(&seccode, &board, &tradeCount, &dayPriceQty, &dayMaxPriceQty, &lastPrice, &lastTime); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_trades: %w", bondLiquidityTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" {
			continue
		}
		result[code+"|"+board] = liquidityTrade{
			DayPriceQty:    dayPriceQty,
			DayMaxPriceQty: dayMaxPriceQty,
			LastPrice:      lastPrice,
			LastTime:       lastTime,
			TradeCount:     uint32(tradeCount),
		}
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_trades rows: %w", bondLiquidityTable, err)
	}
	return result, nil
}

// readLiquidityQuotes берёт bid/ask из снимков L2-стакана, а legacy
// transaq_quotes — только для бумаг без снимка. Снимок авторитетен целиком,
// даже пустой: legacy-уровни не подмешиваются, иначе вернулись бы фантомные
// уровни, пережившие реконнект.
func readLiquidityQuotes(ctx context.Context, conn driver.Conn) (map[string]liquidityQuote, error) {
	snapshots, err := readLiquidityQuoteSource(ctx, conn, "transaq_orderbook_snapshots", readLiquiditySnapshotsQuery)
	if err != nil {
		return nil, err
	}
	legacy, err := readLiquidityQuoteSource(ctx, conn, "transaq_quotes", readLiquidityQuotesQuery)
	if err != nil {
		return nil, err
	}
	merged, fromLegacy := mergeLiquidityQuotes(snapshots, legacy)
	log.Infof("%s: котировки — снимки стакана=%d, legacy transaq_quotes=%d (без снимка)",
		bondLiquidityTable, len(snapshots), fromLegacy)
	return merged, nil
}

// readLiquidityQuoteSource читает (sec_code, board, bid, ask, quote_time) из
// одного источника котировок; отсутствующая таблица — warning и пустой
// источник, ошибка чтения существующей — ошибка импорта.
func readLiquidityQuoteSource(ctx context.Context, conn driver.Conn, table, query string) (map[string]liquidityQuote, error) {
	result := make(map[string]liquidityQuote)
	exists, err := transaqTableExists(ctx, conn, table)
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: %s нет — котировки из него не берутся", bondLiquidityTable, table)
		return result, nil
	}
	rows, err := conn.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("%s: read %s: %w", bondLiquidityTable, table, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode, board string
		var bid, ask float64
		var quoteTime time.Time
		if err = rows.Scan(&seccode, &board, &bid, &ask, &quoteTime); err != nil {
			return nil, fmt.Errorf("%s: scan %s: %w", bondLiquidityTable, table, err)
		}
		code := cleanFixedString(seccode)
		if code == "" {
			continue
		}
		result[code+"|"+board] = newLiquidityQuote(bid, ask, quoteTime)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %s rows: %w", bondLiquidityTable, table, err)
	}
	return result, nil
}

func newLiquidityQuote(bid, ask float64, quoteTime time.Time) liquidityQuote {
	quote := liquidityQuote{Time: quoteTime}
	if bid > 0 {
		quote.Bid = &bid
	}
	if ask > 0 {
		quote.Ask = &ask
	}
	return quote
}

// mergeLiquidityQuotes отдаёт снимок, если он есть, иначе legacy-котировку;
// второе значение — сколько бумаг взято из legacy.
func mergeLiquidityQuotes(snapshots, legacy map[string]liquidityQuote) (map[string]liquidityQuote, int) {
	merged := make(map[string]liquidityQuote, len(snapshots)+len(legacy))
	for key, quote := range snapshots {
		merged[key] = quote
	}
	fromLegacy := 0
	for key, quote := range legacy {
		if _, ok := snapshots[key]; ok {
			continue
		}
		merged[key] = quote
		fromLegacy++
	}
	return merged, fromLegacy
}

func buildLiquidityRows(settle, updatedAt time.Time, universe map[string]liquidityMeta,
	faces map[string]float64, trades map[string]liquidityTrade,
	quotes map[string]liquidityQuote) []bondLiquidityRow {
	keys := make([]string, 0, len(universe))
	for key := range universe {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	rows := make([]bondLiquidityRow, 0, len(keys))
	for _, key := range keys {
		code, board := splitLiquidityKey(key)
		if code == "" || (board != boardTQCB && board != boardTQOB) {
			continue
		}
		meta := universe[key]
		lotSize := meta.LotSize
		if lotSize == 0 {
			lotSize = 1
		}
		face, hasFace := faces[code]
		trade := trades[key]
		quote := quotes[key]

		row := bondLiquidityRow{
			Date:           settle,
			SecCode:        code,
			Board:          board,
			InstrumentType: "corporate_bond",
			Currency:       meta.Currency,
			TradeCount:     trade.TradeCount,
			UpdatedAt:      updatedAt,
		}
		if board == boardTQOB {
			row.InstrumentType = "ofz_bond"
		}

		if trade.TradeCount == 0 {
			zero := 0.0
			row.Turnover = &zero
		} else if hasFace {
			turnover := trade.DayPriceQty * face / 100 * float64(lotSize)
			row.Turnover = &turnover
			avg := turnover / float64(trade.TradeCount)
			row.AvgTradeSize = &avg
		}
		if hasFace && trade.DayMaxPriceQty > 0 {
			maxSize := trade.DayMaxPriceQty * face / 100 * float64(lotSize)
			row.MaxTradeSize = &maxSize
		}
		if trade.LastPrice > 0 && !trade.LastTime.IsZero() {
			last := trade.LastPrice
			row.LastPrice = &last
			row.LastTradeTime = trade.LastTime
			days := daysBetween(trade.LastTime, settle)
			if days < 0 {
				days = 0
			}
			d := uint32(days)
			row.DaysSinceLastTrade = &d
		}

		row.Bid = quote.Bid
		row.Ask = quote.Ask
		// Пересечённый стакан (ask < bid) — артефакт потерянных обновлений
		// уровней: bid/ask сохраняем для диагностики, но mid/spread не считаем.
		if quote.Bid != nil && quote.Ask != nil && *quote.Ask >= *quote.Bid {
			mid := (*quote.Bid + *quote.Ask) / 2
			row.Mid = &mid
			if mid > 0 {
				spread := (*quote.Ask - *quote.Bid) / mid * 10000
				row.SpreadBP = &spread
			}
		}
		if !quote.Time.IsZero() {
			row.QuoteTime = quote.Time
			age := uint64(0)
			if updatedAt.After(quote.Time) {
				age = uint64(updatedAt.Sub(quote.Time).Seconds())
			}
			row.QuoteAgeSec = &age
		}
		rows = append(rows, row)
	}
	return rows
}

func splitLiquidityKey(key string) (string, string) {
	for i := 0; i < len(key); i++ {
		if key[i] == '|' {
			return key[:i], key[i+1:]
		}
	}
	return key, ""
}

func nullableUint32Ptr(value *uint32) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableUint64Ptr(value *uint64) any {
	if value == nil {
		return nil
	}
	return *value
}
