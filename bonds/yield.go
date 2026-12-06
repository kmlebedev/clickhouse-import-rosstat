package bonds

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/clickhouse-import-rosstat/util"
	log "github.com/sirupsen/logrus"
)

const (
	bondYieldImporter = "bond_yield"
	bondYieldTable    = "bond_yield_daily"
	bondYieldInsert   = "INSERT INTO " + bondYieldTable
)

const bondYieldDdl = `CREATE TABLE IF NOT EXISTS %s (
    date Date,
    secid LowCardinality(String),
    isin String,
    board LowCardinality(String),
    short_name String,
    instrument_type LowCardinality(String),
    currency LowCardinality(String),
    coupon_type LowCardinality(String),
    face_value Float64,
    maturity_date Nullable(Date),
    put_date Nullable(Date),
    call_date Nullable(Date),
    yield_date Nullable(Date),
    yield_date_type LowCardinality(String),
    clean_price Nullable(Float64),
    price_source LowCardinality(String),
    price_time Nullable(DateTime('Europe/Moscow')),
    accrued_interest Nullable(Float64),
    dirty_price Nullable(Float64),
    coupon_rate Nullable(Float64),
    current_yield Nullable(Float64),
    ytm Nullable(Float64),
    ytp Nullable(Float64),
    ytc Nullable(Float64),
    ytw Nullable(Float64),
    yield_to_put_or_maturity Nullable(Float64),
    duration Nullable(Float64),
    modified_duration Nullable(Float64),
    cashflow_count UInt32,
    bid Nullable(Float64),
    ask Nullable(Float64),
    spread_bp Nullable(Float64),
    trade_count UInt32,
    last_trade_time Nullable(DateTime('Europe/Moscow')),
    liquidity_status LowCardinality(String),
    risk_flags String,
    risk_level LowCardinality(String),
    calculation_status LowCardinality(String),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (date, secid)`

// bondYieldMigrateCouponType догоняет таблицу, созданную до появления
// coupon_type; AFTER currency держит порядок колонок как в DDL (от него
// зависит порядок Append).
const bondYieldMigrateCouponType = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS coupon_type LowCardinality(String) DEFAULT '' AFTER currency`

const (
	readCashflowMetaQuery = `SELECT secid,
       any(isin) AS isin,
       any(board) AS board,
       any(short_name) AS short_name,
       any(instrument_type) AS instrument_type,
       any(currency) AS currency,
       any(coupon_type) AS coupon_type,
       any(face_value) AS face_value
FROM v_bond_cashflow_calendar
GROUP BY secid`

	readCashflowRowsQuery = `SELECT secid, kind, date, period_start, amount, price
FROM v_bond_cashflow_calendar
ORDER BY secid, date`

	readTransaqSecuritiesQuery = `SELECT seccode, board,
       anyIf(currency, currency != '') AS currency
FROM transaq_securities FINAL
WHERE board IN ('TQCB', 'TQOB')
GROUP BY seccode, board`

	readTransaqTradesQuery = `SELECT sec_code, board,
       argMax(price, time) AS last_price,
       max(time) AS last_time,
       toUInt64(countIf(toDate(time) = toDate(now(), 'Europe/Moscow'))) AS trade_count
FROM transaq_trades FINAL
WHERE board IN ('TQCB', 'TQOB') AND time >= now() - INTERVAL 30 DAY AND price > 0
GROUP BY sec_code, board`

	// transaq_quotes — поток обновлений уровней стакана: buy/Sell — объём на
	// уровне после обновления, <= 0 — уровень снят. Лучшие bid/ask берутся из
	// последнего состояния каждого уровня и только за последний день обновлений
	// бумаги: max/min по всей истории дали бы давно снятые уровни и
	// пересечённый стакан.
	readTransaqQuotesQuery = `SELECT sec_code, board,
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
        WHERE board IN ('TQCB', 'TQOB') AND time >= now() - INTERVAL 30 DAY AND price > 0
        GROUP BY sec_code, board, price
    )
)
WHERE toDate(level_time, 'Europe/Moscow') = toDate(last_time, 'Europe/Moscow')
GROUP BY sec_code, board`

	readTransaqCandlesQuery = `SELECT sec_code,
       argMax(close, date) AS last_close,
       max(date) AS last_time
FROM transaq_candles
WHERE period = 1 AND date >= now() - INTERVAL 30 DAY AND close > 0
GROUP BY sec_code`
)

type bondYield struct{}

func (s *bondYield) Name() string { return bondYieldImporter }

type cashflowMeta struct {
	Isin           string
	Board          string
	ShortName      string
	InstrumentType string
	Currency       string
	CouponType     string
	FaceValue      float64
}

type cashflowUniverse struct {
	Meta map[string]cashflowMeta
	Rows map[string][]cashflowRow
}

type transaqSecurityMeta struct {
	Currency string
}

type transaqTradePrice struct {
	Price      float64
	Time       time.Time
	TradeCount uint32
}

type transaqQuotePrice struct {
	Bid  *float64
	Ask  *float64
	Time time.Time
}

type transaqCandlePrice struct {
	Close float64
	Time  time.Time
}

type bondYieldRow struct {
	Date                 time.Time
	SecID                string
	Isin                 string
	Board                string
	ShortName            string
	InstrumentType       string
	Currency             string
	CouponType           string
	FaceValue            float64
	MaturityDate         time.Time
	PutDate              time.Time
	CallDate             time.Time
	YieldDate            time.Time
	YieldDateType        string
	CleanPrice           *float64
	PriceSource          string
	PriceTime            time.Time
	AccruedInterest      *float64
	DirtyPrice           *float64
	CouponRate           *float64
	CurrentYield         *float64
	YTM                  *float64
	YTP                  *float64
	YTC                  *float64
	YTW                  *float64
	YieldToPutOrMaturity *float64
	Duration             *float64
	ModifiedDuration     *float64
	CashflowCount        uint32
	Bid                  *float64
	Ask                  *float64
	SpreadBP             *float64
	TradeCount           uint32
	LastTradeTime        time.Time
	LiquidityStatus      string
	RiskFlags            string
	RiskLevel            string
	CalculationStatus    string
	UpdatedAt            time.Time
}

func (s *bondYield) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondYieldDdl, bondYieldTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondYieldTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(bondYieldMigrateCouponType, bondYieldTable)); err != nil {
		return 0, fmt.Errorf("%s: add coupon_type: %w", bondYieldTable, err)
	}
	now := time.Now().In(moscowLocation)
	calcDate := dateOnly(now)
	settle := settlementDate(calcDate)

	universe, err := readCashflowUniverse(ctx, conn)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", bondYieldTable, err)
	}
	if len(universe.Meta) == 0 {
		log.Warnf("%s: v_bond_cashflow_calendar пуста — прогнать moex_bond_cashflows; no-op", bondYieldTable)
		return 0, s.publish(ctx, conn)
	}

	securities, err := readTransaqSecurities(ctx, conn)
	if err != nil {
		return 0, err
	}
	trades, err := readTransaqTrades(ctx, conn)
	if err != nil {
		return 0, err
	}
	quotes, err := readTransaqQuotes(ctx, conn)
	if err != nil {
		return 0, err
	}
	candles, err := readTransaqCandles(ctx, conn)
	if err != nil {
		return 0, err
	}
	logTransaqSecInfo(ctx, conn)
	log.Infof("%s: выпусков=%d, transaq securities=%d, trades=%d, quotes=%d, candles=%d",
		bondYieldTable, len(universe.Meta), len(securities), len(trades), len(quotes), len(candles))

	rows := buildBondYieldRows(calcDate, settle, now, universe, securities, trades, quotes, candles)
	if len(rows) > 0 {
		batch, batchErr := conn.PrepareBatch(ctx, bondYieldInsert)
		if batchErr != nil {
			return 0, fmt.Errorf("%s: prepare batch: %w", bondYieldTable, batchErr)
		}
		for _, row := range rows {
			if err = batch.Append(
				row.Date,
				row.SecID,
				row.Isin,
				row.Board,
				row.ShortName,
				row.InstrumentType,
				row.Currency,
				row.CouponType,
				row.FaceValue,
				nullableTime(row.MaturityDate),
				nullableTime(row.PutDate),
				nullableTime(row.CallDate),
				nullableTime(row.YieldDate),
				row.YieldDateType,
				nullableFloatPtr(row.CleanPrice),
				row.PriceSource,
				nullableTime(row.PriceTime),
				nullableFloatPtr(row.AccruedInterest),
				nullableFloatPtr(row.DirtyPrice),
				nullableFloatPtr(row.CouponRate),
				nullableFloatPtr(row.CurrentYield),
				nullableFloatPtr(row.YTM),
				nullableFloatPtr(row.YTP),
				nullableFloatPtr(row.YTC),
				nullableFloatPtr(row.YTW),
				nullableFloatPtr(row.YieldToPutOrMaturity),
				nullableFloatPtr(row.Duration),
				nullableFloatPtr(row.ModifiedDuration),
				row.CashflowCount,
				nullableFloatPtr(row.Bid),
				nullableFloatPtr(row.Ask),
				nullableFloatPtr(row.SpreadBP),
				row.TradeCount,
				nullableTime(row.LastTradeTime),
				row.LiquidityStatus,
				row.RiskFlags,
				row.RiskLevel,
				row.CalculationStatus,
				row.UpdatedAt,
			); err != nil {
				_ = batch.Abort()
				return 0, fmt.Errorf("%s: append %s: %w", bondYieldTable, row.SecID, err)
			}
			count++
		}
		if err = batch.Send(); err != nil {
			return 0, fmt.Errorf("%s: send batch: %w", bondYieldTable, err)
		}
	}

	statuses := make(map[string]int)
	for _, row := range rows {
		statuses[row.CalculationStatus]++
	}
	log.Infof("%s: rows=%d, statuses=%v", bondYieldTable, len(rows), statuses)
	return count, s.publish(ctx, conn)
}

func (s *bondYield) publish(ctx context.Context, conn driver.Conn) error {
	if err := util.UpsertSeriesCatalog(ctx, conn, bondYieldSeriesMeta()); err != nil {
		return fmt.Errorf("%s: series catalog: %w", bondYieldTable, err)
	}
	for _, view := range []util.View{vBondYield, vCorporateFxBondYield, vCorporateFxBondTop} {
		created, err := util.CreateView(ctx, conn, view)
		if err != nil {
			return fmt.Errorf("%s: view %s: %w", bondYieldTable, view.Name, err)
		}
		if !created {
			log.Warnf("%s: view %s пропущена — нет исходной таблицы", bondYieldTable, view.Name)
		}
	}
	return nil
}

func readCashflowUniverse(ctx context.Context, conn driver.Conn) (cashflowUniverse, error) {
	universe := cashflowUniverse{
		Meta: make(map[string]cashflowMeta),
		Rows: make(map[string][]cashflowRow),
	}
	rows, err := conn.Query(ctx, readCashflowMetaQuery)
	if err != nil {
		return universe, fmt.Errorf("read cashflow meta: %w", err)
	}
	for rows.Next() {
		var secid string
		var meta cashflowMeta
		if err = rows.Scan(&secid, &meta.Isin, &meta.Board, &meta.ShortName, &meta.InstrumentType,
			&meta.Currency, &meta.CouponType, &meta.FaceValue); err != nil {
			_ = rows.Close()
			return universe, fmt.Errorf("scan cashflow meta: %w", err)
		}
		universe.Meta[secid] = meta
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		return universe, fmt.Errorf("cashflow meta rows: %w", err)
	}
	_ = rows.Close()

	cashflows, err := conn.Query(ctx, readCashflowRowsQuery)
	if err != nil {
		return universe, fmt.Errorf("read cashflow rows: %w", err)
	}
	defer func() { _ = cashflows.Close() }()
	for cashflows.Next() {
		var secid, kind string
		var cashflowDate time.Time
		var periodStart *time.Time
		var amount, price *float64
		if err = cashflows.Scan(&secid, &kind, &cashflowDate, &periodStart, &amount, &price); err != nil {
			return universe, fmt.Errorf("scan cashflow row: %w", err)
		}
		row := cashflowRow{
			SecID:        secid,
			Kind:         kind,
			CashflowDate: cashflowDate,
			Amount:       amount,
			Price:        price,
		}
		if periodStart != nil {
			row.PeriodStart = *periodStart
		}
		universe.Rows[secid] = append(universe.Rows[secid], row)
	}
	if err = cashflows.Err(); err != nil {
		return universe, fmt.Errorf("cashflow rows: %w", err)
	}
	return universe, nil
}

func transaqTableExists(ctx context.Context, conn driver.Conn, table string) (bool, error) {
	var count uint64
	if err := conn.QueryRow(ctx,
		"SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = ?", table).Scan(&count); err != nil {
		return false, fmt.Errorf("%s: check table %s: %w", bondYieldTable, table, err)
	}
	return count > 0, nil
}

func logTransaqSecInfo(ctx context.Context, conn driver.Conn) {
	var count uint64
	if err := conn.QueryRow(ctx, "SELECT count() FROM transaq_securities_info FINAL").Scan(&count); err != nil {
		log.Warnf("%s: transaq_securities_info недоступна: %v", bondYieldTable, err)
		return
	}
	// Справочно: таблица даёт только следующий купон и погашение, без
	// амортизации/оферт, а её accruedint в native-пути нулевой. НКД и график
	// берутся из MOEX, поэтому sec_info не участвует в расчёте.
	log.Infof("%s: transaq_securities_info rows=%d (справочно; НКД и график — из MOEX bondization)",
		bondYieldTable, count)
}

func readTransaqSecurities(ctx context.Context, conn driver.Conn) (map[string]transaqSecurityMeta, error) {
	result := make(map[string]transaqSecurityMeta)
	exists, err := transaqTableExists(ctx, conn, "transaq_securities")
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: transaq_securities нет — валюта берётся из MOEX FACEUNIT", bondYieldTable)
		return result, nil
	}
	rows, err := conn.Query(ctx, readTransaqSecuritiesQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_securities: %w", bondYieldTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode, board, currency string
		if err = rows.Scan(&seccode, &board, &currency); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_securities: %w", bondYieldTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" {
			continue
		}
		result[code+"|"+board] = transaqSecurityMeta{Currency: transaqCurrency(currency)}
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_securities rows: %w", bondYieldTable, err)
	}
	return result, nil
}

func readTransaqTrades(ctx context.Context, conn driver.Conn) (map[string]transaqTradePrice, error) {
	result := make(map[string]transaqTradePrice)
	exists, err := transaqTableExists(ctx, conn, "transaq_trades")
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: transaq_trades нет — цена из котировок/свечей", bondYieldTable)
		return result, nil
	}
	rows, err := conn.Query(ctx, readTransaqTradesQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_trades: %w", bondYieldTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode, board string
		var price float64
		var lastTime time.Time
		var tradeCount uint64
		if err = rows.Scan(&seccode, &board, &price, &lastTime, &tradeCount); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_trades: %w", bondYieldTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" || price <= 0 {
			continue
		}
		result[code+"|"+board] = transaqTradePrice{Price: price, Time: lastTime, TradeCount: uint32(tradeCount)}
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_trades rows: %w", bondYieldTable, err)
	}
	return result, nil
}

func readTransaqQuotes(ctx context.Context, conn driver.Conn) (map[string]transaqQuotePrice, error) {
	result := make(map[string]transaqQuotePrice)
	exists, err := transaqTableExists(ctx, conn, "transaq_quotes")
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: transaq_quotes нет — цена из сделок/свечей", bondYieldTable)
		return result, nil
	}
	rows, err := conn.Query(ctx, readTransaqQuotesQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_quotes: %w", bondYieldTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode, board string
		var bid, ask float64
		var quoteTime time.Time
		if err = rows.Scan(&seccode, &board, &bid, &ask, &quoteTime); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_quotes: %w", bondYieldTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" {
			continue
		}
		quote := transaqQuotePrice{Time: quoteTime}
		if bid > 0 {
			quote.Bid = &bid
		}
		if ask > 0 {
			quote.Ask = &ask
		}
		result[code+"|"+board] = quote
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_quotes rows: %w", bondYieldTable, err)
	}
	return result, nil
}

func readTransaqCandles(ctx context.Context, conn driver.Conn) (map[string]transaqCandlePrice, error) {
	result := make(map[string]transaqCandlePrice)
	exists, err := transaqTableExists(ctx, conn, "transaq_candles")
	if err != nil {
		return nil, err
	}
	if !exists {
		log.Warnf("%s: transaq_candles нет — бумаги без сделок/котировок получат no_price", bondYieldTable)
		return result, nil
	}
	rows, err := conn.Query(ctx, readTransaqCandlesQuery)
	if err != nil {
		return nil, fmt.Errorf("%s: read transaq_candles: %w", bondYieldTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var seccode string
		var closePrice float64
		var lastTime time.Time
		if err = rows.Scan(&seccode, &closePrice, &lastTime); err != nil {
			return nil, fmt.Errorf("%s: scan transaq_candles: %w", bondYieldTable, err)
		}
		code := cleanFixedString(seccode)
		if code == "" || closePrice <= 0 {
			continue
		}
		result[code] = transaqCandlePrice{Close: closePrice, Time: lastTime}
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: transaq_candles rows: %w", bondYieldTable, err)
	}
	return result, nil
}

// buildBondYieldRows считает доходность на дату расчётов settle (T+1), а
// строку пишет датой расчёта calcDate.
func buildBondYieldRows(calcDate, settle, updatedAt time.Time, universe cashflowUniverse,
	securities map[string]transaqSecurityMeta, trades map[string]transaqTradePrice,
	quotes map[string]transaqQuotePrice, candles map[string]transaqCandlePrice) []bondYieldRow {
	secids := make([]string, 0, len(universe.Meta))
	for secid := range universe.Meta {
		secids = append(secids, secid)
	}
	sort.Strings(secids)

	rows := make([]bondYieldRow, 0, len(secids))
	for _, secid := range secids {
		meta := universe.Meta[secid]
		cashflows := universe.Rows[secid]
		if len(cashflows) == 0 {
			continue
		}
		if meta.Board != boardTQCB && meta.Board != boardTQOB {
			continue
		}
		if meta.InstrumentType == "" {
			if meta.Board == boardTQOB {
				meta.InstrumentType = "ofz_bond"
			} else {
				meta.InstrumentType = "corporate_bond"
			}
		}
		currency := normalizeCurrency(meta.Currency)
		if security, ok := securities[secid+"|"+meta.Board]; ok && security.Currency != "" {
			currency = security.Currency
		}
		maturity := maturityDate(cashflows)
		putDate, _, _ := firstFutureOffer(cashflows, settle, "put")
		callDate, _, _ := firstFutureOffer(cashflows, settle, "call")
		price, trade := selectBondPrice(secid, meta.Board, trades, quotes, candles)

		result := computeBondYield(settle, bondYieldMeta{
			SecID:          secid,
			Isin:           meta.Isin,
			Board:          meta.Board,
			ShortName:      meta.ShortName,
			InstrumentType: meta.InstrumentType,
			Currency:       currency,
			FaceValue:      meta.FaceValue,
			Maturity:       maturity,
			CalcDate:       calcDate,
			CouponType:     meta.CouponType,
		}, cashflows, price)

		row := bondYieldRow{
			Date:                 calcDate,
			SecID:                secid,
			Isin:                 meta.Isin,
			Board:                meta.Board,
			ShortName:            meta.ShortName,
			InstrumentType:       meta.InstrumentType,
			Currency:             currency,
			CouponType:           meta.CouponType,
			FaceValue:            meta.FaceValue,
			MaturityDate:         maturity,
			PutDate:              putDate,
			CallDate:             callDate,
			YieldDate:            result.YieldDate,
			YieldDateType:        result.YieldDateType,
			CleanPrice:           result.CleanPrice,
			PriceSource:          price.Source,
			PriceTime:            price.Time,
			AccruedInterest:      result.AccruedInterest,
			DirtyPrice:           result.DirtyPrice,
			CouponRate:           result.CouponRate,
			CurrentYield:         result.CurrentYield,
			YTM:                  result.YTM,
			YTP:                  result.YTP,
			YTC:                  result.YTC,
			YTW:                  result.YTW,
			YieldToPutOrMaturity: result.YieldToPutOrMaturity,
			Duration:             result.Duration,
			ModifiedDuration:     result.ModifiedDuration,
			CashflowCount:        uint32(result.CashflowCount),
			Bid:                  price.Bid,
			Ask:                  price.Ask,
			SpreadBP:             result.SpreadBP,
			LiquidityStatus:      result.LiquidityStatus,
			RiskFlags:            strings.Join(result.RiskFlags, ","),
			RiskLevel:            result.RiskLevel,
			CalculationStatus:    result.CalculationStatus,
			UpdatedAt:            updatedAt,
		}
		if !trade.Time.IsZero() {
			row.TradeCount = trade.TradeCount
			row.LastTradeTime = trade.Time
		}
		rows = append(rows, row)
	}
	return rows
}

func selectBondPrice(secid, board string, trades map[string]transaqTradePrice,
	quotes map[string]transaqQuotePrice, candles map[string]transaqCandlePrice) (bondPrice, transaqTradePrice) {
	key := secid + "|" + board
	if trade, ok := trades[key]; ok && trade.Price > 0 {
		price := trade.Price
		return bondPrice{
			Clean:      &price,
			Source:     priceSourceTrade,
			TradeCount: trade.TradeCount,
			Time:       trade.Time,
		}, trade
	}
	// Пересечённый стакан (bid >= ask) — артефакт потерянных обновлений
	// уровней, а не цена: такая котировка пропускается.
	if quote, ok := quotes[key]; ok && !(quote.Bid != nil && quote.Ask != nil && *quote.Bid >= *quote.Ask) {
		var price float64
		switch {
		case quote.Bid != nil && quote.Ask != nil:
			price = (*quote.Bid + *quote.Ask) / 2
		case quote.Bid != nil:
			price = *quote.Bid
		case quote.Ask != nil:
			price = *quote.Ask
		}
		if price > 0 {
			return bondPrice{
				Clean:  &price,
				Bid:    quote.Bid,
				Ask:    quote.Ask,
				Source: priceSourceQuote,
				Time:   quote.Time,
			}, transaqTradePrice{}
		}
	}
	if candle, ok := candles[secid]; ok && candle.Close > 0 {
		price := candle.Close
		return bondPrice{Clean: &price, Source: priceSourceCandle, Time: candle.Time}, transaqTradePrice{}
	}
	return bondPrice{}, transaqTradePrice{}
}

func maturityDate(rows []cashflowRow) time.Time {
	var maturity time.Time
	for _, row := range rows {
		if row.Kind != "maturity" {
			continue
		}
		date := dateOnly(row.CashflowDate)
		if date.After(maturity) {
			maturity = date
		}
	}
	return maturity
}

// transaqCurrency нормализует валюту номинала из transaq_securities.currency.
// currencyid не используется: это валюта расчётов режима, у FX-бумаг она
// приходит как RUB и не отличает валютный выпуск от рублёвого.
func transaqCurrency(value string) string {
	normalized := normalizeCurrency(strings.ToUpper(strings.TrimSpace(value)))
	if normalized == "RUR" {
		normalized = "RUB"
	}
	if len(normalized) != 3 {
		return ""
	}
	for _, r := range normalized {
		if r < 'A' || r > 'Z' {
			return ""
		}
	}
	return normalized
}

func cleanFixedString(value string) string {
	return strings.TrimRight(strings.ReplaceAll(value, "\x00", ""), " ")
}
