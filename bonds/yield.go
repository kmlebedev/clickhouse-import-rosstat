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
    settle_date Date,
    lot_size Nullable(UInt32),
    buy_price Nullable(Float64),
    buy_price_source LowCardinality(String),
    buy_ytm Nullable(Float64),
    buy_ytp Nullable(Float64),
    buy_ytc Nullable(Float64),
    buy_ytw Nullable(Float64),
    buy_yield_to_put_or_maturity Nullable(Float64),
    buy_duration Nullable(Float64),
    buy_modified_duration Nullable(Float64),
    next_coupon_date Nullable(Date),
    days_to_next_coupon Nullable(Int32),
    coupon_due_1d Nullable(Float64),
    coupon_due_7d Nullable(Float64),
    coupon_due_30d Nullable(Float64),
    principal_due_1d Nullable(Float64),
    principal_due_7d Nullable(Float64),
    principal_due_30d Nullable(Float64),
    fits_horizon_1d UInt8,
    fits_horizon_7d UInt8,
    fits_horizon_30d UInt8,
    avg_daily_turnover_7d Nullable(Float64),
    updated_at DateTime('Europe/Moscow')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (date, secid)`

// bondYieldMigrateCouponType догоняет таблицу, созданную до появления
// coupon_type; AFTER currency держит порядок колонок как в DDL (от него
// зависит порядок Append).
const bondYieldMigrateCouponType = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS coupon_type LowCardinality(String) DEFAULT '' AFTER currency`

// bondYieldMigrateColumns догоняет таблицу, созданную до 1.12; порядок AFTER
// сохраняет порядок колонок DDL и порядок Append.
var bondYieldMigrateColumns = []string{
	"ADD COLUMN IF NOT EXISTS settle_date Date DEFAULT toDate(0) AFTER calculation_status",
	"ADD COLUMN IF NOT EXISTS lot_size Nullable(UInt32) AFTER settle_date",
	"ADD COLUMN IF NOT EXISTS buy_price Nullable(Float64) AFTER lot_size",
	"ADD COLUMN IF NOT EXISTS buy_price_source LowCardinality(String) DEFAULT '' AFTER buy_price",
	"ADD COLUMN IF NOT EXISTS buy_ytm Nullable(Float64) AFTER buy_price_source",
	"ADD COLUMN IF NOT EXISTS buy_ytp Nullable(Float64) AFTER buy_ytm",
	"ADD COLUMN IF NOT EXISTS buy_ytc Nullable(Float64) AFTER buy_ytp",
	"ADD COLUMN IF NOT EXISTS buy_ytw Nullable(Float64) AFTER buy_ytc",
	"ADD COLUMN IF NOT EXISTS buy_yield_to_put_or_maturity Nullable(Float64) AFTER buy_ytw",
	"ADD COLUMN IF NOT EXISTS buy_duration Nullable(Float64) AFTER buy_yield_to_put_or_maturity",
	"ADD COLUMN IF NOT EXISTS buy_modified_duration Nullable(Float64) AFTER buy_duration",
	"ADD COLUMN IF NOT EXISTS next_coupon_date Nullable(Date) AFTER buy_modified_duration",
	"ADD COLUMN IF NOT EXISTS days_to_next_coupon Nullable(Int32) AFTER next_coupon_date",
	"ADD COLUMN IF NOT EXISTS coupon_due_1d Nullable(Float64) AFTER days_to_next_coupon",
	"ADD COLUMN IF NOT EXISTS coupon_due_7d Nullable(Float64) AFTER coupon_due_1d",
	"ADD COLUMN IF NOT EXISTS coupon_due_30d Nullable(Float64) AFTER coupon_due_7d",
	"ADD COLUMN IF NOT EXISTS principal_due_1d Nullable(Float64) AFTER coupon_due_30d",
	"ADD COLUMN IF NOT EXISTS principal_due_7d Nullable(Float64) AFTER principal_due_1d",
	"ADD COLUMN IF NOT EXISTS principal_due_30d Nullable(Float64) AFTER principal_due_7d",
	"ADD COLUMN IF NOT EXISTS fits_horizon_1d UInt8 DEFAULT 0 AFTER principal_due_30d",
	"ADD COLUMN IF NOT EXISTS fits_horizon_7d UInt8 DEFAULT 0 AFTER fits_horizon_1d",
	"ADD COLUMN IF NOT EXISTS fits_horizon_30d UInt8 DEFAULT 0 AFTER fits_horizon_7d",
	"ADD COLUMN IF NOT EXISTS avg_daily_turnover_7d Nullable(Float64) AFTER fits_horizon_30d",
}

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
	Date                    time.Time
	SecID                   string
	Isin                    string
	Board                   string
	ShortName               string
	InstrumentType          string
	Currency                string
	CouponType              string
	FaceValue               float64
	MaturityDate            time.Time
	PutDate                 time.Time
	CallDate                time.Time
	YieldDate               time.Time
	YieldDateType           string
	CleanPrice              *float64
	PriceSource             string
	PriceTime               time.Time
	AccruedInterest         *float64
	DirtyPrice              *float64
	CouponRate              *float64
	CurrentYield            *float64
	YTM                     *float64
	YTP                     *float64
	YTC                     *float64
	YTW                     *float64
	YieldToPutOrMaturity    *float64
	Duration                *float64
	ModifiedDuration        *float64
	CashflowCount           uint32
	Bid                     *float64
	Ask                     *float64
	SpreadBP                *float64
	TradeCount              uint32
	LastTradeTime           time.Time
	LiquidityStatus         string
	RiskFlags               string
	RiskLevel               string
	CalculationStatus       string
	SettleDate              time.Time
	LotSize                 *uint32
	BuyPrice                *float64
	BuyPriceSource          string
	BuyYTM                  *float64
	BuyYTP                  *float64
	BuyYTC                  *float64
	BuyYTW                  *float64
	BuyYieldToPutOrMaturity *float64
	BuyDuration             *float64
	BuyModifiedDuration     *float64
	NextCouponDate          time.Time
	DaysToNextCoupon        *int32
	CouponDue1d             *float64
	CouponDue7d             *float64
	CouponDue30d            *float64
	PrincipalDue1d          *float64
	PrincipalDue7d          *float64
	PrincipalDue30d         *float64
	FitsHorizon1d           uint8
	FitsHorizon7d           uint8
	FitsHorizon30d          uint8
	AvgDailyTurnover7d      *float64
	UpdatedAt               time.Time
}

func (s *bondYield) Import(ctx context.Context, conn driver.Conn) (count int64, err error) {
	if err = conn.Exec(ctx, fmt.Sprintf(bondYieldDdl, bondYieldTable)); err != nil {
		return 0, fmt.Errorf("%s: create table: %w", bondYieldTable, err)
	}
	if err = conn.Exec(ctx, fmt.Sprintf(bondYieldMigrateCouponType, bondYieldTable)); err != nil {
		return 0, fmt.Errorf("%s: add coupon_type: %w", bondYieldTable, err)
	}
	for _, migration := range bondYieldMigrateColumns {
		if err = conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s %s", bondYieldTable, migration)); err != nil {
			return 0, fmt.Errorf("%s: migrate %s: %w", bondYieldTable, migration, err)
		}
	}
	var universeRows uint64
	if err = conn.QueryRow(ctx, "SELECT count() FROM v_bond_cashflow_calendar").Scan(&universeRows); err != nil {
		return 0, fmt.Errorf("%s: count cashflow calendar: %w", bondYieldTable, err)
	}
	if universeRows == 0 {
		log.Warnf("%s: v_bond_cashflow_calendar пуста — прогнать moex_bond_cashflows; no-op", bondYieldTable)
		return 0, s.publish(ctx, conn)
	}

	now := time.Now().In(moscowLocation)
	calcDate := dateOnly(now)
	hasSec, err := transaqTableExists(ctx, conn, "transaq_securities")
	if err != nil {
		return 0, err
	}
	hasCandles, err := transaqTableExists(ctx, conn, "transaq_candles")
	if err != nil {
		return 0, err
	}
	hasProjection, err := transaqTableExists(ctx, conn, bondCouponProjectionTable)
	if err != nil {
		return 0, err
	}
	if hasCandles {
		period := bondDailyCandlePeriod()
		var total, matched uint64
		if err = conn.QueryRow(ctx, "SELECT count(), countIf(period = ?) FROM transaq_candles", period).Scan(&total, &matched); err != nil {
			return 0, fmt.Errorf("%s: check transaq_candles period %d: %w", bondYieldTable, period, err)
		}
		if total > 0 && matched == 0 {
			return 0, fmt.Errorf("%s: transaq_candles непуст, но нет строк period=%d (дневной вид 86400); проверьте BOND_DAILY_CANDLE_PERIOD и экспортёр", bondYieldTable, period)
		}
		if matched > 0 {
			var latest time.Time
			if err = conn.QueryRow(ctx, "SELECT max(date) FROM transaq_candles WHERE period = ?", period).Scan(&latest); err != nil {
				return 0, fmt.Errorf("%s: check transaq_candles max date: %w", bondYieldTable, err)
			}
			if dateOnly(latest).Before(calcDate.AddDate(0, 0, -7)) {
				log.Warnf("%s: последняя дневная свеча transaq_candles period=%d старше 7 дней (%s) — проверьте экспортёр", bondYieldTable, period, dateOnly(latest).Format("2006-01-02"))
			}
		}
	}
	query := bondYieldCalcQuery(calcDate, hasSec, hasCandles, hasProjection)
	rows, err := conn.Query(ctx, query)
	if err != nil {
		return 0, fmt.Errorf("%s: sql calc: %w", bondYieldTable, err)
	}
	batch, batchErr := conn.PrepareBatch(ctx, bondYieldInsert)
	if batchErr != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("%s: prepare batch: %w", bondYieldTable, batchErr)
	}
	statuses := make(map[string]int)
	for rows.Next() {
		row, scanErr := scanBondYieldSQLRow(rows)
		if scanErr != nil {
			_ = rows.Close()
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: scan sql row: %w", bondYieldTable, scanErr)
		}
		if err = batch.Append(
			row.Date, row.SecID, row.Isin, row.Board, row.ShortName, row.InstrumentType,
			row.Currency, row.CouponType, row.FaceValue,
			nullableTime(row.MaturityDate), nullableTime(row.PutDate), nullableTime(row.CallDate),
			nullableTime(row.YieldDate), row.YieldDateType, nullableFloatPtr(row.CleanPrice),
			row.PriceSource, nullableTime(row.PriceTime), nullableFloatPtr(row.AccruedInterest),
			nullableFloatPtr(row.DirtyPrice), nullableFloatPtr(row.CouponRate), nullableFloatPtr(row.CurrentYield),
			nullableFloatPtr(row.YTM), nullableFloatPtr(row.YTP), nullableFloatPtr(row.YTC), nullableFloatPtr(row.YTW),
			nullableFloatPtr(row.YieldToPutOrMaturity), nullableFloatPtr(row.Duration), nullableFloatPtr(row.ModifiedDuration),
			row.CashflowCount, nullableFloatPtr(row.Bid), nullableFloatPtr(row.Ask), nullableFloatPtr(row.SpreadBP),
			row.TradeCount, nullableTime(row.LastTradeTime), row.LiquidityStatus, row.RiskFlags, row.RiskLevel,
			row.CalculationStatus, row.SettleDate, nullableUint32Ptr(row.LotSize), nullableFloatPtr(row.BuyPrice),
			row.BuyPriceSource, nullableFloatPtr(row.BuyYTM), nullableFloatPtr(row.BuyYTP), nullableFloatPtr(row.BuyYTC),
			nullableFloatPtr(row.BuyYTW), nullableFloatPtr(row.BuyYieldToPutOrMaturity), nullableFloatPtr(row.BuyDuration),
			nullableFloatPtr(row.BuyModifiedDuration), nullableTime(row.NextCouponDate), nullableInt32Ptr(row.DaysToNextCoupon),
			nullableFloatPtr(row.CouponDue1d), nullableFloatPtr(row.CouponDue7d), nullableFloatPtr(row.CouponDue30d),
			nullableFloatPtr(row.PrincipalDue1d), nullableFloatPtr(row.PrincipalDue7d), nullableFloatPtr(row.PrincipalDue30d),
			row.FitsHorizon1d, row.FitsHorizon7d, row.FitsHorizon30d,
			nullableFloatPtr(row.AvgDailyTurnover7d), row.UpdatedAt,
		); err != nil {
			_ = rows.Close()
			_ = batch.Abort()
			return 0, fmt.Errorf("%s: append %s: %w", bondYieldTable, row.SecID, err)
		}
		count++
		statuses[row.CalculationStatus]++
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		_ = batch.Abort()
		return 0, fmt.Errorf("%s: sql rows: %w", bondYieldTable, err)
	}
	_ = rows.Close()
	if err = batch.Send(); err != nil {
		return 0, fmt.Errorf("%s: send batch: %w", bondYieldTable, err)
	}
	logTransaqSecInfo(ctx, conn)
	log.Infof("%s: rows=%d, statuses=%v", bondYieldTable, count, statuses)
	return count, s.publish(ctx, conn)
}

func nullableInt32Ptr(value *int32) any {
	if value == nil {
		return nil
	}
	return *value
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

// buildBondYieldRows — замороженный Go-оракул для parity-тестов; прод-путь
// (Import) строит строки SQL-запросом bonds/yield_sql.go.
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
