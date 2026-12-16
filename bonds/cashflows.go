// Package bonds — выпуск-уровневые данные MOEX по облигациям: официальный календарь
// купонов/амортизации/оферт и (следующим пунктом) фактическая доходность.
package bonds

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/kmlebedev/clickhouse-import-rosstat/util"
)

const (
	moexBondBaseURL = "https://iss.moex.com"
	boardTQCB       = "TQCB"
	boardTQOB       = "TQOB"
	cashflowSource  = "moex_iss_bondization"
	// cashflowParserVersion входит в issueHash: изменение классификации
	// купонов/оферт должно перезапросить график, а не ждать scheduleMaxAge.
	// "3": bondization запрашивается с limit=unlimited — без него ISS отдаёт
	// не больше 20 строк на блок и обрезает хвост купонов/амортизаций.
	// "4": в строки пишется coupon_type.
	// "5": в строки пишется list_level (LISTLEVEL снимка доски).
	// "6": в строки пишутся bond_type и bond_subtype (BONDTYPE/BONDSUBTYPE снимка доски).
	// "7": в строки пишутся coupon_details и coupon_percent снимка доски.
	cashflowParserVersion = "7"

	couponTypeFixed    = "fixed"
	couponTypeFloating = "floating"
	couponTypeIndexed  = "indexed"
	dateLayout         = "2006-01-02"
)

var moexBondBaseURLVar = moexBondBaseURL

type issBlock struct {
	Columns []string `json:"columns"`
	Data    [][]any  `json:"data"`
}

type boardSecurity struct {
	SecID          string
	Isin           string
	Board          string
	ListLevel      string
	ShortName      string
	SecName        string
	InstrumentType string
	Currency       string
	FaceValue      float64
	Sectype        string
	Status         string
	Maturity       time.Time
	CouponDetails  string
	CouponPercent  *float64
	BondType       string
	CouponType     string
	BondSubtype    string
	OfferDate      time.Time
	PutOptionDate  time.Time
	CallOptionDate time.Time
	BuybackDate    time.Time
	IssueHash      string
}

type scheduleState struct {
	Hash      string
	UpdatedAt time.Time
}

type cashflowRow struct {
	SecID          string
	Isin           string
	Board          string
	ListLevel      string
	ShortName      string
	SecName        string
	InstrumentType string
	Currency       string
	CouponType     string
	BondType       string
	BondSubtype    string
	CouponDetails  string
	CouponPercent  *float64
	FaceValue      float64
	Kind           string
	CashflowDate   time.Time
	PeriodStart    time.Time
	Amount         *float64
	AmountRub      *float64
	Price          *float64
	OfferType      string
	IssueHash      string
	Source         string
	UpdatedAt      time.Time
}

func normalizeCurrency(faceUnit string) string {
	unit := strings.TrimSpace(faceUnit)
	if unit == "SUR" {
		return "RUB"
	}
	return unit
}

// classifyCouponType сводит BONDTYPE и COUPON_DETAILS снимка MOEX к типу
// купона: floating — купон привязан к ставке (ключевая, RUONIA, ИПЦ),
// indexed — линкер с индексируемым номиналом, fixed — фиксированный купон
// (в том числе с ещё не объявленными суммами), "" — MOEX тип не указал.
// Для floating и indexed будущие суммы в bondization — проекция MOEX по
// текущему значению, а не известный поток.
func classifyCouponType(bondType, couponDetails string) string {
	bt := strings.ToLower(bondType)
	cd := strings.ToLower(couponDetails)
	switch {
	case strings.Contains(bt, "линкер") || strings.Contains(bt, "индексируемым номиналом"):
		return couponTypeIndexed
	case strings.Contains(bt, "плавающ"):
		return couponTypeFloating
	case strings.HasPrefix(cd, "фиксированн"):
		return couponTypeFixed
	case strings.Contains(cd, "ставк") || strings.Contains(cd, "ruonia") ||
		strings.Contains(cd, "ипц") || strings.Contains(cd, "индекс"):
		return couponTypeFloating
	case strings.Contains(bt, "фиксированн"):
		return couponTypeFixed
	}
	return ""
}

func parseBoardSecurities(block issBlock, board string, today time.Time) ([]boardSecurity, error) {
	idx := columnIndexes(block.Columns)
	required := []string{"SECID", "SHORTNAME", "MATDATE", "STATUS", "FACEUNIT", "SECTYPE"}
	for _, name := range required {
		if idxOf(idx, name) < 0 {
			return nil, fmt.Errorf("board %s: no column %s in %v", board, name, block.Columns)
		}
	}
	faceIdx := idxOf(idx, "FACEVALUE")
	if faceIdx < 0 {
		faceIdx = idxOf(idx, "FACEVALUEONSETTLEDATE")
	}
	if faceIdx < 0 {
		return nil, fmt.Errorf("board %s: no face value column", board)
	}
	today = dateOnly(today)
	result := make([]boardSecurity, 0, len(block.Data))
	for _, row := range block.Data {
		status := cellString(row, idxOf(idx, "STATUS"))
		if status != "A" {
			continue
		}
		secid := strings.TrimSpace(cellString(row, idxOf(idx, "SECID")))
		if !validBondSecid(secid) {
			continue
		}
		maturity, ok := cellDate(row, idxOf(idx, "MATDATE"))
		if ok && maturity.Before(today) {
			continue
		}
		subtype := strings.TrimSpace(cellString(row, idxOf(idx, "BONDSUBTYPE")))
		if !ok || maturity.IsZero() {
			if !isPerpetualSubtype(subtype) {
				continue
			}
		}
		sectype := cellString(row, idxOf(idx, "SECTYPE"))
		if board == boardTQCB && sectype == "3" {
			continue
		}
		faceValue := cellFloat(row, faceIdx)
		if faceValue <= 0 {
			faceValue = cellFloat(row, idxOf(idx, "FACEVALUEONSETTLEDATE"))
		}
		instrumentType := "corporate_bond"
		if board == boardTQOB {
			instrumentType = "ofz_bond"
		}
		result = append(result, boardSecurity{
			SecID:          secid,
			Isin:           strings.TrimSpace(cellString(row, idxOf(idx, "ISIN"))),
			Board:          board,
			ListLevel:      strings.TrimSpace(cellString(row, idxOf(idx, "LISTLEVEL"))),
			ShortName:      strings.TrimSpace(cellString(row, idxOf(idx, "SHORTNAME"))),
			SecName:        strings.TrimSpace(cellString(row, idxOf(idx, "SECNAME"))),
			InstrumentType: instrumentType,
			Currency:       normalizeCurrency(cellString(row, idxOf(idx, "FACEUNIT"))),
			FaceValue:      faceValue,
			Sectype:        sectype,
			Status:         status,
			Maturity:       maturity,
			CouponDetails:  strings.TrimSpace(cellString(row, idxOf(idx, "COUPON_DETAILS"))),
			CouponPercent:  cellFloatPtr(row, idxOf(idx, "COUPONPERCENT")),
			BondType:       strings.TrimSpace(cellString(row, idxOf(idx, "BONDTYPE"))),
			CouponType: classifyCouponType(cellString(row, idxOf(idx, "BONDTYPE")),
				cellString(row, idxOf(idx, "COUPON_DETAILS"))),
			BondSubtype:    subtype,
			OfferDate:      cellDateOrZero(row, idxOf(idx, "OFFERDATE")),
			PutOptionDate:  cellDateOrZero(row, idxOf(idx, "PUTOPTIONDATE")),
			CallOptionDate: cellDateOrZero(row, idxOf(idx, "CALLOPTIONDATE")),
			BuybackDate:    cellDateOrZero(row, idxOf(idx, "BUYBACKDATE")),
		})
	}
	for i := range result {
		result[i].IssueHash = issueHash(result[i])
	}
	return result, nil
}

func parseBondization(sec boardSecurity, blocks map[string]issBlock, hash string, updatedAt time.Time) ([]cashflowRow, error) {
	coupons, ok := blocks["coupons"]
	if !ok {
		return nil, fmt.Errorf("%s: no coupons block", sec.SecID)
	}
	amortizations, ok := blocks["amortizations"]
	if !ok {
		return nil, fmt.Errorf("%s: no amortizations block", sec.SecID)
	}
	offers := blocks["offers"]

	rows := make([]cashflowRow, 0, len(coupons.Data)+len(amortizations.Data)+len(offers.Data))
	couponIdx := columnIndexes(coupons.Columns)
	couponDate := idxOf(couponIdx, "COUPONDATE")
	couponValue := idxOf(couponIdx, "VALUE")
	couponValueRub := idxOf(couponIdx, "VALUE_RUB")
	if couponDate < 0 || couponValue < 0 {
		return nil, fmt.Errorf("%s: coupons: no coupondate/value columns", sec.SecID)
	}
	for _, row := range coupons.Data {
		d, ok := cellDate(row, couponDate)
		if !ok || d.IsZero() {
			continue
		}
		rows = append(rows, cashflowRow{
			SecID: sec.SecID, Isin: sec.Isin, Board: sec.Board, ListLevel: sec.ListLevel, ShortName: sec.ShortName,
			SecName: sec.SecName, InstrumentType: sec.InstrumentType, Currency: sec.Currency,
			CouponType: sec.CouponType, BondType: sec.BondType, BondSubtype: sec.BondSubtype,
			CouponDetails: sec.CouponDetails, CouponPercent: sec.CouponPercent,
			FaceValue: sec.FaceValue, Kind: "coupon", CashflowDate: d,
			PeriodStart: cellDateOrZero(row, idxOf(couponIdx, "STARTDATE")),
			Amount:      cellFloatPtr(row, couponValue), AmountRub: cellFloatPtr(row, couponValueRub),
			IssueHash: hash, Source: cashflowSource, UpdatedAt: updatedAt,
		})
	}

	amortIdx := columnIndexes(amortizations.Columns)
	amortDate := idxOf(amortIdx, "AMORTDATE")
	amortValue := idxOf(amortIdx, "VALUE")
	amortValueRub := idxOf(amortIdx, "VALUE_RUB")
	if amortDate < 0 || amortValue < 0 {
		return nil, fmt.Errorf("%s: amortizations: no amortdate/value columns", sec.SecID)
	}
	for _, row := range amortizations.Data {
		d, ok := cellDate(row, amortDate)
		if !ok || d.IsZero() {
			continue
		}
		kind := "amortization"
		if strings.EqualFold(cellString(row, idxOf(amortIdx, "DATA_SOURCE")), "maturity") ||
			(!sec.Maturity.IsZero() && d.Equal(sec.Maturity)) {
			kind = "maturity"
		}
		rows = append(rows, cashflowRow{
			SecID: sec.SecID, Isin: sec.Isin, Board: sec.Board, ListLevel: sec.ListLevel, ShortName: sec.ShortName,
			SecName: sec.SecName, InstrumentType: sec.InstrumentType, Currency: sec.Currency,
			CouponType: sec.CouponType, BondType: sec.BondType, BondSubtype: sec.BondSubtype,
			CouponDetails: sec.CouponDetails, CouponPercent: sec.CouponPercent,
			FaceValue: sec.FaceValue, Kind: kind, CashflowDate: d,
			Amount: cellFloatPtr(row, amortValue), AmountRub: cellFloatPtr(row, amortValueRub),
			IssueHash: hash, Source: cashflowSource, UpdatedAt: updatedAt,
		})
	}

	offerIdx := columnIndexes(offers.Columns)
	offerDate := idxOf(offerIdx, "OFFERDATE")
	offerPrice := idxOf(offerIdx, "PRICE")
	offerType := idxOf(offerIdx, "OFFERTYPE")
	if offerDate >= 0 {
		for _, row := range offers.Data {
			d, ok := cellDate(row, offerDate)
			if !ok || d.IsZero() {
				continue
			}
			typ := strings.TrimSpace(cellString(row, offerType))
			kind := "offer"
			lower := strings.ToLower(typ)
			switch {
			case strings.Contains(lower, "call"):
				kind = "call"
			case strings.Contains(lower, "put"):
				kind = "put"
			case !sec.PutOptionDate.IsZero() && dateOnly(sec.PutOptionDate).Equal(dateOnly(d)):
				// Живой MOEX отдаёт OFFERTYPE = "Оферта" без put/call в тексте;
				// тип восстанавливается по датам опционов из снимка доски.
				kind = "put"
			case !sec.CallOptionDate.IsZero() && dateOnly(sec.CallOptionDate).Equal(dateOnly(d)):
				kind = "call"
			}
			rows = append(rows, cashflowRow{
				SecID: sec.SecID, Isin: sec.Isin, Board: sec.Board, ListLevel: sec.ListLevel, ShortName: sec.ShortName,
				SecName: sec.SecName, InstrumentType: sec.InstrumentType, Currency: sec.Currency,
				CouponType: sec.CouponType, BondType: sec.BondType, BondSubtype: sec.BondSubtype,
				CouponDetails: sec.CouponDetails, CouponPercent: sec.CouponPercent,
				FaceValue: sec.FaceValue, Kind: kind, CashflowDate: d,
				Price: cellFloatPtr(row, offerPrice), OfferType: typ,
				IssueHash: hash, Source: cashflowSource, UpdatedAt: updatedAt,
			})
		}
	}
	return rows, nil
}

func issueHash(sec boardSecurity) string {
	return issueHashWithVersion(cashflowParserVersion, sec)
}

func issueHashWithVersion(version string, sec boardSecurity) string {
	parts := []string{
		version,
		sec.SecID, sec.Isin, sec.Board, sec.ListLevel, sec.Currency, fmt.Sprintf("%.10f", sec.FaceValue),
		sec.Maturity.Format(dateLayout), sec.CouponDetails, sec.BondType, sec.BondSubtype, sec.Sectype,
		sec.OfferDate.Format(dateLayout), sec.PutOptionDate.Format(dateLayout),
		sec.CallOptionDate.Format(dateLayout), sec.BuybackDate.Format(dateLayout),
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(sum[:])
}

func hasFutureCashflow(rows []cashflowRow, today time.Time) bool {
	today = dateOnly(today)
	for _, row := range rows {
		if !row.CashflowDate.Before(today) {
			return true
		}
	}
	return false
}

func isPerpetualSubtype(subtype string) bool {
	return strings.Contains(strings.ToLower(subtype), "бессроч")
}

func shouldFetchSchedule(existing map[string]scheduleState, sec boardSecurity, now time.Time, maxAge time.Duration) bool {
	state, ok := existing[sec.SecID]
	if !ok {
		return true
	}
	if state.Hash != issueHash(sec) {
		return true
	}
	return now.Sub(state.UpdatedAt) > maxAge
}

func fetchBoard(ctx context.Context, board string, today time.Time) ([]boardSecurity, error) {
	path := fmt.Sprintf("/iss/engines/stock/markets/bonds/boards/%s/securities.json?iss.meta=off&iss.only=securities", board)
	resp, err := getBlock(ctx, path, "securities")
	if err != nil {
		return nil, fmt.Errorf("%s: %w", board, err)
	}
	return parseBoardSecurities(resp, board, today)
}

func fetchBondization(ctx context.Context, secid string) (map[string]issBlock, error) {
	// Без limit ISS отдаёт не больше 20 строк на блок: у длинных выпусков
	// пропадают последние купоны и амортизации, и доходность занижается.
	path := fmt.Sprintf("/iss/securities/%s/bondization.json?iss.meta=off&limit=unlimited", secid)
	var response map[string]issBlock
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := util.GetJSON(moexBondBaseURLVar+path, &response); err != nil {
		return nil, fmt.Errorf("%s: %w", secid, err)
	}
	for _, name := range []string{"coupons", "amortizations", "offers"} {
		if _, ok := response[name]; !ok {
			return nil, fmt.Errorf("%s: no %s block", secid, name)
		}
	}
	return response, nil
}

func getBlock(ctx context.Context, path, name string) (issBlock, error) {
	if err := ctx.Err(); err != nil {
		return issBlock{}, err
	}
	var response map[string]issBlock
	if err := util.GetJSON(moexBondBaseURLVar+path, &response); err != nil {
		return issBlock{}, err
	}
	block, ok := response[name]
	if !ok {
		return issBlock{}, fmt.Errorf("no block %q in response", name)
	}
	return block, nil
}

func columnIndexes(columns []string) map[string]int {
	idx := make(map[string]int, len(columns))
	for i, column := range columns {
		idx[strings.ToUpper(column)] = i
	}
	return idx
}

func idxOf(idx map[string]int, name string) int {
	if i, ok := idx[strings.ToUpper(name)]; ok {
		return i
	}
	return -1
}

func cellString(row []any, idx int) string {
	if idx < 0 || idx >= len(row) || row[idx] == nil {
		return ""
	}
	if value, ok := row[idx].(string); ok {
		return value
	}
	return fmt.Sprint(row[idx])
}

func cellFloat(row []any, idx int) float64 {
	value, ok := cellFloatValue(row, idx)
	if !ok {
		return 0
	}
	return value
}

func cellFloatPtr(row []any, idx int) *float64 {
	value, ok := cellFloatValue(row, idx)
	if !ok {
		return nil
	}
	return &value
}

func cellFloatValue(row []any, idx int) (float64, bool) {
	if idx < 0 || idx >= len(row) || row[idx] == nil {
		return 0, false
	}
	switch value := row[idx].(type) {
	case float64:
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, false
		}
		return value, true
	case int:
		return float64(value), true
	case int64:
		return float64(value), true
	case string:
		var f float64
		if _, err := fmt.Sscanf(strings.TrimSpace(value), "%f", &f); err == nil {
			return f, true
		}
	}
	return 0, false
}

func cellDate(row []any, idx int) (time.Time, bool) {
	value := strings.TrimSpace(cellString(row, idx))
	if value == "" || value == "0000-00-00" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(dateLayout, value)
	if err != nil {
		return time.Time{}, false
	}
	return parsed, true
}

func cellDateOrZero(row []any, idx int) time.Time {
	value, _ := cellDate(row, idx)
	return value
}

func dateOnly(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

func validBondSecid(secid string) bool {
	if secid == "" || len(secid) > 64 {
		return false
	}
	for _, r := range secid {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}
