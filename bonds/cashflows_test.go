package bonds

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func readJSONFile(t *testing.T, name string, out any) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(body, out); err != nil {
		t.Fatal(err)
	}
}

func TestNormalizeCurrency(t *testing.T) {
	tests := map[string]string{
		"SUR": "RUB",
		"USD": "USD",
		"CNY": "CNY",
		"":    "",
	}
	for in, want := range tests {
		if got := normalizeCurrency(in); got != want {
			t.Fatalf("normalizeCurrency(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseBoardSecurities(t *testing.T) {
	var response struct {
		Securities issBlock `json:"securities"`
	}
	readJSONFile(t, "tqcb_securities.json", &response)

	got, err := parseBoardSecurities(response.Securities, boardTQCB, date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("securities = %d, want 3: %+v", len(got), got)
	}
	byID := make(map[string]boardSecurity, len(got))
	for _, sec := range got {
		byID[sec.SecID] = sec
	}
	gas, ok := byID["BYM000001818"]
	if !ok {
		t.Fatal("BYM000001818 not parsed")
	}
	if gas.Currency != "USD" || gas.FaceValue != 1000 || gas.InstrumentType != "corporate_bond" {
		t.Fatalf("BYM000001818 = %+v", gas)
	}
	if gas.ListLevel != "3" {
		t.Fatalf("BYM000001818 list_level = %q, want 3", gas.ListLevel)
	}
	if gas.BondType != "Валютная облигация" || gas.BondSubtype != "До погашения" {
		t.Fatalf("BYM000001818 bond type/subtype = %q/%q", gas.BondType, gas.BondSubtype)
	}
	if got := gas.Maturity.Format("2006-01-02"); got != "2027-06-29" {
		t.Fatalf("maturity = %s, want 2027-06-29", got)
	}
	if _, ok := byID["RU000A0JXTS9"]; ok {
		t.Fatal("sovereign SECTYPE=3 must be excluded from TQCB")
	}
}

func TestParseBoardSecuritiesKeepsCouponDetailsAndPercent(t *testing.T) {
	var response struct {
		Securities issBlock `json:"securities"`
	}
	readJSONFile(t, "tqcb_securities.json", &response)

	got, err := parseBoardSecurities(response.Securities, boardTQCB, date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	var gas boardSecurity
	for _, sec := range got {
		if sec.SecID == "BYM000001818" {
			gas = sec
		}
	}
	if gas.CouponDetails != "Фиксированный с известными купонами" {
		t.Fatalf("coupon_details = %q", gas.CouponDetails)
	}
	if gas.CouponPercent == nil || *gas.CouponPercent != 7.625 {
		t.Fatalf("coupon_percent = %v, want 7.625", gas.CouponPercent)
	}
	if cashflowParserVersion != "7" {
		t.Fatalf("parser version = %q, want 7", cashflowParserVersion)
	}
}

func TestParseBoardSecuritiesKeepsStructuralAndEmptyBondType(t *testing.T) {
	block := issBlock{
		Columns: []string{"SECID", "SHORTNAME", "MATDATE", "STATUS", "FACEUNIT", "SECTYPE", "FACEVALUE", "BONDTYPE", "BONDSUBTYPE"},
		Data: [][]any{
			{"RU000A10EYK9", "СбКИБ1P621", "2027-03-09", "A", "SUR", "6", 1000.0, "Структурная облигация", "До погашения"},
			{"RU000EMPTY01", "Без типа", "2027-03-09", "A", "SUR", "6", 1000.0, nil, ""},
		},
	}
	got, err := parseBoardSecurities(block, boardTQCB, date(2026, time.December, 16))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("securities = %d, want 2: %+v", len(got), got)
	}
	byID := map[string]boardSecurity{}
	for _, sec := range got {
		byID[sec.SecID] = sec
	}
	if sec := byID["RU000A10EYK9"]; sec.BondType != "Структурная облигация" || sec.BondSubtype != "До погашения" {
		t.Fatalf("structural bond type/subtype = %q/%q", sec.BondType, sec.BondSubtype)
	}
	if sec := byID["RU000EMPTY01"]; sec.BondType != "" || sec.BondSubtype != "" {
		t.Fatalf("empty bond type/subtype = %q/%q, want empty", sec.BondType, sec.BondSubtype)
	}
}

func TestParseBoardSecuritiesRejectsMissingColumns(t *testing.T) {
	_, err := parseBoardSecurities(issBlock{Columns: []string{"SECID"}}, boardTQCB, date(2026, time.December, 6))
	if err == nil {
		t.Fatal("parseBoardSecurities accepted a block without required columns")
	}
}

func TestParseBondizationCouponsAmortizationsOffers(t *testing.T) {
	var gas struct {
		Coupons       issBlock `json:"coupons"`
		Amortizations issBlock `json:"amortizations"`
		Offers        issBlock `json:"offers"`
	}
	readJSONFile(t, "bondization_ru000a1056u0.json", &gas)

	sec := boardSecurity{
		SecID:          "RU000A1056U0",
		Isin:           "RU000A1056U0",
		Board:          boardTQCB,
		ShortName:      "ГазКЗ-27Д",
		SecName:        "Газпром капитал ООО ЗО27-1-Д",
		InstrumentType: "corporate_bond",
		Currency:       "USD",
		FaceValue:      1000,
		Maturity:       date(2027, time.March, 23),
		BondType:       "Валютная облигация",
		BondSubtype:    "До погашения",
	}
	rows, err := parseBondization(sec, map[string]issBlock{
		"coupons":       gas.Coupons,
		"amortizations": gas.Amortizations,
		"offers":        gas.Offers,
	}, "hash-1", date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 11 {
		t.Fatalf("rows = %d, want 11: %+v", len(rows), rows)
	}
	kinds := map[string]int{}
	for _, row := range rows {
		kinds[row.Kind]++
	}
	if kinds["coupon"] != 10 || kinds["maturity"] != 1 {
		t.Fatalf("kinds = %v, want coupon=10 maturity=1", kinds)
	}
	var last cashflowRow
	for _, row := range rows {
		if row.Kind == "maturity" {
			last = row
		}
	}
	if last.CashflowDate.Format("2006-01-02") != "2027-03-23" || last.Amount == nil || *last.Amount != 1000 {
		t.Fatalf("maturity row = %+v", last)
	}
	if last.AmountRub == nil || *last.AmountRub != 83378.2 {
		t.Fatalf("maturity amount_rub = %v, want 83378.2", last.AmountRub)
	}
	if last.IssueHash != "hash-1" || last.Source != cashflowSource {
		t.Fatalf("row provenance = %+v", last)
	}
	if last.BondType != "Валютная облигация" || last.BondSubtype != "До погашения" {
		t.Fatalf("row bond type/subtype = %q/%q", last.BondType, last.BondSubtype)
	}
}

func TestParseBondizationOffersKeepPriceAndNilAmount(t *testing.T) {
	var segezha struct {
		Coupons       issBlock `json:"coupons"`
		Amortizations issBlock `json:"amortizations"`
		Offers        issBlock `json:"offers"`
	}
	readJSONFile(t, "bondization_ru000a105ew9.json", &segezha)

	sec := boardSecurity{
		SecID:          "RU000A105EW9",
		Isin:           "RU000A105EW9",
		Board:          boardTQCB,
		ShortName:      "Сегежа3P1R",
		InstrumentType: "corporate_bond",
		Currency:       "CNY",
		FaceValue:      1000,
		Maturity:       date(2037, time.October, 22),
	}
	rows, err := parseBondization(sec, map[string]issBlock{
		"coupons":       segezha.Coupons,
		"amortizations": segezha.Amortizations,
		"offers":        segezha.Offers,
	}, "hash-2", date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	var offers int
	for _, row := range rows {
		if row.Kind != "offer" {
			continue
		}
		offers++
		if row.Amount != nil {
			t.Fatalf("offer %s amount = %v, want nil", row.CashflowDate, *row.Amount)
		}
		if row.Price == nil || *row.Price != 100 {
			t.Fatalf("offer %s price = %v, want 100", row.CashflowDate, row.Price)
		}
	}
	if offers != 2 {
		t.Fatalf("offers = %d, want 2 (zero-date placeholder skipped)", offers)
	}
}

func TestParseBondizationClassifiesPutAndCallByOptionDate(t *testing.T) {
	sec := boardSecurity{
		SecID:          "RU000TEST01",
		Isin:           "RU000TEST01",
		Board:          boardTQCB,
		ShortName:      "тест",
		InstrumentType: "corporate_bond",
		Currency:       "USD",
		FaceValue:      1000,
		Maturity:       date(2027, time.January, 15),
		PutOptionDate:  date(2026, time.July, 1),
		CallOptionDate: date(2026, time.October, 1),
	}
	rows, err := parseBondization(sec, map[string]issBlock{
		"coupons":       {Columns: []string{"COUPONDATE", "VALUE"}},
		"amortizations": {Columns: []string{"AMORTDATE", "VALUE"}},
		"offers": {
			Columns: []string{"OFFERDATE", "PRICE", "OFFERTYPE"},
			Data: [][]any{
				{"2026-07-01", 100.0, "Оферта"},
				{"2026-10-01", 101.0, "Оферта"},
				{"2027-01-15", 100.0, "Оферта"},
			},
		},
	}, "hash", date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]string{}
	for _, row := range rows {
		kinds[row.CashflowDate.Format(dateLayout)] = row.Kind
	}
	want := map[string]string{
		"2026-07-01": "put",
		"2026-10-01": "call",
		"2027-01-15": "offer",
	}
	for date, kind := range want {
		if kinds[date] != kind {
			t.Fatalf("offer %s kind = %q, want %q (all: %v)", date, kinds[date], kind, kinds)
		}
	}
}

func TestIssueHashIncludesParserVersion(t *testing.T) {
	sec := boardSecurity{SecID: "RU000TEST01", Board: boardTQCB, Currency: "USD", FaceValue: 1000}
	if issueHashWithVersion("1", sec) == issueHashWithVersion("2", sec) {
		t.Fatal("issueHash ignored parser version change; old schedules would not be refetched")
	}
}

func TestParseBondizationFinalAmortizationIsMaturity(t *testing.T) {
	sec := boardSecurity{
		SecID:          "RU000A10EYN3",
		Isin:           "RU000A10EYN3",
		Board:          boardTQCB,
		ShortName:      "тест",
		InstrumentType: "corporate_bond",
		Currency:       "USD",
		FaceValue:      942.87,
		Maturity:       date(2057, time.November, 25),
	}
	rows, err := parseBondization(sec, map[string]issBlock{
		"coupons": {
			Columns: []string{"COUPONDATE", "VALUE", "VALUE_RUB"},
			Data:    [][]any{{"2026-12-25", 10.0, 833.78}},
		},
		"amortizations": {
			Columns: []string{"AMORTDATE", "VALUE", "VALUE_RUB", "DATA_SOURCE"},
			Data:    [][]any{{"2057-11-25", 942.87, 78618.0, "amortization"}},
		},
		"offers": {Columns: []string{"OFFERDATE", "PRICE", "OFFERTYPE"}},
	}, "hash", date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	var got string
	for _, row := range rows {
		if row.CashflowDate.Equal(date(2057, time.November, 25)) {
			got = row.Kind
		}
	}
	if got != "maturity" {
		t.Fatalf("final amortization kind = %q, want maturity", got)
	}
}

func TestParseBoardSecuritiesPerpetualWithoutMaturity(t *testing.T) {
	block := issBlock{
		Columns: []string{"SECID", "SHORTNAME", "MATDATE", "STATUS", "FACEUNIT", "SECTYPE", "BONDSUBTYPE", "FACEVALUE"},
		Data: [][]any{
			{"TCSPERP1", "TCS perp1", "0000-00-00", "A", "USD", "6", "Бессрочные", 1000.0},
			{"NOMATURITY", "NO MATURITY", "0000-00-00", "A", "USD", "6", "", 1000.0},
		},
	}
	got, err := parseBoardSecurities(block, boardTQCB, date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("securities = %d, want 1 perpetual: %+v", len(got), got)
	}
	if !got[0].Maturity.IsZero() || got[0].BondSubtype != "Бессрочные" {
		t.Fatalf("perpetual parsed incorrectly: %+v", got[0])
	}
}

func TestHasFutureCashflow(t *testing.T) {
	rows := []cashflowRow{
		{CashflowDate: date(2026, time.November, 30)},
		{CashflowDate: date(2026, time.December, 31)},
	}
	if !hasFutureCashflow(rows, date(2026, time.December, 6)) {
		t.Fatal("future cashflow not found")
	}
	if hasFutureCashflow(rows[:1], date(2026, time.December, 6)) {
		t.Fatal("past-only schedule reported as future")
	}
}

func TestIssueHashStableAndSensitive(t *testing.T) {
	sec := boardSecurity{
		SecID:          "RU000A1056U0",
		Isin:           "RU000A1056U0",
		Board:          boardTQCB,
		Currency:       "USD",
		FaceValue:      1000,
		Maturity:       date(2027, time.March, 23),
		CouponDetails:  "Фиксированный с известными купонами",
		InstrumentType: "corporate_bond",
	}
	first := issueHash(sec)
	if first == "" {
		t.Fatal("issueHash returned empty")
	}
	if second := issueHash(sec); second != first {
		t.Fatalf("issueHash changed: %q != %q", first, second)
	}
	sec.ListLevel = "3"
	withLevel := issueHash(sec)
	sec.ListLevel = "2"
	if issueHash(sec) == withLevel {
		t.Fatal("issueHash ignored list level change")
	}
	sec.BondType = "Структурная облигация"
	withType := issueHash(sec)
	sec.BondType = ""
	if issueHash(sec) == withType {
		t.Fatal("issueHash ignored bond type change")
	}
	sec.BondSubtype = "Бессрочные"
	withSubtype := issueHash(sec)
	sec.BondSubtype = ""
	if issueHash(sec) == withSubtype {
		t.Fatal("issueHash ignored bond subtype change")
	}
	sec.FaceValue = 1001
	if changed := issueHash(sec); changed == first {
		t.Fatal("issueHash ignored face value change")
	}
}

func TestShouldFetchSchedule(t *testing.T) {
	now := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	sec := boardSecurity{SecID: "RU000A1056U0", FaceValue: 1000}
	hash := issueHash(sec)
	maxAge := 7 * 24 * time.Hour

	if !shouldFetchSchedule(nil, sec, now, maxAge) {
		t.Fatal("missing schedule must be fetched")
	}
	if shouldFetchSchedule(map[string]scheduleState{
		sec.SecID: {Hash: hash, UpdatedAt: now.Add(-time.Hour)},
	}, sec, now, maxAge) {
		t.Fatal("fresh schedule with same hash must be reused")
	}
	if !shouldFetchSchedule(map[string]scheduleState{
		sec.SecID: {Hash: hash, UpdatedAt: now.Add(-8 * 24 * time.Hour)},
	}, sec, now, maxAge) {
		t.Fatal("stale schedule must be refreshed")
	}
	if !shouldFetchSchedule(map[string]scheduleState{
		sec.SecID: {Hash: "old", UpdatedAt: now.Add(-time.Hour)},
	}, sec, now, maxAge) {
		t.Fatal("changed schedule must be refreshed")
	}
}

func date(year int, month time.Month, day int) time.Time {
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}

func TestClassifyCouponType(t *testing.T) {
	for _, tc := range []struct{ bondType, details, want string }{
		{"Облигация с плавающим купоном", "Ставка RUONIA", couponTypeFloating},
		{"Облигация с плавающим купоном", "", couponTypeFloating},
		{"Амортизируемая облигация", "Ключевая ставка", couponTypeFloating},
		{"Амортизируемая облигация", "ИПЦ", couponTypeFloating},
		{"Линкер/облигация с индексируемым номиналом", "Фиксированный с известными купонами", couponTypeIndexed},
		{"Облигация с фиксированным (известным) купоном", "Фиксированный с известными купонами", couponTypeFixed},
		{"Облигация с фиксированным (неизвестным) купоном", "Фиксированный с неизвестными купонами", couponTypeFixed},
		{"Амортизируемая облигация", "Фиксированный с известными купонами", couponTypeFixed},
		{"Валютная облигация", "", ""},
	} {
		if got := classifyCouponType(tc.bondType, tc.details); got != tc.want {
			t.Fatalf("classifyCouponType(%q, %q) = %q, want %q", tc.bondType, tc.details, got, tc.want)
		}
	}
}
