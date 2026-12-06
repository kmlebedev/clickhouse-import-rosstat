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
	if got := gas.Maturity.Format("2006-01-02"); got != "2027-06-29" {
		t.Fatalf("maturity = %s, want 2027-06-29", got)
	}
	if _, ok := byID["RU000A0JXTS9"]; ok {
		t.Fatal("sovereign SECTYPE=3 must be excluded from TQCB")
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
