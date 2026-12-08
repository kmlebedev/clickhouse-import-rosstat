package acra

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kmlebedev/clickhouse-import-rosstat/chimport"
)

// Fixtures mirror the live ACRA get_rate_emission response (captured 2026-12-08):
// the nested info.rate.value / pressRelease.timestamp / emission.isin shape and
// field names are the source's; values are anonymized. A live import from the dev
// network is blocked by WAF 403, so pagination and parsing are tested here.

func readACRAPage(t *testing.T, name string) acraPage {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	var page acraPage
	if err = json.Unmarshal(body, &page); err != nil {
		t.Fatal(err)
	}
	return page
}

func testLoadedAt() time.Time {
	return time.Date(2026, time.December, 8, 12, 0, 0, 0, acraMoscow)
}

func TestParseACRAPage(t *testing.T) {
	page := readACRAPage(t, "page_1.json")
	rows, malformed, err := parseACRAPage(page, testLoadedAt())
	if err != nil {
		t.Fatal(err)
	}
	if malformed != 1 {
		t.Fatalf("malformed = %d, want 1", malformed)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2: %+v", len(rows), rows)
	}
	byISIN := make(map[string]acraRatingRow, len(rows))
	for _, row := range rows {
		byISIN[row.ISIN] = row
	}
	first, ok := byISIN["RU000TEST01"]
	if !ok {
		t.Fatal("RU000TEST01 not parsed")
	}
	if first.Issuer != "Эмитент А" || first.Sector != "Транспорт" || first.Rating != "BBB(RU)" {
		t.Fatalf("RU000TEST01 = %+v", first)
	}
	if first.RatingScale != "Национальная рейтинговая шкала" || first.Action != "Присвоен" {
		t.Fatalf("RU000TEST01 rating fields = %+v", first)
	}
	if first.PressReleaseURL != acraSiteURL+"/press-releases/1/" {
		t.Fatalf("press url = %q", first.PressReleaseURL)
	}
	wantDate := dateOnly(time.Unix(1796721030, 0).In(acraMoscow))
	if !first.RatingDate.Equal(wantDate) {
		t.Fatalf("rating date = %s, want %s", first.RatingDate, wantDate)
	}
	second := byISIN["RU000TEST02"]
	if !second.IsWithdrawn || second.Action != "Отозван" {
		t.Fatalf("RU000TEST02 = %+v", second)
	}
}

func TestFetchACRAPages(t *testing.T) {
	oldDelay := acraPageDelay
	acraPageDelay = 0
	t.Cleanup(func() { acraPageDelay = oldDelay })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := "page_1.json"
		if r.URL.Query().Get("page") == "2" {
			name = "page_2.json"
		}
		body, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Errorf("read %s: %v", name, err)
			http.Error(w, "missing fixture", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	defer server.Close()

	rows, stats, err := fetchACRAPages(context.Background(), server.URL+"/rate")
	if err != nil {
		t.Fatal(err)
	}
	if stats.Pages != 2 || stats.Items != 5 || stats.Malformed != 1 || stats.Rows != 3 {
		t.Fatalf("stats = %+v, want pages=2 items=5 malformed=1 rows=3", stats)
	}
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want 3", len(rows))
	}
	byISIN := make(map[string]acraRatingRow, len(rows))
	for _, row := range rows {
		byISIN[row.ISIN] = row
	}
	if got := byISIN["RU000TEST01"].Rating; got != "BBB+(RU)" {
		t.Fatalf("duplicate row must keep the last rating, got %q", got)
	}
	if _, ok := byISIN["RU000TEST03"]; !ok {
		t.Fatal("RU000TEST03 not fetched from page 2")
	}
}

func TestFetchACRAPagesRejectsTruncated(t *testing.T) {
	oldDelay := acraPageDelay
	acraPageDelay = 0
	t.Cleanup(func() { acraPageDelay = oldDelay })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := os.ReadFile(filepath.Join("testdata", "page_2.json"))
		if err != nil {
			t.Fatal(err)
		}
		var page acraPage
		if err = json.Unmarshal(body, &page); err != nil {
			t.Fatal(err)
		}
		page.Data.Total = 5
		page.Data.CountPages = 1
		page.Data.Items = page.Data.Items[:1]
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	}))
	defer server.Close()

	_, _, err := fetchACRAPages(context.Background(), server.URL+"/rate")
	if err == nil || !strings.Contains(err.Error(), "fetched 1 items, total 5") {
		t.Fatalf("want truncation error, got %v", err)
	}
}

func TestFetchACRAPagesRejectsEmpty(t *testing.T) {
	oldDelay := acraPageDelay
	acraPageDelay = 0
	t.Cleanup(func() { acraPageDelay = oldDelay })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true,"data":{"items":[],"total":0,"count_pages":0}}`))
	}))
	defer server.Close()

	_, _, err := fetchACRAPages(context.Background(), server.URL+"/rate")
	if err == nil || !strings.Contains(err.Error(), "empty response") {
		t.Fatalf("want empty response error, got %v", err)
	}
}

func TestFetchACRAPagesHTTPError(t *testing.T) {
	oldDelay := acraPageDelay
	acraPageDelay = 0
	t.Cleanup(func() { acraPageDelay = oldDelay })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Forbidden", http.StatusForbidden)
	}))
	defer server.Close()

	_, _, err := fetchACRAPages(context.Background(), server.URL+"/rate")
	if err == nil || !strings.Contains(err.Error(), "http status 403") {
		t.Fatalf("want 403 error, got %v", err)
	}
}

func TestACRADDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"isin String",
		"sector LowCardinality(String)",
		"rating_agency LowCardinality(String)",
		"rating_date Date",
		"is_withdrawn UInt8",
		"loaded_at DateTime('Europe/Moscow')",
		"ReplacingMergeTree(loaded_at)",
		"ORDER BY (isin, rating_date, rating_agency, action)",
		"COMMENT",
	} {
		if !strings.Contains(acraDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, acraDdl)
		}
	}
}

func TestACRAViews(t *testing.T) {
	if vAcraRatings.Name != "v_acra_ratings" || len(vAcraRatings.Tables) != 1 || vAcraRatings.Tables[0] != acraTable {
		t.Fatalf("v_acra_ratings contract = %+v", vAcraRatings)
	}
	for _, want := range []string{"FROM acra_ratings FINAL", "argMax", "rating_status", "rating_reason"} {
		if !strings.Contains(vAcraRatings.Select, want) {
			t.Fatalf("v_acra_ratings select missing %q:\n%s", want, vAcraRatings.Select)
		}
	}
	if vVDOIssuer.Name != "v_vdo_issuer" {
		t.Fatalf("view name = %q", vVDOIssuer.Name)
	}
	if len(vVDOIssuer.Tables) != 4 {
		t.Fatalf("v_vdo_issuer tables = %v, want 4", vVDOIssuer.Tables)
	}
	for _, want := range []string{"v_acra_ratings", "list_level", "vdo_candidate", "vdo_rule", "financials_status"} {
		if !strings.Contains(vVDOIssuer.Select, want) {
			t.Fatalf("v_vdo_issuer select missing %q:\n%s", want, vVDOIssuer.Select)
		}
	}
	for name, comment := range vAcraRatings.Columns {
		if strings.TrimSpace(comment) == "" {
			t.Fatalf("v_acra_ratings column %q has no comment", name)
		}
	}
	for name, comment := range vVDOIssuer.Columns {
		if strings.TrimSpace(comment) == "" {
			t.Fatalf("v_vdo_issuer column %q has no comment", name)
		}
	}
}

func TestACRAImporterRegisteredOnce(t *testing.T) {
	if got := (&acraRatings{}).Name(); got != acraImporter {
		t.Fatalf("Name() = %q, want %q", got, acraImporter)
	}
	if len(acraImporters) != 1 {
		t.Fatalf("package registry = %d importers, want 1", len(acraImporters))
	}
	var found int
	for _, stat := range chimport.Stats {
		if stat.Name() == acraImporter {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("acra_ratings registered %d times, want 1", found)
	}
}

func TestACRADaguStep(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("..", "dagu", "acra.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	if !strings.Contains(text, "id: "+acraImporter) {
		t.Fatalf("dagu step id missing:\n%s", text)
	}
	if !strings.Contains(text, "CLICKHOUSE_IMPORT_STAT="+acraImporter) {
		t.Fatalf("dagu env missing importer name:\n%s", text)
	}
}

func TestAbsoluteACRAURL(t *testing.T) {
	cases := map[string]string{
		"":                       "",
		"/press-releases/1/":     acraSiteURL + "/press-releases/1/",
		"press-releases/1/":      acraSiteURL + "/press-releases/1/",
		"https://example.com/x":  "https://example.com/x",
		"http://example.com/x/y": "http://example.com/x/y",
	}
	for input, want := range cases {
		if got := absoluteACRAURL(input); got != want {
			t.Fatalf("absoluteACRAURL(%q) = %q, want %q", input, got, want)
		}
	}
}
