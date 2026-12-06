package bonds

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kmlebedev/clickhouse-import-rosstat/chimport"
)

func TestMoexBondCashflowsDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"secid LowCardinality(String)",
		"kind LowCardinality(String)",
		"cashflow_date Date",
		"period_start Nullable(Date)",
		"amount Nullable(Float64)",
		"amount_rub Nullable(Float64)",
		"price Nullable(Float64)",
		"issue_hash String",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (secid, kind, cashflow_date, offer_type)",
	} {
		if !strings.Contains(moexBondCashflowsDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, moexBondCashflowsDdl)
		}
	}
}

func TestMoexBondCashflowsName(t *testing.T) {
	if got := (&moexBondCashflows{}).Name(); got != moexBondCashflowsTable {
		t.Fatalf("Name() = %q, want %q", got, moexBondCashflowsTable)
	}
}

func TestMoexBondCashflowsRegisteredOnce(t *testing.T) {
	var found int
	for _, stat := range chimport.Stats {
		if stat.Name() == moexBondCashflowsTable {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("moex_bond_cashflows registered %d times, want 1", found)
	}
	if len(bondImporters) != 1 {
		t.Fatalf("package registry = %d importers, want 1 in PR1", len(bondImporters))
	}
}

func TestBondCashflowView(t *testing.T) {
	if vBondCashflowCalendar.Name != "v_bond_cashflow_calendar" {
		t.Fatalf("view name = %q", vBondCashflowCalendar.Name)
	}
	if len(vBondCashflowCalendar.Tables) == 0 || vBondCashflowCalendar.Tables[0] != moexBondCashflowsTable {
		t.Fatalf("view tables = %v", vBondCashflowCalendar.Tables)
	}
	if !strings.Contains(vBondCashflowCalendar.Select, "FROM moex_bond_cashflows AS c FINAL") {
		t.Fatalf("view reads not only the raw table:\n%s", vBondCashflowCalendar.Select)
	}
	if !strings.Contains(vBondCashflowCalendar.Select, "max(updated_at) AS latest_updated_at") {
		t.Fatalf("view does not hide stale schedule versions by updated_at:\n%s", vBondCashflowCalendar.Select)
	}
	if !strings.Contains(vBondCashflowCalendar.Select, "c.updated_at = l.latest_updated_at") {
		t.Fatalf("view does not join the latest fetch:\n%s", vBondCashflowCalendar.Select)
	}
	if strings.Contains(vBondCashflowCalendar.Select, "FROM cbr_") || strings.Contains(vBondCashflowCalendar.Select, "FROM transaq_") {
		t.Fatalf("view reads a raw source:\n%s", vBondCashflowCalendar.Select)
	}
	if len(vBondCashflowCalendar.Columns) == 0 {
		t.Fatal("view has no column comments")
	}
}

func TestDaguStepMatchesImporterName(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("..", "dagu", "bonds.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	if !strings.Contains(text, "id: "+moexBondCashflowsTable) {
		t.Fatalf("dagu step id missing:\n%s", text)
	}
	if !strings.Contains(text, "CLICKHOUSE_IMPORT_STAT="+moexBondCashflowsTable) {
		t.Fatalf("dagu env missing importer name:\n%s", text)
	}
}

func TestReadScheduleStatesQueryHasNoAggregateAliasCollision(t *testing.T) {
	for _, want := range []string{
		"argMax(issue_hash, updated_at) AS latest_hash",
		"max(updated_at) AS latest_updated_at",
	} {
		if !strings.Contains(readScheduleStatesQuery, want) {
			t.Fatalf("cache query does not contain %q:\n%s", want, readScheduleStatesQuery)
		}
	}
	if strings.Contains(readScheduleStatesQuery, "AS updated_at") {
		t.Fatalf("cache query aliases max(updated_at) back to updated_at and ClickHouse nests aggregates:\n%s", readScheduleStatesQuery)
	}
}

func TestFetchBoardAndBondizationOverHTTP(t *testing.T) {
	boardBody, err := os.ReadFile(filepath.Join("testdata", "tqcb_securities.json"))
	if err != nil {
		t.Fatal(err)
	}
	bondizationBody, err := os.ReadFile(filepath.Join("testdata", "bondization_ru000a1056u0.json"))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "bondization") {
			_, _ = w.Write(bondizationBody)
			return
		}
		_, _ = w.Write(boardBody)
	}))
	defer server.Close()

	old := moexBondBaseURLVar
	moexBondBaseURLVar = server.URL
	defer func() { moexBondBaseURLVar = old }()

	securities, err := fetchBoard(context.Background(), boardTQCB, date(2026, time.December, 6))
	if err != nil {
		t.Fatal(err)
	}
	if len(securities) != 3 {
		t.Fatalf("securities = %d, want 3", len(securities))
	}
	blocks, err := fetchBondization(context.Background(), "RU000A1056U0")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks["coupons"].Data) != 10 || len(blocks["amortizations"].Data) != 1 {
		t.Fatalf("bondization blocks = coupons %d, amortizations %d", len(blocks["coupons"].Data), len(blocks["amortizations"].Data))
	}
}
