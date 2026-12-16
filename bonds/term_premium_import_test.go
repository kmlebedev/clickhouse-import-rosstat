package bonds

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOfzTermPremiumDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"month Date,\n    date Date,\n    tenor UInt8,",
		"zcyc_yield Nullable(Float64),\n    zcyc_date Nullable(Date),",
		"expected_yield Float64,\n    expected_yield_cbr Float64,\n    term_premium_pp Nullable(Float64),",
		"held_share Float64,\n    current_key_rate Float64,\n    forecast_release_date Date,",
		"forecast_horizon_year UInt16,\n    futures_used UInt16,\n    path_conflict UInt8,",
		"updated_at DateTime('Europe/Moscow')",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (month, tenor)",
	} {
		if !strings.Contains(ofzTermPremiumDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, ofzTermPremiumDdl)
		}
	}
}

func TestZcycAsOfQuery(t *testing.T) {
	for _, want := range []string{"FROM cbr_zcyc FINAL", "date <= ?", "argMax(yield, date)", "max(date)",
		"tenor IN ('1', '2', '5', '7', '10')", "GROUP BY tenor"} {
		if !strings.Contains(zcycAsOfQuery, want) {
			t.Fatalf("zcyc query does not contain %q:\n%s", want, zcycAsOfQuery)
		}
	}
}

func TestOfzTermPremiumRegistered(t *testing.T) {
	for _, imp := range bondImporters {
		if imp.Name() == ofzTermPremiumTable {
			return
		}
	}
	t.Fatalf("%s is not registered in bondImporters", ofzTermPremiumTable)
}

func TestOfzTermPremiumSeriesMeta(t *testing.T) {
	meta := ofzTermPremiumSeriesMeta()
	want := map[string]bool{"term_premium_10y": true, "term_premium_2y": true, "expected_yield_10y": true}
	if len(meta) != len(want) {
		t.Fatalf("series meta = %d entries, want %d", len(meta), len(want))
	}
	for _, m := range meta {
		if !want[m.Series] || m.Source != ofzTermPremiumTable || m.Description == "" {
			t.Fatalf("unexpected series meta %+v", m)
		}
	}
}

func TestBondsDagRunsTermPremiumAfterProjection(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("..", "dagu", "bonds.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	iProj := strings.Index(text, "id: "+bondCouponProjectionTable)
	iTP := strings.Index(text, "id: "+ofzTermPremiumTable)
	if iProj < 0 || iTP < iProj {
		t.Fatalf("dagu step %s must follow %s:\n%s", ofzTermPremiumTable, bondCouponProjectionTable, text)
	}
	step := text[iTP:]
	if next := strings.Index(step[1:], "  - id: "); next > 0 {
		step = step[:next+1]
	}
	for _, want := range []string{"CLICKHOUSE_IMPORT_STAT=" + ofzTermPremiumTable, "continue_on:\n      failure: true"} {
		if !strings.Contains(step, want) {
			t.Fatalf("dagu step %s does not contain %q:\n%s", ofzTermPremiumTable, want, step)
		}
	}
}
