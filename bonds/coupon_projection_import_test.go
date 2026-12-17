package bonds

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kmlebedev/clickhouse-import-rosstat/chimport"
)

func TestBondCouponProjectionDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"date Date",
		"secid LowCardinality(String)",
		"cashflow_date Date",
		"period_start Nullable(Date)",
		"period_end Date",
		"face_value Float64",
		"base_index LowCardinality(String)",
		"lag_mode LowCardinality(String),\n    index_window LowCardinality(String),\n    accrual LowCardinality(String),\n    path_conflict UInt8",
		"spread_pp Nullable(Float64)",
		"index_avg_pct Nullable(Float64)",
		"projected_rate_pct Nullable(Float64)",
		"projected_amount Nullable(Float64)",
		"history_periods UInt8",
		"fit_error_pp Nullable(Float64)",
		"status LowCardinality(String)",
		"method LowCardinality(String)",
		"forecast_release_date Nullable(Date)",
		"current_key_rate Nullable(Float64)",
		"next_meeting_date Nullable(Date)",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (date, secid, cashflow_date)",
	} {
		if !strings.Contains(bondCouponProjectionDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, bondCouponProjectionDdl)
		}
	}
}

func TestBondCouponProjectionRegisteredOnce(t *testing.T) {
	if got := (&bondCouponProjection{}).Name(); got != bondCouponProjectionTable {
		t.Fatalf("Name() = %q, want %q", got, bondCouponProjectionTable)
	}
	var found int
	for _, stat := range chimport.Stats {
		if stat.Name() == bondCouponProjectionTable {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("bond_coupon_projection registered %d times, want 1", found)
	}
	if len(bondImporters) != 5 {
		t.Fatalf("package registry = %d importers, want 5", len(bondImporters))
	}
}

func TestBondCouponProjectionView(t *testing.T) {
	if vBondCouponProjection.Name != "v_bond_coupon_projection" {
		t.Fatalf("view name = %q", vBondCouponProjection.Name)
	}
	if len(vBondCouponProjection.Tables) == 0 || vBondCouponProjection.Tables[0] != bondCouponProjectionTable {
		t.Fatalf("view tables = %v", vBondCouponProjection.Tables)
	}
	for _, want := range []string{
		"FROM bond_coupon_projection AS p FINAL",
		"max(date)",
		"projected_amount",
		"projected_rate_pct",
		"spread_pp",
		"status",
	} {
		if !strings.Contains(vBondCouponProjection.Select, want) {
			t.Fatalf("view does not contain %q:\n%s", want, vBondCouponProjection.Select)
		}
	}
	if len(vBondCouponProjection.Columns) < 23 {
		t.Fatalf("view columns comments = %d, want all 23", len(vBondCouponProjection.Columns))
	}
	for _, column := range []string{"index_window", "accrual", "path_conflict"} {
		if !strings.Contains(vBondCouponProjection.Select, "p."+column) {
			t.Fatalf("view does not select %q", column)
		}
	}
	for _, column := range []string{"date", "secid", "cashflow_date", "base_index", "lag_mode", "index_window", "accrual", "path_conflict", "spread_pp", "projected_rate_pct", "projected_amount", "status", "fit_error_pp"} {
		if vBondCouponProjection.Columns[column] == "" {
			t.Fatalf("view column %q has no comment", column)
		}
	}
}

func TestBondCouponProjectionSeriesCatalog(t *testing.T) {
	meta := bondCouponProjectionSeriesMeta()
	if len(meta) != 4 {
		t.Fatalf("series = %d, want 4", len(meta))
	}
	seen := map[string]bool{}
	for _, row := range meta {
		if row.Source != bondCouponProjectionTable || row.Frequency != "D" || row.Origin == "" ||
			row.Description == "" || row.Title == "" || row.Unit == "" {
			t.Fatalf("incomplete series meta: %+v", row)
		}
		if seen[row.Series] {
			t.Fatalf("duplicate series %q", row.Series)
		}
		seen[row.Series] = true
	}
	for _, series := range []string{"projected_amount", "projected_rate_pct", "spread_pp", "fit_error_pp"} {
		if !seen[series] {
			t.Fatalf("series %q missing", series)
		}
	}
}

func TestDaguOrdersCouponProjectionBetweenCashflowsAndYield(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("..", "dagu", "bonds.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	iCash := strings.Index(text, "id: "+moexBondCashflowsTable)
	iProj := strings.Index(text, "id: "+bondCouponProjectionTable)
	iYield := strings.Index(text, "id: "+bondYieldImporter)
	if iCash < 0 || iProj < 0 || iYield < 0 || iCash >= iProj || iProj >= iYield {
		t.Fatalf("dagu order must be cashflows -> projection -> yield; indexes %d %d %d:\n%s", iCash, iProj, iYield, text)
	}
	if !strings.Contains(text, "CLICKHOUSE_IMPORT_STAT="+bondCouponProjectionTable) {
		t.Fatalf("dagu env missing importer name %s:\n%s", bondCouponProjectionTable, text)
	}
	if !strings.Contains(text, "continue_on:\n      failure: true") {
		t.Fatalf("dagu projection step must not block chain on failure:\n%s", text)
	}
}

func TestBondCouponProjectionViewUsesLatestSnapshot(t *testing.T) {
	if len(vBondCouponProjection.Tables) == 0 {
		t.Fatal("view has no dependency tables")
	}
	if strings.Contains(vBondCouponProjection.Select, "UNION ALL") {
		t.Fatal("view must stay a single linear select")
	}
}

func TestBondCouponProjectionMigrations(t *testing.T) {
	want := []string{
		"ALTER TABLE bond_coupon_projection ADD COLUMN IF NOT EXISTS index_window LowCardinality(String) AFTER lag_mode",
		"ALTER TABLE bond_coupon_projection ADD COLUMN IF NOT EXISTS accrual LowCardinality(String) AFTER index_window",
		"ALTER TABLE bond_coupon_projection ADD COLUMN IF NOT EXISTS path_conflict UInt8 AFTER accrual",
	}
	if len(bondCouponProjectionMigrations) != len(want) {
		t.Fatalf("migrations = %v", bondCouponProjectionMigrations)
	}
	for i := range want {
		if bondCouponProjectionMigrations[i] != want[i] {
			t.Fatalf("migration %d = %q, want %q", i, bondCouponProjectionMigrations[i], want[i])
		}
	}
}
