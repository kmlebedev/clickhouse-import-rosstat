package bonds

import (
	"strings"
	"testing"
)

func TestBondIndexPathDDL(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS %s",
		"date Date",
		"day Date",
		"key_rate Float64",
		"ruonia Float64",
		"source LowCardinality(String)",
		"path_conflict UInt8",
		"is_business_day UInt8",
		"bd_index UInt32",
		"cum_key Float64",
		"cum_ruonia Float64",
		"cum_log_key Float64",
		"cum_log_ruonia Float64",
		"forecast_release_date Nullable(Date)",
		"updated_at DateTime('Europe/Moscow')",
		"ReplacingMergeTree(updated_at)",
		"ORDER BY (date, day)",
	} {
		if !strings.Contains(bondIndexPathDdl, want) {
			t.Fatalf("DDL does not contain %q:\n%s", want, bondIndexPathDdl)
		}
	}
}

func TestBondIndexPathView(t *testing.T) {
	if vBondIndexPath.Name != "v_bond_index_path" {
		t.Fatalf("view name = %q", vBondIndexPath.Name)
	}
	if len(vBondIndexPath.Tables) == 0 || vBondIndexPath.Tables[0] != bondIndexPathTable {
		t.Fatalf("view tables = %v", vBondIndexPath.Tables)
	}
	for _, want := range []string{"FROM bond_index_path AS p FINAL", "max(date)"} {
		if !strings.Contains(vBondIndexPath.Select, want) {
			t.Fatalf("view does not contain %q:\n%s", want, vBondIndexPath.Select)
		}
	}
	for _, column := range []string{"date", "day", "key_rate", "ruonia", "source", "path_conflict",
		"is_business_day", "bd_index", "cum_key", "cum_ruonia", "cum_log_key", "cum_log_ruonia",
		"forecast_release_date", "updated_at"} {
		if vBondIndexPath.Columns[column] == "" {
			t.Fatalf("view column %q has no comment", column)
		}
		if !strings.Contains(vBondIndexPath.Select, "p."+column) {
			t.Fatalf("view does not select %q", column)
		}
	}
	if vBondIndexPath.Comment == "" {
		t.Fatal("view has no table comment")
	}
}

func TestBondIndexPathSeriesCatalog(t *testing.T) {
	meta := bondIndexPathSeriesMeta()
	if len(meta) != 2 {
		t.Fatalf("series = %d, want 2", len(meta))
	}
	seen := map[string]bool{}
	for _, row := range meta {
		if row.Source != bondIndexPathTable || row.Frequency != "D" || row.Origin == "" ||
			row.Description == "" || row.Title == "" || row.Unit == "" {
			t.Fatalf("incomplete series meta: %+v", row)
		}
		seen[row.Series] = true
	}
	if !seen["key_rate"] || !seen["ruonia"] {
		t.Fatalf("series = %v, want key_rate and ruonia", seen)
	}
}

func TestKeyRateFuturesQueryAsOf(t *testing.T) {
	q := keyRateFuturesQuery(true)
	for _, want := range []string{"FROM keyrate_futures AS f FINAL", "keyrate_contract AS c FINAL",
		"c.last_trade >= ", "f.date <= ", "settle", "openposition"} {
		if !strings.Contains(q, want) {
			t.Fatalf("futures query does not contain %q:\n%s", want, q)
		}
	}
	for _, banned := range []string{"close", "LAST"} {
		if strings.Contains(q, banned) {
			t.Fatalf("futures query must not use %q:\n%s", banned, q)
		}
	}
}

func TestKeyRateMeetingsQuery(t *testing.T) {
	for _, want := range []string{"FROM v_events_calendar", "category = 'cbr'", "positionCaseInsensitive(title, 'ключевой ставке') > 0"} {
		if !strings.Contains(keyRateMeetingsQuery, want) {
			t.Fatalf("meetings query does not contain %q:\n%s", want, keyRateMeetingsQuery)
		}
	}
	if strings.Contains(keyRateMeetingsQuery, "event_date >") {
		t.Fatalf("meetings query must read all canonical dates (template year):\n%s", keyRateMeetingsQuery)
	}
}

func TestIndexPathReadersToleratesMissingFutures(t *testing.T) {
	q := keyRateFuturesQuery(false)
	if strings.Contains(q, "keyrate_futures") || !strings.Contains(q, "WHERE 0") {
		t.Fatalf("query without futures tables must be an empty SELECT:\n%s", q)
	}
}
