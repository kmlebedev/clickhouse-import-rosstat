package main

import (
	"context"
	"flag"
	"os"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/kmlebedev/clickhouse-import-rosstat/bonds"
	log "github.com/sirupsen/logrus"
)

const (
	defaultRuleset   = "bond-thin-v1"
	envExportDir     = "BOND_RESEARCH_EXPORT_DIR"
	envExportCutoff  = "BOND_RESEARCH_EXPORT_CUTOFF"
	envExportRuleset = "BOND_RESEARCH_RULESET"
)

func main() {
	if lvl, err := log.ParseLevel(os.Getenv("LOG_LEVEL")); err == nil {
		log.SetLevel(lvl)
	}
	outFlag := flag.String("out", os.Getenv(envExportDir), "output directory for deterministic CSV + manifest.json")
	cutoffFlag := flag.String("cutoff", os.Getenv(envExportCutoff), "explicit PIT cutoff in RFC3339 (required; volatile now() forbidden)")
	ruleset := flag.String("ruleset", envOrDefault(envExportRuleset, defaultRuleset), "universe ruleset_version")
	flag.Parse()

	out := strings.TrimSpace(*outFlag)
	if out == "" {
		log.Fatalf("output directory is required: -out or %s", envExportDir)
	}
	cutoffRaw := strings.TrimSpace(*cutoffFlag)
	if cutoffRaw == "" {
		log.Fatalf("explicit cutoff is required: -cutoff or %s", envExportCutoff)
	}
	cutoff, err := time.Parse(time.RFC3339Nano, cutoffRaw)
	if err != nil {
		log.Fatalf("invalid cutoff %q: %v", cutoffRaw, err)
	}
	dsn := os.Getenv("CLICKHOUSE_URL")
	if strings.TrimSpace(dsn) == "" {
		log.Fatal("CLICKHOUSE_URL is required")
	}
	options, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		log.Fatalf("invalid CLICKHOUSE_URL: %v", err)
	}
	conn, err := clickhouse.Open(options)
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	if err = conn.Ping(ctx); err != nil {
		log.Fatal(err)
	}
	manifest, err := bonds.ExportResearchSnapshot(ctx, conn, out, cutoff, *ruleset)
	if err != nil {
		log.Fatal(err)
	}
	log.Infof("bond-research-export: cutoff=%s ruleset=%s files=%d -> %s",
		manifest.Cutoff, manifest.RulesetVersion, len(manifest.Files), out)
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
