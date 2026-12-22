package main

import (
	"strings"
	"testing"

	"github.com/grafana/grafana-foundation-sdk/go/dashboard"
)

func builtBondCalculator(t *testing.T) dashboard.Dashboard {
	t.Helper()
	return mustBuild(t, NewBondCalculator())
}

func TestBondCalculatorPanelsAndVariables(t *testing.T) {
	d := builtBondCalculator(t)
	if d.Uid == nil || *d.Uid != BondCalculatorUID {
		t.Fatalf("uid = %v", d.Uid)
	}
	if panels := panelsOf(d); len(panels) != 7 {
		t.Fatalf("panels = %d, want 7", len(panels))
	}
	if len(d.Templating.List) != 11 {
		t.Fatalf("templating variables = %d, want 11: %v", len(d.Templating.List), d.Templating)
	}
	names := map[string]bool{}
	for _, v := range d.Templating.List {
		for _, key := range []string{"budget", "top_n", "yield_metric", "horizon", "class", "currency", "credit", "duration", "structure", "category", "quality"} {
			if v.Name == key {
				names[key] = true
			}
		}
		if v.Name == "category" {
			if v.Current == nil || v.Current.Value.String == nil || *v.Current.Value.String != "Классическая" {
				t.Fatalf("category default = %+v, want Классическая", v.Current)
			}
		}
		if v.Name == "yield_metric" {
			if v.Current == nil || v.Current.Value.String == nil || *v.Current.Value.String != "buy_yield_to_put_or_maturity" {
				t.Fatalf("yield_metric default = %+v, want buy_yield_to_put_or_maturity", v.Current)
			}
			if v.AllowCustomValue == nil || *v.AllowCustomValue {
				t.Fatalf("yield_metric must not allow custom SQL values: %+v", v.AllowCustomValue)
			}
			options := map[string]string{}
			for _, opt := range v.Options {
				if opt.Text.String != nil && opt.Value.String != nil {
					options[*opt.Value.String] = *opt.Text.String
				}
			}
			for _, value := range []string{"buy_yield_to_put_or_maturity", "buy_ytm", "buy_ytp", "buy_ytw", "current_yield"} {
				if options[value] == "" {
					t.Fatalf("yield_metric option %q missing: %+v", value, options)
				}
			}
			if options["buy_ytm"] != "YTM к погашению (с реинвестированием купонов)" {
				t.Fatalf("yield_metric buy_ytm label = %q", options["buy_ytm"])
			}
		}
	}
	for _, key := range []string{"budget", "top_n", "yield_metric", "horizon", "class", "currency", "credit", "duration", "structure", "category", "quality"} {
		if !names[key] {
			t.Fatalf("variable %q missing", key)
		}
	}
}

func TestBondCalculatorCategoryFilterOnScreenQueries(t *testing.T) {
	for _, panel := range panelsOf(builtBondCalculator(t)) {
		for _, target := range panel.Targets {
			query, ok := chQuery(target)
			if !ok {
				t.Fatalf("panel %q: not ClickHouse query", panelTitle(panel))
			}
			if !strings.Contains(query.RawSql, "FROM v_bond_screen") && !strings.Contains(query.RawSql, "FROM v_bond_calculator") {
				continue
			}
			if !strings.Contains(query.RawSql, "${category}") || !strings.Contains(query.RawSql, "bond_category") {
				t.Fatalf("panel %q: bond query without category filter:\n%s", panelTitle(panel), query.RawSql)
			}
		}
	}
}

func TestBondCalculatorOnlyViewsAndNoRawTables(t *testing.T) {
	for _, panel := range panelsOf(builtBondCalculator(t)) {
		for _, target := range panel.Targets {
			query, ok := chQuery(target)
			if !ok {
				t.Fatalf("panel %q: not ClickHouse query", panelTitle(panel))
			}
			if !strings.Contains(query.RawSql, "FROM v_") {
				t.Fatalf("panel %q: query without v_* source:\n%s", panelTitle(panel), query.RawSql)
			}
			for _, raw := range []string{"FROM cbr_", "JOIN cbr_", "FROM ofz_", "JOIN ofz_", "FROM transaq_", "FROM acra_"} {
				if strings.Contains(query.RawSql, raw) {
					t.Fatalf("panel %q: raw source %s:\n%s", panelTitle(panel), raw, query.RawSql)
				}
			}
		}
	}
}

func TestBondCalculatorSQLContract(t *testing.T) {
	d := builtBondCalculator(t)
	var top, horizon, matrix, scatter string
	for _, panel := range panelsOf(d) {
		for _, target := range panel.Targets {
			query, _ := chQuery(target)
			switch panelTitle(panel) {
			case "TOP-N среза: бюджет и ликвидность":
				top += query.RawSql
			case "Деньги на 1 / 7 / 30 дней":
				horizon += query.RawSql
			case "Матрица риск × дюрация":
				matrix += query.RawSql
			case "Доходность vs дюрация":
				scatter += query.RawSql
			}
		}
	}
	for _, want := range []string{
		"FROM v_bond_calculator", "${budget}", "currency AS \"Валюта\"", "cost_total_per_lot",
		"Лот с НКД, валюта выпуска", "currency = 'RUB'", "coupon_entitlement_status",
		"avg_daily_turnover_7d", "Порог 10% бюджета, ₽", "* 0.10",
		"currency != 'RUB' AND currency != ''",
		"if(currency = 'RUB', round(toFloat64OrZero('${budget}') * 0.10, 2)",
		"cost_total_per_lot <= toFloat64OrZero('${budget}')",
		"coalesce(avg_daily_turnover_7d, 0) >= toFloat64OrZero('${budget}') * 0.10",
		"${yield_metric} IS NOT NULL", "ORDER BY ${yield_metric} DESC NULLS LAST",
		"LIMIT if(toUInt32OrZero('${top_n}') > 0, toUInt32OrZero('${top_n}'), 20)",
		"buy_yield_to_put_or_maturity", "YTM, %", "YTP, %", "Текущая купонная доходность, %",
		"bond_category", "Категория",
	} {
		if !strings.Contains(top, want) {
			t.Fatalf("TOP query missing %q:\n%s", want, top)
		}
	}
	for _, want := range []string{
		"FROM v_bond_calculator", "buy_duration", "${yield_metric} AS \"Доходность, %\"",
		"avg_daily_turnover_7d", "cost_total_per_lot <= toFloat64OrZero('${budget}')",
		"coalesce(avg_daily_turnover_7d, 0) >= toFloat64OrZero('${budget}') * 0.10",
		"${yield_metric} IS NOT NULL", "bond_category",
	} {
		if !strings.Contains(scatter, want) {
			t.Fatalf("scatter query missing %q:\n%s", want, scatter)
		}
	}
	for _, want := range []string{"FROM v_bond_calculator", "coupon_due_30d_per_lot", "principal_due_30d_per_lot", "coupon_entitlement_status", "bond_category", "Категория"} {
		if !strings.Contains(horizon, want) {
			t.Fatalf("horizon query missing %q:\n%s", want, horizon)
		}
	}
	for _, want := range []string{"FROM v_bond_screen", "credit_bucket", "duration_bucket", "bond_category", "is_screenable"} {
		if !strings.Contains(matrix, want) {
			t.Fatalf("matrix query missing %q:\n%s", want, matrix)
		}
	}
}
