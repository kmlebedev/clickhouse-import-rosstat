package views

import (
	"strings"
	"testing"

	"github.com/kmlebedev/clickhouse-import-rosstat/chimport"
)

func TestBondScreenViewsContract(t *testing.T) {
	if bondScreenView.Name != "v_bond_screen" {
		t.Fatalf("screen name = %q", bondScreenView.Name)
	}
	for _, want := range []string{
		"v_bond_yield", "v_bond_liquidity", "v_bond_cashflow_calendar", "v_acra_ratings",
		"credit_bucket", "duration_bucket", "term_bucket", "structure_bucket",
		"bond_type", "bond_subtype", "bond_category", "avg_daily_turnover_7d",
		"quality_bucket", "is_screenable", "is_clean_structure", "spread_to_curve_pp",
	} {
		if !strings.Contains(bondScreenView.Select, want) {
			t.Fatalf("v_bond_screen missing %q", want)
		}
	}
	for name, comment := range bondScreenView.Columns {
		if strings.TrimSpace(comment) == "" {
			t.Fatalf("v_bond_screen column %q has no comment", name)
		}
	}
	for _, col := range []string{"avg_daily_turnover_7d"} {
		if strings.TrimSpace(bondScreenView.Columns[col]) == "" {
			t.Fatalf("v_bond_screen column %q has no comment", col)
		}
	}
	for _, want := range []string{
		"bond_type = 'Структурная облигация', 'Структурная'",
		"bond_type = 'Конвертируемая облигация', 'Конвертируемая'",
		"bond_subtype = 'Бессрочные', 'Бессрочная'",
		"bond_type = 'Линкер/облигация с индексируемым номиналом', 'Линкер'",
		"'Дисконтная облигация'",
		"'Амортизируемая облигация'",
		"'Валютная облигация'",
		"'Классическая'",
		"'Не классифицирована'",
	} {
		if !strings.Contains(bondScreenView.Select, want) {
			t.Fatalf("v_bond_screen bond_category mapping missing %q:\n%s", want, bondScreenView.Select)
		}
	}
	idxStruct := strings.Index(bondScreenView.Select, "bond_type = 'Структурная облигация', 'Структурная'")
	idxConvert := strings.Index(bondScreenView.Select, "bond_type = 'Конвертируемая облигация', 'Конвертируемая'")
	idxPerpetual := strings.Index(bondScreenView.Select, "bond_subtype = 'Бессрочные', 'Бессрочная'")
	idxLinker := strings.Index(bondScreenView.Select, "bond_type = 'Линкер/облигация с индексируемым номиналом', 'Линкер'")
	idxClassic := strings.Index(bondScreenView.Select, "bond_type IN (")
	idxFallback := strings.Index(bondScreenView.Select, "'Не классифицирована') AS bond_category")
	if idxStruct < 0 || idxStruct >= idxConvert || idxConvert >= idxPerpetual || idxPerpetual >= idxLinker ||
		idxLinker >= idxClassic || idxClassic >= idxFallback {
		t.Fatalf("v_bond_screen mapping order changed: struct=%d convert=%d perpetual=%d linker=%d classic=%d fallback=%d",
			idxStruct, idxConvert, idxPerpetual, idxLinker, idxClassic, idxFallback)
	}
	if len(bondTopView.Tables) != 1 || bondTopView.Tables[0] != bondScreenView.Name {
		t.Fatalf("v_bond_top tables = %v", bondTopView.Tables)
	}
	for _, want := range []string{
		"PARTITION BY currency, credit_bucket, duration_bucket",
		"buy_yield_to_put_or_maturity DESC, turnover DESC, trade_count DESC, secid",
		"AS rank", "is_screenable = 1", "is_clean_structure = 1",
	} {
		if !strings.Contains(bondTopView.Select, want) {
			t.Fatalf("v_bond_top missing %q:\n%s", want, bondTopView.Select)
		}
	}
	for _, want := range []string{
		"cost_total_per_lot", "cost_clean_per_lot", "nkd_per_lot",
		"coupon_due_1d_per_lot", "coupon_due_7d_per_lot", "coupon_due_30d_per_lot",
		"principal_due_1d_per_lot", "record_date_not_collected",
		"bond_type", "bond_subtype", "bond_category",
		"current_yield", "avg_daily_turnover_7d",
	} {
		if !strings.Contains(bondCalculatorView.Select, want) {
			t.Fatalf("v_bond_calculator missing %q:\n%s", want, bondCalculatorView.Select)
		}
	}
	if !strings.Contains(vdoIssuerView.Select, "FROM v_bond_screen") || !strings.Contains(vdoIssuerView.Select, "board = 'TQCB'") {
		t.Fatalf("v_vdo_issuer must be TQCB filter over v_bond_screen:\n%s", vdoIssuerView.Select)
	}
	if len(bondScreenViewsList) != 4 {
		t.Fatalf("bondScreenViewsList = %d, want 4", len(bondScreenViewsList))
	}
}

func TestBondScreenViewsImporterRegistered(t *testing.T) {
	if got := (&bondScreenViews{}).Name(); got != "bond_screen_views" {
		t.Fatalf("Name() = %q", got)
	}
	var found int
	for _, stat := range chimport.Stats {
		if stat.Name() == "bond_screen_views" {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("bond_screen_views registered %d times, want 1", found)
	}
}
