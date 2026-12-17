package bonds

import (
	"math"
	"strings"
	"testing"
	"time"
)

var macroRegimeColumns = []string{
	"month", "date", "term_premium_10y", "term_premium_5y", "term_premium_2y", "expected_10y", "ofz_10y",
	"held_share_10y", "forecast_horizon_year", "ofz_1y", "slope_10y_1y_pp", "ofz_10y_minus_key_rate_pp",
	"real_yield_10y_pp", "key_rate", "inflation_yoy", "infl_exp_households", "cbr_cpi_next_year_mid",
	"cbr_cpi_revision_3m_pp", "cbr_key_rate_next_year_mid", "cbr_key_rate_revision_3m_pp", "futures_vs_forecast_pp",
	"auction_placed_bn", "auction_demand_to_placed", "auction_cutoff_minus_secondary_pp",
}

var macroRegimeDynamicMetrics = []string{"term_premium_10y", "slope_10y_1y_pp", "real_yield_10y_pp", "inflation_yoy",
	"infl_exp_households", "auction_cutoff_minus_secondary_pp"}

func TestMacroRegimeViewContract(t *testing.T) {
	sql := vOfzMacroRegime.Select
	for _, want := range []string{
		"toDate('2013-09-01')", "ofz_term_premium FINAL", "v_ofz_signal", "name = 'ожидаемая инфляция'",
		"format = 'Аукцион'", "paper_type = 'ОФЗ-ПД'", "addMonths(", "lagInFrame(",
		"UNBOUNDED PRECEDING AND CURRENT ROW", ">= 12", "> 10", "join_use_nulls = 1",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("view SQL does not contain %q", want)
		}
	}
	if strings.Contains(sql, "UNBOUNDED FOLLOWING") {
		t.Fatal("view SQL looks ahead (UNBOUNDED FOLLOWING)")
	}
	if vOfzMacroRegime.Name != "v_ofz_macro_regime" || vOfzMacroRegime.Comment == "" {
		t.Fatalf("view name/comment = %q / %q", vOfzMacroRegime.Name, vOfzMacroRegime.Comment)
	}
	all := append([]string(nil), macroRegimeColumns...)
	for _, m := range macroRegimeDynamicMetrics {
		all = append(all, m+"_chg_3m", m+"_pctl")
	}
	for _, c := range all {
		if vOfzMacroRegime.Columns[c] == "" {
			t.Fatalf("column %q has no comment", c)
		}
		if !strings.Contains(sql, " AS "+c) && !strings.Contains(sql, c+",") && !strings.Contains(sql, c+"\n") {
			t.Fatalf("column %q is not selected", c)
		}
	}
	if !strings.Contains(vOfzMacroRegime.Comment, "без as-of") {
		t.Fatal("view comment must carry the calendar as-of caveat")
	}
}

type macroRegimeLiveRow struct {
	month                              time.Time
	tp10, slope, slopeChg, slopePctl   *float64
	tp10Pctl, ofz10, ofz1, keyRevision *float64
	signalAge                          *int64
	keyRate                            *float64
}

func TestMacroRegimeViewLive(t *testing.T) {
	ctx, conn := liveOpenEnv(t, "OFZ_REGIME_LIVE")
	rows, err := conn.Query(ctx, `SELECT r.month, r.term_premium_10y, r.slope_10y_1y_pp, r.slope_10y_1y_pp_chg_3m,
       r.slope_10y_1y_pp_pctl, r.term_premium_10y_pctl, r.ofz_10y, r.ofz_1y, r.cbr_key_rate_revision_3m_pp,
       toInt64(dateDiff('day', s.last_signal, r.date)) AS signal_age, r.key_rate
FROM v_ofz_macro_regime AS r
LEFT JOIN (SELECT toStartOfMonth(date) AS month, max(date) AS last_signal FROM v_ofz_signal GROUP BY month) AS s
  ON s.month = r.month
ORDER BY r.month SETTINGS join_use_nulls = 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var got []macroRegimeLiveRow
	for rows.Next() {
		var r macroRegimeLiveRow
		if err = rows.Scan(&r.month, &r.tp10, &r.slope, &r.slopeChg, &r.slopePctl, &r.tp10Pctl, &r.ofz10, &r.ofz1,
			&r.keyRevision, &r.signalAge, &r.keyRate); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 || got[0].month.Format(dateLayout) != "2013-09-01" {
		t.Fatalf("first month wrong (rows=%d), want 2013-09-01", len(got))
	}
	byMonth := map[string]macroRegimeLiveRow{}
	nonNullSlope := 0
	for i, r := range got {
		if i > 0 && r.month.Format("2006-01") != got[i-1].month.AddDate(0, 1, 0).Format("2006-01") {
			t.Fatalf("months not contiguous at %s", r.month.Format(dateLayout))
		}
		byMonth[r.month.Format("2006-01")] = r
		if r.month.Format(dateLayout) < termPremiumStart.Format(dateLayout) && r.tp10 != nil {
			t.Fatalf("term premium before 2024-02 at %s", r.month.Format(dateLayout))
		}
		for _, p := range []*float64{r.slopePctl, r.tp10Pctl} {
			if p != nil && (*p < 0 || *p > 100) {
				t.Fatalf("percentile %v out of [0,100] at %s", *p, r.month.Format(dateLayout))
			}
		}
		if r.slope != nil {
			nonNullSlope++
			if nonNullSlope < 12 && r.slopePctl != nil {
				t.Fatalf("slope percentile set on point %d at %s, want NULL under 12 points", nonNullSlope, r.month.Format(dateLayout))
			}
		}
	}
	for _, m := range []string{"2024-06", "2025-06", "2026-06"} {
		if byMonth[m].tp10 == nil && byMonth[m].ofz10 != nil {
			t.Fatalf("term premium missing at %s while КБД is present", m)
		}
	}
	nov, aug := byMonth["2026-11"], byMonth["2026-08"]
	if nov.slope != nil && aug.slope != nil {
		if nov.slopeChg == nil || math.Abs(*nov.slopeChg-(*nov.slope-*aug.slope)) > 1e-9 {
			t.Fatalf("slope chg_3m at 2026-11 = %v, want %v", nov.slopeChg, *nov.slope-*aug.slope)
		}
	}
	oct := byMonth["2026-10"]
	if nov.keyRevision != nil && oct.keyRevision != nil && (*nov.keyRevision == 0) != (*oct.keyRevision == 0) {
		t.Fatalf("key-rate revision blinks: 2026-10 %v, 2026-11 %v", *oct.keyRevision, *nov.keyRevision)
	}
	feb22 := byMonth["2022-02"]
	if feb22.keyRate == nil || *feb22.keyRate != 20 {
		t.Fatalf("key_rate at 2022-02-28 = %v, want 20 (decision of 2022-02-28, КБД last on 02-25)", feb22.keyRate)
	}
	for _, r := range got {
		if r.signalAge != nil && *r.signalAge > termPremiumMaxZcycAgeDays && r.ofz1 != nil {
			t.Fatalf("curve column set at %s with КБД %d days old", r.month.Format(dateLayout), *r.signalAge)
		}
	}
}

// TestMacroRegimeViewFreshnessFixes: ключевая ставка — на дату снимка из v_cbr_macro, ИПЦ и снимок
// премии подчиняются правилу свежести, январское удержание текущего года описано в комментариях.
func TestMacroRegimeViewFreshnessFixes(t *testing.T) {
	sql := vOfzMacroRegime.Select
	for _, want := range []string{
		"FROM v_cbr_macro WHERE series = 'cbr_key_rate'",
		"if(dateDiff('day', s.sdate, g.date) > 10, NULL, s.inflation_yoy) AS inflation_yoy",
		"dateDiff('day', tp.date, g.date) > 10",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("view SQL does not contain %q", want)
		}
	}
	if !strings.Contains(vOfzMacroRegime.Comment, "январ") {
		t.Fatal("view comment must describe the January current-year hold jump")
	}
	if !strings.Contains(vOfzMacroRegime.Columns["futures_vs_forecast_pp"], "до конца текущего года") {
		t.Fatalf("futures_vs_forecast_pp comment must say what it compares: %q", vOfzMacroRegime.Columns["futures_vs_forecast_pp"])
	}
}

// TestMacroRegimeGridWeekendFirst: суббота 1-го — у текущего месяца ещё нет будних дней, строки нет;
// вторник 3-го — строка текущего месяца на сегодня.
func TestMacroRegimeGridWeekendFirst(t *testing.T) {
	ctx, conn := liveOpenEnv(t, "OFZ_REGIME_LIVE")
	for _, tc := range []struct{ today, wantMonth, wantDate string }{
		{"2026-08-01", "2026-07-01", "2026-07-31"},
		{"2026-11-01", "2026-10-01", "2026-10-30"},
		{"2026-11-03", "2026-11-01", "2026-11-03"},
	} {
		var month, day time.Time
		var n int64
		q := "SELECT argMax(month, month), argMax(date, month), count() - uniqExact(date) FROM (" +
			macroRegimeGridSQL("toDate('"+tc.today+"')") + ")"
		if err := conn.QueryRow(ctx, q).Scan(&month, &day, &n); err != nil {
			t.Fatal(err)
		}
		if month.Format(dateLayout) != tc.wantMonth || day.Format(dateLayout) != tc.wantDate || n != 0 {
			t.Fatalf("today %s: last row %s/%s, duplicate dates %d; want %s/%s, 0", tc.today,
				month.Format(dateLayout), day.Format(dateLayout), n, tc.wantMonth, tc.wantDate)
		}
	}
}
