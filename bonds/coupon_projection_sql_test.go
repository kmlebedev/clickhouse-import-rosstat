package bonds

import (
	"context"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

func TestCouponProjectionQueryContract(t *testing.T) {
	key := 16.0
	q := couponProjectionInsertQuery(couponProjectionQueryMeta{
		CalcDate: date(2026, time.December, 17), UpdatedAt: time.Date(2026, 12, 17, 20, 17, 0, 0, moscowLocation),
		CurrentKeyRate: &key, NextMeeting: date(2026, time.December, 18),
	})
	for _, want := range []string{
		"INSERT INTO bond_coupon_projection", "FROM bond_index_path FINAL", "toDate('2026-12-17')",
		"quantileExactInclusive(0.5)", "same_7", "compound", "bd_index", "high_error", "insufficient_history",
		"unsupported_base", "no_forecast", "0.75", "0.005", "index_window", "accrual", "path_conflict",
		"toDate('2026-12-18')", "toFloat64(16)",
	} {
		if !strings.Contains(q, want) {
			t.Fatalf("SQL does not contain %q", want)
		}
	}
	if strings.Contains(q, "median(") {
		t.Fatal("SQL must not use approximate median(")
	}
}

// --- паритет SQL ↔ оракул на одноразовой базе ---

type parityCouponRow struct {
	secid                                      string
	cashflow                                   time.Time
	face                                       float64
	base, lag, window, accrual, status, method string
	conflict                                   uint8
	spread, avg, rate, amount, fit, currentKey *float64
	history                                    uint8
	forecastRelease, nextMeeting               *time.Time
}

func parityWave(from, to time.Time, base, amp, period float64) []projectionPoint {
	return weekdaysPoints(from, to, func(d time.Time) float64 {
		return base + amp*math.Sin(float64(daysBetween(from, d))/period)
	})
}

func parityPath(t *testing.T, calc time.Time, withForecast bool) *indexPath {
	t.Helper()
	from := date(2024, time.June, 3)
	key := parityWave(from, calc, 16, 2, 30)
	ruonia := weekdaysPoints(from, calc, func(d time.Time) float64 {
		x := float64(daysBetween(from, d))
		return 16 + 2*math.Sin(x/30) - 0.2 + 0.5*math.Sin(x/7)
	})
	in := indexPathInput{
		CalcDate: calc, KeyRate: key, Ruonia: ruonia, Meetings: testCanonicalMeetings(),
		Futures: []keyRateFutureQuote{
			testFuture(date(2026, time.December, 18), 15.5, 10),
			testFuture(date(2027, time.February, 12), 15.0, 10),
		},
		End: date(2028, time.June, 30),
	}
	if withForecast {
		in.Forecast = &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0, 2028: 10.0}}
	}
	p, err := buildIndexPath(in)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

type parityBondSpec struct {
	secid, details string
	pct            *float64
	face           float64
	amort          []cashflowRow
	base           string
	window         string
	accrual        string
	spreads        []float64 // спред по известным периодам по кругу
	starts         []time.Time
	knownUntil     time.Time // периоды с концом ≤ knownUntil получают сумму
	startedAmount  bool      // купон с началом < calc и концом > calc получает известную сумму
}

func parityQuarters(from time.Time, n int) []time.Time {
	out := make([]time.Time, n)
	for i := range out {
		out[i] = from.AddDate(0, 3*i, 0)
	}
	return out
}

func (s parityBondSpec) bond(t *testing.T, p *indexPath, calc time.Time) projectionBond {
	t.Helper()
	rows := append([]cashflowRow(nil), s.amort...)
	for i := 0; i+1 < len(s.starts); i++ {
		start, end := s.starts[i], s.starts[i+1]
		known := !end.After(s.knownUntil) || (s.startedAmount && start.Before(calc) && end.After(calc))
		var amount *float64
		if known && len(s.spreads) > 0 {
			ws, we, ok := start, end, true
			switch s.window {
			case projectionWindowPrevious:
				if i == 0 {
					ok = false
				} else {
					ws, we = s.starts[i-1], start
				}
			case projectionWindowSame5, projectionWindowSame7:
				n := projectionWindowShift(s.window)
				var ok1, ok2 bool
				ws, ok1 = p.shiftBusinessDays(start, n)
				we, ok2 = p.shiftBusinessDays(end, n)
				ok = ok1 && ok2
			}
			if ok {
				avg, avgOK := p.windowRate(s.base, s.accrual, ws, we)
				if !avgOK {
					t.Fatalf("%s: window %s–%s outside path", s.secid, ws.Format(dateLayout), we.Format(dateLayout))
				}
				face := projectionFaceAtStart(calc, start, s.face, s.amort)
				v := face * (avg + s.spreads[i%len(s.spreads)]) / 100 * float64(daysBetween(start, end)) / 365
				amount = &v
			}
		}
		rows = append(rows, projectionCoupon(s.secid, end, start, amount))
	}
	return projectionBond{SecID: s.secid, FaceValue: s.face, CouponDetails: s.details, CouponPercent: s.pct, Rows: rows}
}

func parityBonds(t *testing.T, p *indexPath, calc time.Time) []projectionBond {
	t.Helper()
	q := parityQuarters(date(2025, time.March, 3), 10) // 2025-03-03 … 2027-06-03
	pct := 17.0
	amort := []cashflowRow{
		projectionAmort("AMORT", date(2026, time.March, 2), 250),
		projectionAmort("AMORT", date(2027, time.March, 3), 250),
	}
	fullAmort := []cashflowRow{ // остаток 1000 − Σ зависит от порядка суммирования (±1e-13)
		projectionAmort("FULLAM", date(2027, time.January, 15), 343.4),
		projectionAmort("FULLAM", date(2027, time.February, 15), 275.21),
		projectionAmort("FULLAM", date(2027, time.March, 3), 381.39),
	}
	specs := []parityBondSpec{
		{secid: "FULLAM", details: "Ключевая ставка", face: 1000, amort: fullAmort, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{1.1}, starts: q, knownUntil: calc},
		{secid: "KEY0", details: "Ключевая ставка", face: 1000, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{1.0}, starts: q, knownUntil: calc},
		{secid: "RUO7", details: "Ставка RUONIA", face: 1000, base: projectionBaseRuonia, window: projectionWindowSame7, accrual: projectionAccrualSimple, spreads: []float64{0.5}, starts: q, knownUntil: calc},
		{secid: "PREV", details: "Ставка RUONIA", face: 1000, base: projectionBaseRuonia, window: projectionWindowPrevious, accrual: projectionAccrualSimple, spreads: []float64{1.2}, starts: q, knownUntil: calc},
		{secid: "IDX", details: "Индекс RUONIA", face: 1000, base: projectionBaseRuonia, window: projectionWindowSame0, accrual: projectionAccrualCompound, spreads: []float64{0.3}, starts: q, knownUntil: calc},
		{secid: "AMORT", details: "Ключевая ставка", face: 750, amort: amort, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{2.0}, starts: q, knownUntil: calc},
		{secid: "EVEN4", details: "Ключевая ставка", face: 1000, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{0.9, 1.0, 1.2, 1.5}, starts: q[4:], knownUntil: calc},
		{secid: "ONE", details: "Ключевая ставка", face: 1000, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{1.3}, starts: q[6:], knownUntil: calc},
		{secid: "PCT", details: "Ключевая ставка", face: 1000, pct: &pct, starts: q[7:], knownUntil: calc},
		{secid: "CPI", details: "ИПЦ", face: 1000, starts: q[7:], knownUntil: calc},
		{secid: "NOISY", details: "Ключевая ставка", face: 1000, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{-4, 5, 0, 6}, starts: q, knownUntil: calc},
		{secid: "STARTED", details: "Ключевая ставка", face: 1000, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{0.8}, starts: q, knownUntil: calc, startedAmount: true},
		{secid: "EMPTY", details: "", face: 1000, base: projectionBaseKeyRate, window: projectionWindowSame0, accrual: projectionAccrualSimple, spreads: []float64{0.7}, starts: q, knownUntil: calc},
		{secid: "NOHIST", details: "Ключевая ставка", face: 1000, starts: q[7:], knownUntil: calc},
	}
	bonds := make([]projectionBond, 0, len(specs))
	for _, s := range specs {
		bonds = append(bonds, s.bond(t, p, calc))
	}
	return bonds
}

func parityOpen(t *testing.T) (context.Context, driver.Conn) {
	t.Helper()
	if os.Getenv("BOND_SQL_PARITY") != "1" {
		t.Skip("set BOND_SQL_PARITY=1 and CLICKHOUSE_URL for live SQL parity")
	}
	dsn := os.Getenv("CLICKHOUSE_URL")
	if dsn == "" {
		t.Fatal("CLICKHOUSE_URL is not set")
	}
	ctx := context.Background()
	options, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		t.Fatal("CLICKHOUSE_URL parse failed")
	}
	admin, err := clickhouse.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	db := fmt.Sprintf("bond_projection_parity_%d", time.Now().UnixNano())
	if err = admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+db) })
	opts := *options
	opts.Auth.Database = db
	conn, err := clickhouse.Open(&opts)
	if err != nil {
		t.Fatal(err)
	}
	if err = conn.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, conn
}

func parityLoadCashflows(t *testing.T, ctx context.Context, conn driver.Conn, bonds []projectionBond) {
	t.Helper()
	if err := conn.Exec(ctx, `CREATE TABLE v_bond_cashflow_calendar (
		secid String, face_value Float64, coupon_details String, coupon_percent Nullable(Float64),
		coupon_type String, kind String, date Date, period_start Nullable(Date), amount Nullable(Float64)
	) ENGINE = MergeTree ORDER BY (secid, date, kind)`); err != nil {
		t.Fatal(err)
	}
	batch, err := conn.PrepareBatch(ctx, "INSERT INTO v_bond_cashflow_calendar")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range bonds {
		for _, r := range b.Rows {
			if err = batch.Append(b.SecID, b.FaceValue, b.CouponDetails, b.CouponPercent, "floating", r.Kind,
				r.CashflowDate, nullableTime(r.PeriodStart), r.Amount); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err = batch.Send(); err != nil {
		t.Fatal(err)
	}
}

func parityReadRows(t *testing.T, ctx context.Context, conn driver.Conn, calc time.Time) []parityCouponRow {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT secid, cashflow_date, face_value, base_index, lag_mode, index_window, accrual,
       path_conflict, spread_pp, index_avg_pct, projected_rate_pct, projected_amount, history_periods, fit_error_pp,
       status, method, forecast_release_date, current_key_rate, next_meeting_date
FROM bond_coupon_projection FINAL WHERE date = ? ORDER BY secid, cashflow_date`, calc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []parityCouponRow
	for rows.Next() {
		var r parityCouponRow
		if err = rows.Scan(&r.secid, &r.cashflow, &r.face, &r.base, &r.lag, &r.window, &r.accrual, &r.conflict,
			&r.spread, &r.avg, &r.rate, &r.amount, &r.history, &r.fit, &r.status, &r.method,
			&r.forecastRelease, &r.currentKey, &r.nextMeeting); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func parityFloatEqual(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return math.Abs(*a-*b) <= 1e-6*math.Max(1, math.Abs(*b))
}

func parityRunAndCompare(t *testing.T, ctx context.Context, conn driver.Conn, calc time.Time, p *indexPath,
	bonds []projectionBond) []bondCouponProjectionRow {
	t.Helper()
	updatedAt := time.Date(calc.Year(), calc.Month(), calc.Day(), 20, 17, 0, 0, moscowLocation)
	if _, err := writeIndexPath(ctx, conn, p, updatedAt); err != nil {
		t.Fatal(err)
	}
	if err := conn.Exec(ctx, fmt.Sprintf(bondCouponProjectionDdl, bondCouponProjectionTable)); err != nil {
		t.Fatal(err)
	}
	if err := conn.Exec(ctx, couponProjectionInsertQuery(couponProjectionQueryMeta{
		CalcDate: calc, UpdatedAt: updatedAt, CurrentKeyRate: p.CurrentKeyRate, NextMeeting: p.NextMeeting,
	})); err != nil {
		t.Fatalf("projection SQL failed: %v", err)
	}
	got := parityReadRows(t, ctx, conn, calc)
	want := projectFloatingCoupons(couponProjectionInput{CalcDate: calc, Bonds: bonds, Path: p,
		HasForecast: !p.ForecastRelease.IsZero(), Extended: true}, updatedAt)
	sort.Slice(want, func(i, j int) bool {
		if want[i].SecID != want[j].SecID {
			return want[i].SecID < want[j].SecID
		}
		return want[i].CashflowDate.Before(want[j].CashflowDate)
	})
	if len(got) != len(want) {
		t.Fatalf("rows: sql %d, oracle %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		key := w.SecID + " " + w.CashflowDate.Format(dateLayout)
		if g.secid != w.SecID || g.cashflow.Format(dateLayout) != w.CashflowDate.Format(dateLayout) {
			t.Fatalf("row %d: sql %s %s, oracle %s", i, g.secid, g.cashflow.Format(dateLayout), key)
		}
		if g.status != w.Status || g.base != w.BaseIndex || g.window != w.Window || g.accrual != w.Accrual ||
			g.lag != w.LagMode || g.history != w.HistoryPeriods || g.method != w.Method ||
			(g.conflict == 1) != w.PathConflict {
			t.Fatalf("%s: sql %s/%s/%s/%s/%s h=%d m=%s c=%d, oracle %s/%s/%s/%s/%s h=%d m=%s c=%v", key,
				g.status, g.base, g.window, g.accrual, g.lag, g.history, g.method, g.conflict,
				w.Status, w.BaseIndex, w.Window, w.Accrual, w.LagMode, w.HistoryPeriods, w.Method, w.PathConflict)
		}
		if !parityFloatEqual(&g.face, &w.FaceValue) || !parityFloatEqual(g.spread, w.SpreadPP) ||
			!parityFloatEqual(g.avg, w.IndexAvgPct) || !parityFloatEqual(g.rate, w.ProjectedRatePct) ||
			!parityFloatEqual(g.amount, w.ProjectedAmount) || !parityFloatEqual(g.fit, w.FitErrorPP) ||
			!parityFloatEqual(g.currentKey, w.CurrentKeyRate) {
			t.Fatalf("%s: numbers differ: sql face=%v spread=%v avg=%v rate=%v amount=%v fit=%v; oracle face=%v spread=%v avg=%v rate=%v amount=%v fit=%v",
				key, g.face, deref(g.spread), deref(g.avg), deref(g.rate), deref(g.amount), deref(g.fit),
				w.FaceValue, deref(w.SpreadPP), deref(w.IndexAvgPct), deref(w.ProjectedRatePct), deref(w.ProjectedAmount), deref(w.FitErrorPP))
		}
		if (g.forecastRelease == nil) != w.ForecastReleaseDate.IsZero() || (g.nextMeeting == nil) != w.NextMeetingDate.IsZero() {
			t.Fatalf("%s: dates differ: sql forecast=%v next=%v, oracle %v %v", key, g.forecastRelease, g.nextMeeting,
				w.ForecastReleaseDate, w.NextMeetingDate)
		}
	}
	return want
}

func deref(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}

func TestCouponProjectionSQLParityLive(t *testing.T) {
	ctx, conn := parityOpen(t)
	calc := date(2026, time.December, 17)
	p := parityPath(t, calc, true)
	bonds := parityBonds(t, p, calc)
	parityLoadCashflows(t, ctx, conn, bonds)
	want := parityRunAndCompare(t, ctx, conn, calc, p, bonds)

	// Фикстура должна реально задевать ветки: окна, начисление, статусы.
	seen := map[string]bool{}
	for _, w := range want {
		seen[w.Status] = true
		seen[w.SecID+":"+w.Window+":"+w.Accrual] = true
	}
	for _, need := range []string{
		projectionStatusOK, projectionStatusUnsupportedBase, projectionStatusInsufficientHistory, projectionStatusHighError,
		"RUO7:same_7:simple", "IDX:same_0:compound", "PREV:previous:simple",
	} {
		if !seen[need] {
			t.Fatalf("fixture does not exercise %q (seen %v)", need, seen)
		}
	}

	// Без прогноза ЦБ: все строки no_forecast.
	calc2 := date(2026, time.December, 16)
	p2 := parityPath(t, calc2, false)
	noForecast := parityRunAndCompare(t, ctx, conn, calc2, p2, parityBonds(t, p2, calc2))
	for _, w := range noForecast {
		if w.Status != projectionStatusNoForecast {
			t.Fatalf("without forecast row %s %s status %s", w.SecID, w.CashflowDate.Format(dateLayout), w.Status)
		}
	}
}
