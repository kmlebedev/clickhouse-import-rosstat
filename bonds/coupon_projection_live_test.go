package bonds

import (
	"context"
	"math"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Живая приёмка пункта 1.15 на рабочей базе (только чтение): BOND_PROJECTION_LIVE=1, CLICKHOUSE_URL.

func liveOpen(t *testing.T) (context.Context, driver.Conn) {
	t.Helper()
	return liveOpenEnv(t, "BOND_PROJECTION_LIVE")
}

// liveOpenEnv — подключение к рабочей базе для живых проверок под флагом env=1 (только чтение).
func liveOpenEnv(t *testing.T, env string) (context.Context, driver.Conn) {
	t.Helper()
	if os.Getenv(env) != "1" {
		t.Skipf("set %s=1 and CLICKHOUSE_URL for live checks", env)
	}
	dsn := os.Getenv("CLICKHOUSE_URL")
	if dsn == "" {
		t.Fatal("CLICKHOUSE_URL is not set")
	}
	options, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		t.Fatal("CLICKHOUSE_URL parse failed")
	}
	conn, err := clickhouse.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = conn.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, conn
}

type backtestStats struct {
	n                int
	median, p90, max float64
	errors           map[string]float64
}

func quantileSorted(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}

// holdOutBacktest убирает последний известный купон из калибровки и предсказывает его ставку по
// фактическому индексу (окно в прошлом): проверяет выбор окна и начисления, не траекторию.
func holdOutBacktest(bonds []projectionBond, path *indexPath, calc time.Time, extended bool) backtestStats {
	stats := backtestStats{errors: map[string]float64{}}
	var errs []float64
	for _, bond := range bonds {
		coupons := projectionCouponRows(bond.Rows)
		var knownIdx []int
		for i, c := range coupons {
			if c.Amount != nil && *c.Amount > 0 && !dateOnly(c.CashflowDate).After(calc) {
				knownIdx = append(knownIdx, i)
			}
		}
		if len(knownIdx) < 3 {
			continue
		}
		last := coupons[knownIdx[len(knownIdx)-1]]
		start, end := dateOnly(last.PeriodStart), dateOnly(last.CashflowDate)
		held := bond
		held.Rows = make([]cashflowRow, 0, len(bond.Rows))
		for _, r := range bond.Rows {
			if r.Kind == "coupon" && dateOnly(r.CashflowDate).Equal(end) {
				r.Amount = nil
			}
			held.Rows = append(held.Rows, r)
		}
		model, _, ok := buildProjectionModel(held, path, calc, extended)
		if !ok || model.method != projectionMethodHistory {
			continue
		}
		var prev *projectionPeriodDates
		if model.window == projectionWindowPrevious {
			ps, pe, found := projectionPreviousWindow(coupons, start, end)
			if !found {
				continue
			}
			prev = &projectionPeriodDates{start: ps, end: pe}
		}
		ws, we, ok := projectionWindowBounds(path, model.window, start, end, prev)
		if !ok {
			continue
		}
		avg, ok := path.windowRate(model.base, model.accrual, ws, we)
		if !ok {
			continue
		}
		face := projectionFaceAtStart(calc, start, bond.FaceValue, bond.Rows)
		if face <= 0 {
			continue
		}
		actual := projectionPeriodRate(projectionPeriod{start: start, end: end, amount: *last.Amount, face: face})
		e := math.Abs(avg + model.spread - actual)
		errs = append(errs, e)
		stats.errors[bond.SecID] = e
	}
	sort.Float64s(errs)
	stats.n = len(errs)
	stats.median = quantileSorted(errs, 0.5)
	stats.p90 = quantileSorted(errs, 0.9)
	if len(errs) > 0 {
		stats.max = errs[len(errs)-1]
	}
	return stats
}

func TestCouponProjectionBacktestLive(t *testing.T) {
	ctx, conn := liveOpen(t)
	calc := dateOnly(time.Now().In(moscowLocation))
	bonds, err := readProjectionBonds(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	path, err := buildIndexPathFromDB(ctx, conn, calc)
	if err != nil {
		t.Fatal(err)
	}
	ext := holdOutBacktest(bonds, path, calc, true)
	old := holdOutBacktest(bonds, path, calc, false)
	t.Logf("backtest 1.15 (extended): n=%d median=%.4f p90=%.4f max=%.4f п.п.", ext.n, ext.median, ext.p90, ext.max)
	t.Logf("backtest 1.14 candidates: n=%d median=%.4f p90=%.4f max=%.4f п.п.", old.n, old.median, old.p90, old.max)
	if ext.n == 0 {
		t.Fatal("backtest has no bonds")
	}
	var commonExt, commonOld []float64
	for secid, e := range ext.errors {
		if o, ok := old.errors[secid]; ok {
			commonExt = append(commonExt, e)
			commonOld = append(commonOld, o)
		}
	}
	sort.Float64s(commonExt)
	sort.Float64s(commonOld)
	t.Logf("backtest common set: n=%d median 1.15=%.4f 1.14=%.4f, p90 1.15=%.4f 1.14=%.4f п.п.", len(commonExt),
		quantileSorted(commonExt, 0.5), quantileSorted(commonOld, 0.5), quantileSorted(commonExt, 0.9), quantileSorted(commonOld, 0.9))
	if quantileSorted(commonExt, 0.5) > quantileSorted(commonOld, 0.5)+1e-9 {
		t.Fatal("median error on the common set is worse than 1.14 candidates")
	}
	if ext.median > 0.25 {
		t.Fatalf("median error %.4f > 0.25 п.п.", ext.median)
	}
	if ext.median > old.median+1e-9 {
		t.Fatalf("median error %.4f worse than 1.14 candidates %.4f", ext.median, old.median)
	}
	for _, secid := range []string{"SU29023RMFS7", "SU29024RMFS5", "SU29010RMFS4"} {
		e, ok := ext.errors[secid]
		if !ok {
			t.Logf("control %s: not in backtest", secid)
			continue
		}
		t.Logf("control %s: error %.4f п.п. (1.14: %.4f)", secid, e, old.errors[secid])
		if e > 0.1 {
			t.Fatalf("control %s error %.4f > 0.1 п.п.", secid, e)
		}
	}
}

// TestIndexPathQualityLive сравнивает среднюю ставку новой траектории и траектории 1.14 за
// следующие 3 и 6 месяцев с фактом на прошлых датах расчёта; порога нет — только протокол.
func TestIndexPathQualityLive(t *testing.T) {
	ctx, conn := liveOpen(t)
	today := dateOnly(time.Now().In(moscowLocation))
	var firstFutures time.Time
	if err := conn.QueryRow(ctx, `SELECT min(date) FROM keyrate_futures`).Scan(&firstFutures); err != nil {
		t.Skipf("keyrate_futures unavailable: %v", err)
	}
	keyAll, _, err := readProjectionMacro(ctx, conn, today)
	if err != nil {
		t.Fatal(err)
	}
	meetings, err := readKeyRateMeetings(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	for _, horizon := range []int{3, 6} {
		var newErr, oldErr float64
		var n int
		for m := time.Date(firstFutures.Year(), firstFutures.Month(), 1, 0, 0, 0, 0, time.UTC); !m.AddDate(0, horizon, 0).After(today); m = m.AddDate(0, 1, 0) {
			calc := m
			for !isWeekday(calc) {
				calc = calc.AddDate(0, 0, 1)
			}
			if calc.Before(dateOnly(firstFutures)) {
				continue
			}
			end := calc.AddDate(0, horizon, 0)
			actual, ok := averageActual(keyAll, calc.AddDate(0, 0, 1), end)
			if !ok {
				continue
			}
			p, err := buildIndexPathFromDB(ctx, conn, calc)
			if err != nil {
				t.Fatal(err)
			}
			newAvg, ok := p.windowRate(projectionBaseKeyRate, projectionAccrualSimple, calc.AddDate(0, 0, 1), end)
			if !ok {
				continue
			}
			forecastRows, err := readKeyRateForecastRows(ctx, conn, calc)
			if err != nil {
				t.Fatal(err)
			}
			var next time.Time
			for _, d := range meetings {
				if d.After(calc) {
					next = d
					break
				}
			}
			legacy := computeKeyRatePath(calc, keyAll, *p.CurrentKeyRate, next, selectLatestKeyRateForecast(forecastRows, calc))
			var sum float64
			days := 0
			for d := calc.AddDate(0, 0, 1); d.Before(end); d = d.AddDate(0, 0, 1) {
				sum += legacy.valueOn(d)
				days++
			}
			oldAvg := sum / float64(days)
			t.Logf("calc %s +%dm: actual %.3f, 1.15 %.3f, 1.14 %.3f", calc.Format(dateLayout), horizon, actual, newAvg, oldAvg)
			newErr += math.Abs(newAvg - actual)
			oldErr += math.Abs(oldAvg - actual)
			n++
		}
		if n == 0 {
			t.Logf("horizon %dm: no calc dates with futures history and realised outcome (futures since %s)",
				horizon, firstFutures.Format(dateLayout))
			continue
		}
		t.Logf("horizon %dm: n=%d mean abs error 1.15=%.3f п.п., 1.14=%.3f п.п.", horizon, n, newErr/float64(n), oldErr/float64(n))
	}
}

// averageActual — средняя фактическая ставка по календарным дням [start, end); false, если факт
// не покрывает конец окна.
func averageActual(points []projectionPoint, start, end time.Time) (float64, bool) {
	if len(points) == 0 || points[len(points)-1].Date.Before(dateOnly(end).AddDate(0, 0, -7)) {
		return 0, false
	}
	var sum float64
	n := 0
	for d := start; d.Before(end); d = d.AddDate(0, 0, 1) {
		v, ok := projectionActualAt(points, d)
		if !ok {
			return 0, false
		}
		sum += v
		n++
	}
	return sum / float64(n), n > 0
}
