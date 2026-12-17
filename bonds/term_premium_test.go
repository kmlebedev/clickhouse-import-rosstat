package bonds

import (
	"math"
	"testing"
	"time"
)

func TestTermPremiumSnapshotDates(t *testing.T) {
	got := termPremiumSnapshotDates(date(2024, time.February, 1), date(2024, time.June, 12))
	want := []time.Time{
		date(2024, time.February, 29), date(2024, time.March, 29), date(2024, time.April, 30),
		date(2024, time.May, 31), date(2024, time.June, 12),
	}
	if len(got) != len(want) {
		t.Fatalf("snapshots = %v, want %v", got, want)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("snapshot %d = %s, want %s", i, got[i].Format(dateLayout), want[i].Format(dateLayout))
		}
	}
	sat := termPremiumSnapshotDates(date(2024, time.February, 1), date(2024, time.June, 15))
	if last := sat[len(sat)-1]; !last.Equal(date(2024, time.June, 14)) {
		t.Fatalf("today on Saturday → last snapshot %s, want Friday 2024-06-14", last.Format(dateLayout))
	}
}

func termPremiumConstantPath(t *testing.T, calc time.Time, rate float64, years int) *indexPath {
	t.Helper()
	key := weekdaysPoints(calc.AddDate(-1, 0, 0), calc, func(time.Time) float64 { return rate })
	p, err := buildIndexPath(indexPathInput{CalcDate: calc, KeyRate: key, Ruonia: key,
		End: calc.AddDate(years, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestExpectedEffectiveYieldConstantRate(t *testing.T) {
	calc := date(2026, time.December, 16)
	p := termPremiumConstantPath(t, calc, 16, 10)
	s := calc.AddDate(0, 0, 1)
	got, ok := p.expectedEffectiveYield(s, s.AddDate(10, 0, 0))
	want := (math.Pow(1+0.16/365, 365) - 1) * 100
	if !ok || !almostEqual(got, want, 1e-9) {
		t.Fatalf("expected yield = %v (ok=%v), want %v", got, ok, want)
	}
	if _, ok = p.expectedEffectiveYield(s, s.AddDate(11, 0, 0)); ok {
		t.Fatal("window past the path end must not be ok")
	}
}

func TestTermPremiumHeldShare(t *testing.T) {
	calc := date(2026, time.December, 16)
	s := calc.AddDate(0, 0, 1)
	e := s.AddDate(10, 0, 0)
	d := float64(daysBetween(s, e))
	want := (d - float64(daysBetween(s, date(2030, time.January, 1)))) / d
	if got := termPremiumHeldShare(calc, 10, 2029); !almostEqual(got, want, 1e-12) {
		t.Fatalf("held share = %v, want %v", got, want)
	}
	if got := termPremiumHeldShare(calc, 1, 2029); got != 0 {
		t.Fatalf("1y held share = %v, want 0", got)
	}
}

func termPremiumTestForecast() *keyRateForecast {
	return &keyRateForecast{ReleaseDate: date(2026, time.October, 23), Years: map[int]float64{2027: 15, 2028: 15, 2029: 15}}
}

func termPremiumTestPaths(t *testing.T, calc time.Time, futures []keyRateFutureQuote) (*indexPath, *indexPath) {
	t.Helper()
	key := weekdaysPoints(calc.AddDate(-1, 0, 0), calc, func(time.Time) float64 { return 15 })
	in := indexPathInput{CalcDate: calc, KeyRate: key, Ruonia: key, Meetings: testCanonicalMeetings(),
		Futures: futures, Forecast: termPremiumTestForecast(), End: calc.AddDate(10, 0, 1)}
	withFutures, err := buildIndexPath(in)
	if err != nil {
		t.Fatal(err)
	}
	in.Futures = nil
	cbrOnly, err := buildIndexPath(in)
	if err != nil {
		t.Fatal(err)
	}
	return withFutures, cbrOnly
}

func termPremiumRowFor(t *testing.T, rows []termPremiumRow, tenor uint8) termPremiumRow {
	t.Helper()
	for _, r := range rows {
		if r.Tenor == tenor {
			return r
		}
	}
	t.Fatalf("no row for tenor %d in %+v", tenor, rows)
	return termPremiumRow{}
}

func TestTermPremiumRowsStaleZcycIsNull(t *testing.T) {
	calc := date(2026, time.December, 16)
	withFutures, cbrOnly := termPremiumTestPaths(t, calc, nil)
	stale := map[int]zcycPoint{10: {Tenor: 10, Date: calc.AddDate(0, 0, -11), Yield: 16.8}}
	row := termPremiumRowFor(t, termPremiumRows(calc, withFutures, cbrOnly, termPremiumTestForecast(), stale), 10)
	if row.ZcycYield != nil || row.TermPremium != nil || row.ZcycDate == nil {
		t.Fatalf("stale zcyc row = %+v, want NULL yield/premium and a zcyc date", row)
	}
	fresh := map[int]zcycPoint{10: {Tenor: 10, Date: calc.AddDate(0, 0, -10), Yield: 16.8}}
	row = termPremiumRowFor(t, termPremiumRows(calc, withFutures, cbrOnly, termPremiumTestForecast(), fresh), 10)
	if row.TermPremium == nil || !almostEqual(*row.TermPremium, 16.8-row.ExpectedYield, 1e-12) {
		t.Fatalf("fresh zcyc row = %+v, want premium = 16.8 − expected", row)
	}
	if !row.Month.Equal(date(2026, time.December, 1)) || row.ForecastHorizonYear != 2029 ||
		!row.ForecastRelease.Equal(date(2026, time.October, 23)) {
		t.Fatalf("row metadata = %+v", row)
	}
	if len(termPremiumRows(calc, withFutures, cbrOnly, termPremiumTestForecast(), fresh)) != len(termPremiumTenors) {
		t.Fatal("want one row per tenor")
	}
}

func TestTermPremiumRowsFuturesVsCBR(t *testing.T) {
	calc := date(2026, time.December, 16)
	withFutures, cbrOnly := termPremiumTestPaths(t, calc, []keyRateFutureQuote{
		testFuture(date(2026, time.December, 18), 13.0, 10),
	})
	row := termPremiumRowFor(t, termPremiumRows(calc, withFutures, cbrOnly, termPremiumTestForecast(), nil), 1)
	if !(row.ExpectedYield < row.ExpectedYieldCBR) || row.FuturesUsed < 1 {
		t.Fatalf("with futures 13 vs forecast 15: row = %+v, want expected < cbr and futures_used ≥ 1", row)
	}
	plainFutures, plainCBR := termPremiumTestPaths(t, calc, nil)
	plain := termPremiumRowFor(t, termPremiumRows(calc, plainFutures, plainCBR, termPremiumTestForecast(), nil), 1)
	if plain.ExpectedYield != plain.ExpectedYieldCBR || plain.FuturesUsed != 0 {
		t.Fatalf("without futures: row = %+v, want equal yields and futures_used 0", plain)
	}
}

func TestTermPremiumSnapshotsSkipWithoutForecast(t *testing.T) {
	rows := []keyRateForecastRow{{ReleaseDate: date(2024, time.February, 16), Year: 2024, Lo: 15, Hi: 16}}
	if f := selectLatestKeyRateForecast(rows, date(2024, time.January, 31)); f != nil {
		t.Fatalf("forecast before first release = %+v, want nil", f)
	}
	calc := date(2026, time.December, 16)
	withFutures, cbrOnly := termPremiumTestPaths(t, calc, nil)
	if got := termPremiumRows(calc, withFutures, cbrOnly, nil, nil); len(got) != 0 {
		t.Fatalf("rows without forecast = %d, want 0", len(got))
	}
}
