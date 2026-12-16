package bonds

import (
	"math"
	"testing"
	"time"
)

func testCanonicalMeetings() []time.Time {
	return []time.Time{
		date(2026, time.October, 23), date(2026, time.December, 18),
		date(2027, time.February, 12), date(2027, time.March, 19), date(2027, time.April, 30),
		date(2027, time.June, 11), date(2027, time.July, 23), date(2027, time.September, 10),
		date(2027, time.October, 22), date(2027, time.December, 17),
	}
}

func testFuture(decision time.Time, settle float64, oi uint64) keyRateFutureQuote {
	return keyRateFutureQuote{SecID: "KK" + decision.Format("0102"), DecisionDate: decision,
		TradeDate: date(2026, time.December, 17), Settle: settle, OpenPosition: oi}
}

func stepsYearAverage(steps []keyRateStep, currentKey float64, year int) float64 {
	var sum float64
	var n int
	for d := date(year, time.January, 1); d.Year() == year; d = d.AddDate(0, 0, 1) {
		level, _, _ := stepLevelOn(steps, currentKey, d)
		sum += level
		n++
	}
	return sum / float64(n)
}

func findStep(steps []keyRateStep, effective time.Time) (keyRateStep, bool) {
	for _, s := range steps {
		if s.Effective.Equal(effective) {
			return s, true
		}
	}
	return keyRateStep{}, false
}

func TestNextWeekday(t *testing.T) {
	if got := nextWeekday(date(2026, time.December, 18)); !got.Equal(date(2026, time.December, 21)) {
		t.Fatalf("nextWeekday(Fri 2026-12-18) = %s, want 2026-12-21", got.Format(dateLayout))
	}
	if got := nextWeekday(date(2026, time.December, 16)); !got.Equal(date(2026, time.December, 17)) {
		t.Fatalf("nextWeekday(Wed 2026-12-16) = %s, want 2026-12-17", got.Format(dateLayout))
	}
}

func TestFutureMeetingsSynthetic(t *testing.T) {
	calc := date(2026, time.December, 17)
	until := date(2029, time.June, 30)
	got := futureMeetings(calc, testCanonicalMeetings(), until)
	if len(got) == 0 || !got[0].Date.Equal(date(2026, time.December, 18)) || got[0].Synthetic {
		t.Fatalf("first meeting = %+v, want canonical 2026-12-18", got)
	}
	template := map[time.Month]int{}
	for _, d := range testCanonicalMeetings() {
		if d.Year() == 2027 {
			template[d.Month()] = d.Day()
		}
	}
	var n2027, n2028 int
	for _, m := range got {
		if m.Date.Before(calc) {
			t.Fatalf("meeting %s before calc date", m.Date.Format(dateLayout))
		}
		if m.Date.After(until) {
			t.Fatalf("meeting %s after until", m.Date.Format(dateLayout))
		}
		switch m.Date.Year() {
		case 2027:
			n2027++
			if m.Synthetic {
				t.Fatalf("2027 meeting %s marked synthetic", m.Date.Format(dateLayout))
			}
		case 2028, 2029:
			if !m.Synthetic {
				t.Fatalf("%s meeting must be synthetic", m.Date.Format(dateLayout))
			}
			if m.Date.Weekday() != time.Friday {
				t.Fatalf("synthetic %s is %s, want Friday", m.Date.Format(dateLayout), m.Date.Weekday())
			}
			if m.Date.Year() == 2028 {
				n2028++
			}
		}
	}
	if n2027 != 8 || n2028 != 8 {
		t.Fatalf("meetings 2027=%d 2028=%d, want 8 and 8", n2027, n2028)
	}
	for _, m := range got {
		if m.Date.Year() != 2028 {
			continue
		}
		var nearest time.Duration = 1 << 62
		for month, day := range template {
			tpl := time.Date(2028, month, day, 0, 0, 0, 0, time.UTC)
			diff := m.Date.Sub(tpl)
			if diff < 0 {
				diff = -diff
			}
			if diff < nearest {
				nearest = diff
			}
		}
		if nearest > 3*24*time.Hour {
			t.Fatalf("synthetic %s is more than 3 days from template", m.Date.Format(dateLayout))
		}
	}
}

func TestFutureMeetingsIncludesCalcDate(t *testing.T) {
	calc := date(2026, time.December, 18)
	got := futureMeetings(calc, testCanonicalMeetings(), date(2027, time.December, 31))
	if len(got) == 0 || !got[0].Date.Equal(calc) {
		t.Fatalf("first meeting = %+v, want calc date 2026-12-18", got)
	}
}

func TestKeyRateStepsFuturesThenForecastFit(t *testing.T) {
	calc := date(2026, time.December, 17)
	until := date(2030, time.December, 31)
	meetings := futureMeetings(calc, testCanonicalMeetings(), until)
	futures := []keyRateFutureQuote{
		testFuture(date(2026, time.December, 18), 15.5, 10),
		testFuture(date(2027, time.February, 12), 15.0, 5),
		testFuture(date(2027, time.March, 19), 14.5, 0),
	}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0, 2028: 10.0}}
	steps := keyRateSteps(calc, 16, meetings, futures, forecast, until)

	s, ok := findStep(steps, date(2026, time.December, 21))
	if !ok || !almostEqual(s.Level, 15.5, 1e-12) || s.Source != indexPathSourceFutures {
		t.Fatalf("step 2026-12-21 = %+v, want 15.5 futures", s)
	}
	s, ok = findStep(steps, date(2027, time.February, 15))
	if !ok || !almostEqual(s.Level, 15.0, 1e-12) || s.Source != indexPathSourceFutures {
		t.Fatalf("step 2027-02-15 = %+v, want 15.0 futures", s)
	}
	s, ok = findStep(steps, date(2027, time.March, 22))
	if !ok || s.Source != indexPathSourceForecast || s.Level >= 15.0 {
		t.Fatalf("step 2027-03-22 = %+v, want cbr_forecast below 15.0", s)
	}
	if avg := stepsYearAverage(steps, 16, 2027); !almostEqual(avg, 13.0, 0.01) {
		t.Fatalf("2027 average = %.4f, want 13.0", avg)
	}
	if avg := stepsYearAverage(steps, 16, 2028); !almostEqual(avg, 10.0, 0.01) {
		t.Fatalf("2028 average = %.4f, want 10.0", avg)
	}
	for _, st := range steps {
		if st.Conflict {
			t.Fatalf("unexpected conflict step %+v", st)
		}
		// После горизонта прогноза — константа на уровне середины последнего года (10.0), а не
		// последнего подогнанного уровня: равные шаги внутри года перелетают цель.
		if st.Effective.Year() >= 2029 {
			if !almostEqual(st.Level, 10.0, 1e-12) || st.Source != indexPathSourceSynthetic {
				t.Fatalf("step %+v after forecast horizon, want hold at last midpoint 10.0 marked synthetic_meeting", st)
			}
		}
	}
}

func TestKeyRateStepsConflictFirstYearOnly(t *testing.T) {
	calc := date(2026, time.December, 17)
	until := date(2028, time.December, 31)
	meetings := futureMeetings(calc, testCanonicalMeetings(), until)
	futures := []keyRateFutureQuote{
		testFuture(date(2026, time.December, 18), 13.0, 10),
		testFuture(date(2027, time.February, 12), 12.0, 10),
	}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 14.0, 2028: 10.0}}
	steps := keyRateSteps(calc, 16, meetings, futures, forecast, until)
	for _, st := range steps {
		y := st.Effective.Year()
		if y == 2027 && st.Effective.After(date(2027, time.February, 15)) {
			if !st.Conflict || !almostEqual(st.Level, 12.0, 1e-12) {
				t.Fatalf("2027 tail step %+v, want conflict at 12.0", st)
			}
		}
		if y == 2028 && st.Conflict {
			t.Fatalf("2028 step %+v must not be conflict", st)
		}
	}
	if avg := stepsYearAverage(steps, 16, 2028); !almostEqual(avg, 10.0, 0.01) {
		t.Fatalf("2028 average = %.4f, want 10.0", avg)
	}
}

func TestKeyRateStepsShortRemainder(t *testing.T) {
	calc := date(2026, time.December, 17)
	until := date(2027, time.December, 31)
	meetings := futureMeetings(calc, testCanonicalMeetings(), until)
	covered := []time.Time{
		date(2026, time.December, 18), date(2027, time.February, 12), date(2027, time.March, 19),
		date(2027, time.April, 30), date(2027, time.June, 11), date(2027, time.July, 23),
		date(2027, time.September, 10), date(2027, time.October, 22),
	}
	var futures []keyRateFutureQuote
	for i, d := range covered {
		futures = append(futures, testFuture(d, 15.5-0.25*float64(i), 3))
	}
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}
	steps := keyRateSteps(calc, 16, meetings, futures, forecast, until)
	s, ok := findStep(steps, date(2027, time.December, 20))
	if !ok || !s.Conflict || !almostEqual(s.Level, 13.75, 1e-12) {
		t.Fatalf("step 2027-12-20 = %+v, want conflict hold at 13.75", s)
	}
}

func TestKeyRateStepsCurrentYearHolds(t *testing.T) {
	calc := date(2026, time.November, 2)
	until := date(2027, time.December, 31)
	meetings := futureMeetings(calc, testCanonicalMeetings(), until)
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.October, 23), Years: map[int]float64{2027: 13.0}}
	steps := keyRateSteps(calc, 16, meetings, nil, forecast, until)
	s, ok := findStep(steps, date(2026, time.December, 21))
	if !ok || !almostEqual(s.Level, 16, 1e-12) || s.Source != indexPathSourceHold {
		t.Fatalf("step 2026-12-21 = %+v, want hold at 16", s)
	}
}

func TestKeyRateStepsNoFutures(t *testing.T) {
	calc := date(2026, time.December, 17)
	until := date(2028, time.December, 31)
	meetings := futureMeetings(calc, testCanonicalMeetings(), until)
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0, 2028: 10.0}}
	steps := keyRateSteps(calc, 16, meetings, nil, forecast, until)
	s, ok := findStep(steps, date(2026, time.December, 21))
	if !ok || s.Source != indexPathSourceHold || !almostEqual(s.Level, 16, 1e-12) {
		t.Fatalf("step 2026-12-21 = %+v, want hold at 16", s)
	}
	if avg := stepsYearAverage(steps, 16, 2027); !almostEqual(avg, 13.0, 0.01) {
		t.Fatalf("2027 average = %.4f, want 13.0", avg)
	}
	if avg := stepsYearAverage(steps, 16, 2028); !almostEqual(avg, 10.0, 0.01) {
		t.Fatalf("2028 average = %.4f, want 10.0", avg)
	}
}

func TestKeyRateStepsIgnoresUnmatchedFuture(t *testing.T) {
	calc := date(2026, time.December, 17)
	until := date(2027, time.December, 31)
	meetings := futureMeetings(calc, testCanonicalMeetings(), until)
	futures := []keyRateFutureQuote{testFuture(date(2027, time.January, 15), 14.0, 10)}
	steps := keyRateSteps(calc, 16, meetings, futures, nil, until)
	if s, ok := findStep(steps, date(2027, time.January, 18)); ok {
		t.Fatalf("unexpected step from unmatched future: %+v", s)
	}
	for _, st := range steps {
		if !almostEqual(st.Level, 16, 1e-12) {
			t.Fatalf("step %+v changed level from unmatched future", st)
		}
	}
}

func TestKeyRateStepsEmptyCalendar(t *testing.T) {
	forecast := &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 13.0}}
	steps := keyRateSteps(date(2026, time.December, 17), 16, nil, nil, forecast, date(2028, time.December, 31))
	if len(steps) != 0 {
		t.Fatalf("steps = %+v, want none for empty calendar", steps)
	}
	if level, _, ok := stepLevelOn(steps, 16, date(2027, time.June, 1)); ok || !almostEqual(level, 16, 1e-12) {
		t.Fatalf("level with no steps = %.4f ok=%v, want current 16", level, ok)
	}
}

func TestKeyRateStepsNoForecast(t *testing.T) {
	calc := date(2026, time.December, 17)
	until := date(2027, time.December, 31)
	meetings := futureMeetings(calc, testCanonicalMeetings(), until)
	futures := []keyRateFutureQuote{testFuture(date(2026, time.December, 18), 15.5, 10)}
	steps := keyRateSteps(calc, 16, meetings, futures, nil, until)
	for _, st := range steps {
		if st.Effective.After(date(2026, time.December, 21)) {
			if st.Source != indexPathSourceHold || !almostEqual(st.Level, 15.5, 1e-12) {
				t.Fatalf("step %+v, want hold at 15.5 without forecast", st)
			}
		}
	}
}

func weekdaysPoints(from, to time.Time, value func(time.Time) float64) []projectionPoint {
	var out []projectionPoint
	for d := from; !d.After(to); d = d.AddDate(0, 0, 1) {
		if d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			continue
		}
		out = append(out, projectionPoint{Date: d, Value: value(d)})
	}
	return out
}

func testDecemberPathInput() indexPathInput {
	calc := date(2026, time.December, 17)
	keyOn := func(d time.Time) float64 {
		if d.Before(date(2026, time.December, 10)) {
			return 16
		}
		return 15.5
	}
	return indexPathInput{
		CalcDate: calc,
		KeyRate: []projectionPoint{
			{Date: date(2026, time.December, 1), Value: 16},
			{Date: date(2026, time.December, 10), Value: 15.5},
		},
		Ruonia:   weekdaysPoints(date(2026, time.December, 1), calc, func(d time.Time) float64 { return keyOn(d) - 0.2 }),
		Meetings: testCanonicalMeetings(),
		Futures:  []keyRateFutureQuote{testFuture(date(2026, time.December, 18), 15.0, 5)},
		End:      date(2027, time.March, 31),
	}
}

func mustPathDay(t *testing.T, p *indexPath, d time.Time) indexPathDay {
	t.Helper()
	day, ok := p.day(d)
	if !ok {
		t.Fatalf("day %s not in path", d.Format(dateLayout))
	}
	return day
}

func TestBuildIndexPathActualThenSteps(t *testing.T) {
	p, err := buildIndexPath(testDecemberPathInput())
	if err != nil {
		t.Fatal(err)
	}
	if !p.Days[0].Day.Equal(date(2026, time.December, 1)) {
		t.Fatalf("path start = %s, want 2026-12-01", p.Days[0].Day.Format(dateLayout))
	}
	if last := p.Days[len(p.Days)-1].Day; !last.Equal(date(2027, time.April, 1)) {
		t.Fatalf("path end = %s, want End+1 = 2027-04-01", last.Format(dateLayout))
	}
	for i := 1; i < len(p.Days); i++ {
		if daysBetween(p.Days[i-1].Day, p.Days[i].Day) != 1 {
			t.Fatalf("path not continuous at %s", p.Days[i].Day.Format(dateLayout))
		}
	}
	cases := []struct {
		day    time.Time
		key    float64
		source string
	}{
		{date(2026, time.December, 5), 16, indexPathSourceActual},
		{date(2026, time.December, 12), 15.5, indexPathSourceActual},
		{date(2026, time.December, 18), 15.5, indexPathSourceHold},
		{date(2026, time.December, 21), 15.0, indexPathSourceFutures},
	}
	for _, tc := range cases {
		d := mustPathDay(t, p, tc.day)
		if !almostEqual(d.KeyRate, tc.key, 1e-12) || d.Source != tc.source {
			t.Fatalf("%s: key %.4f source %s, want %.4f %s", tc.day.Format(dateLayout), d.KeyRate, d.Source, tc.key, tc.source)
		}
	}
	if p.CurrentKeyRate == nil || !almostEqual(*p.CurrentKeyRate, 15.5, 1e-12) {
		t.Fatalf("current key rate = %v, want 15.5", p.CurrentKeyRate)
	}
	if !p.NextMeeting.Equal(date(2026, time.December, 18)) {
		t.Fatalf("next meeting = %s, want 2026-12-18", p.NextMeeting.Format(dateLayout))
	}
	if !p.ForecastRelease.IsZero() {
		t.Fatalf("forecast release = %s, want zero without forecast", p.ForecastRelease.Format(dateLayout))
	}
}

func TestBuildIndexPathRuoniaFuture(t *testing.T) {
	p, err := buildIndexPath(testDecemberPathInput())
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []time.Time{date(2026, time.December, 18), date(2027, time.February, 1)} {
		day := mustPathDay(t, p, d)
		if !almostEqual(day.Ruonia, day.KeyRate-0.2, 1e-12) {
			t.Fatalf("%s: ruonia %.4f, want key %.4f − 0.2", d.Format(dateLayout), day.Ruonia, day.KeyRate)
		}
	}
}

func TestBuildIndexPathBusinessDays(t *testing.T) {
	p, err := buildIndexPath(testDecemberPathInput())
	if err != nil {
		t.Fatal(err)
	}
	fri := mustPathDay(t, p, date(2026, time.December, 4))
	sat := mustPathDay(t, p, date(2026, time.December, 5))
	mon := mustPathDay(t, p, date(2026, time.December, 7))
	if !fri.IsBusinessDay || sat.IsBusinessDay || !mon.IsBusinessDay {
		t.Fatalf("business flags fri/sat/mon = %v/%v/%v", fri.IsBusinessDay, sat.IsBusinessDay, mon.IsBusinessDay)
	}
	if sat.BDIndex != fri.BDIndex || mon.BDIndex != fri.BDIndex+1 {
		t.Fatalf("bd_index fri/sat/mon = %d/%d/%d", fri.BDIndex, sat.BDIndex, mon.BDIndex)
	}
	if mustPathDay(t, p, date(2026, time.December, 19)).IsBusinessDay || !mustPathDay(t, p, date(2026, time.December, 21)).IsBusinessDay {
		t.Fatal("future business days must be Mon–Fri")
	}
	got, ok := p.shiftBusinessDays(date(2026, time.December, 20), 5)
	if !ok || !got.Equal(date(2026, time.December, 11)) {
		t.Fatalf("shift(Sun 2026-12-20, 5) = %s %v, want 2026-12-11", got.Format(dateLayout), ok)
	}
	if got, ok := p.shiftBusinessDays(date(2026, time.December, 20), 0); !ok || !got.Equal(date(2026, time.December, 20)) {
		t.Fatalf("shift(n=0) = %s %v, want same day", got.Format(dateLayout), ok)
	}
	if _, ok := p.shiftBusinessDays(date(2026, time.December, 2), 5); ok {
		t.Fatal("shift before path start must fail")
	}
}

func TestBuildIndexPathCumulative(t *testing.T) {
	p, err := buildIndexPath(indexPathInput{
		CalcDate: date(2026, time.March, 1),
		KeyRate:  []projectionPoint{{Date: date(2026, time.January, 1), Value: 10}},
		Ruonia:   []projectionPoint{{Date: date(2026, time.January, 1), Value: 10}},
		End:      date(2026, time.June, 30),
	})
	if err != nil {
		t.Fatal(err)
	}
	s, e := date(2026, time.April, 1), date(2026, time.May, 1)
	ds, de := mustPathDay(t, p, s), mustPathDay(t, p, e)
	if !almostEqual(de.CumKey-ds.CumKey, 30*0.10/365, 1e-12) {
		t.Fatalf("cum key diff = %.15f", de.CumKey-ds.CumKey)
	}
	if got, ok := p.windowRate(projectionBaseKeyRate, projectionAccrualSimple, s, e); !ok || !almostEqual(got, 10, 1e-9) {
		t.Fatalf("simple window rate = %.12f %v, want 10", got, ok)
	}
	want := (math.Pow(1+0.1/365, 30) - 1) * 365 / 30 * 100
	if got, ok := p.windowRate(projectionBaseRuonia, projectionAccrualCompound, s, e); !ok || !almostEqual(got, want, 1e-9) {
		t.Fatalf("compound window rate = %.12f %v, want %.12f", got, ok, want)
	}
}

func TestIndexPathWindowOutside(t *testing.T) {
	p, err := buildIndexPath(testDecemberPathInput())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.windowRate(projectionBaseKeyRate, projectionAccrualSimple, date(2026, time.November, 20), date(2026, time.December, 20)); ok {
		t.Fatal("window starting before path must fail")
	}
	if _, ok := p.windowRate(projectionBaseKeyRate, projectionAccrualSimple, date(2027, time.March, 1), date(2027, time.April, 2)); ok {
		t.Fatal("window ending after End+1 must fail")
	}
	if _, ok := p.windowRate(projectionBaseKeyRate, projectionAccrualSimple, date(2027, time.March, 1), date(2027, time.April, 1)); !ok {
		t.Fatal("window ending at End+1 must succeed")
	}
}

func TestBuildIndexPathConflictPropagates(t *testing.T) {
	in := testDecemberPathInput()
	in.Futures = []keyRateFutureQuote{
		testFuture(date(2026, time.December, 18), 13.0, 10),
		testFuture(date(2027, time.February, 12), 12.0, 10),
	}
	in.Forecast = &keyRateForecast{ReleaseDate: date(2026, time.November, 5), Years: map[int]float64{2027: 14.0}}
	in.End = date(2027, time.December, 31)
	p, err := buildIndexPath(in)
	if err != nil {
		t.Fatal(err)
	}
	if !mustPathDay(t, p, date(2027, time.June, 1)).PathConflict {
		t.Fatal("2027-06-01 must carry path_conflict")
	}
	if !p.windowConflict(date(2027, time.May, 1), date(2027, time.June, 1)) {
		t.Fatal("window in conflict year must report conflict")
	}
	if p.windowConflict(date(2026, time.December, 1), date(2026, time.December, 15)) {
		t.Fatal("actual window must not report conflict")
	}
	if !p.ForecastRelease.Equal(date(2026, time.November, 5)) {
		t.Fatalf("forecast release = %s", p.ForecastRelease.Format(dateLayout))
	}
}

// Публикации RUONIA отстают от даты расчёта: будни после последней публикации — рабочие дни
// (иначе сдвиг окна на 5/7 рабочих дней уезжает в прошлое), RUONIA в разрыве — ключ + спред,
// а не застывшее последнее значение.
func TestBuildIndexPathRuoniaGapAfterLastPublication(t *testing.T) {
	calc := date(2026, time.December, 17)
	from := date(2026, time.January, 5)
	lastRuo := date(2026, time.November, 12)
	key := weekdaysPoints(from, calc, func(d time.Time) float64 {
		if d.After(lastRuo) {
			return 15
		}
		return 16
	})
	ruo := weekdaysPoints(from, lastRuo, func(time.Time) float64 { return 15.8 })
	p, err := buildIndexPath(indexPathInput{CalcDate: calc, KeyRate: key, Ruonia: ruo, End: date(2027, time.March, 1)})
	if err != nil {
		t.Fatal(err)
	}
	before := mustPathDay(t, p, lastRuo)
	gapDay := mustPathDay(t, p, date(2026, time.December, 16))
	if !gapDay.IsBusinessDay {
		t.Fatalf("weekday %s after last RUONIA publication is not a business day", gapDay.Day.Format(dateLayout))
	}
	weekdays := uint32(0)
	for d := lastRuo.AddDate(0, 0, 1); !d.After(gapDay.Day); d = d.AddDate(0, 0, 1) {
		if isWeekday(d) {
			weekdays++
		}
	}
	if gapDay.BDIndex-before.BDIndex != weekdays {
		t.Fatalf("bd_index advanced by %d over the gap, want %d weekdays", gapDay.BDIndex-before.BDIndex, weekdays)
	}
	if !almostEqual(gapDay.Ruonia, 15-0.2, 1e-9) {
		t.Fatalf("RUONIA in the gap = %v, want key 15 + spread -0.2", gapDay.Ruonia)
	}
	if gapDay.Source != indexPathSourceActual || gapDay.KeyRate != 15 {
		t.Fatalf("gap day key/source = %v/%s, want actual 15", gapDay.KeyRate, gapDay.Source)
	}
}
