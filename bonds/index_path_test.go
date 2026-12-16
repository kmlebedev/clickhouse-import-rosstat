package bonds

import (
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
	last2028, _, _ := stepLevelOn(steps, 16, date(2028, time.December, 31))
	for _, st := range steps {
		if st.Conflict {
			t.Fatalf("unexpected conflict step %+v", st)
		}
		if st.Effective.Year() >= 2029 {
			if !almostEqual(st.Level, last2028, 1e-12) || st.Source != indexPathSourceSynthetic {
				t.Fatalf("step %+v after forecast horizon, want hold level %.4f marked synthetic_meeting", st, last2028)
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
