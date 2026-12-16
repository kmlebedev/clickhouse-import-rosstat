package bonds

// Траектория ключевой ставки пункта 1.14 (якоря 1 июля по серединам прогноза ЦБ). В проде
// заменена bond_index_path (пункт 1.15); здесь — только для сравнения качества траекторий.

import (
	"sort"
	"testing"
	"time"
)

// legacyProjectionInput — вход траектории 1.14.
type legacyProjectionInput struct {
	CalcDate    time.Time
	KeyRate     []projectionPoint
	Ruonia      []projectionPoint
	Forecast    *keyRateForecast
	NextMeeting time.Time
}

type projectionAnchor struct {
	Date  time.Time
	Value float64
}

type keyRatePath struct {
	calcDate   time.Time
	actual     []projectionPoint
	current    float64
	startDate  time.Time
	startValue float64
	anchors    []projectionAnchor
}

type projectionIndex struct {
	calcDate     time.Time
	keyRate      []projectionPoint
	ruonia       []projectionPoint
	keyPath      *keyRatePath
	ruoniaSpread float64
}

func computeKeyRatePath(calcDate time.Time, actual []projectionPoint, current float64, nextMeeting time.Time, forecast *keyRateForecast) *keyRatePath {
	calcDate = dateOnly(calcDate)
	path := &keyRatePath{
		calcDate:   calcDate,
		actual:     normalizeProjectionPoints(actual, calcDate),
		current:    current,
		startDate:  calcDate,
		startValue: current,
	}
	if !nextMeeting.IsZero() {
		nextMeeting = dateOnly(nextMeeting)
		if nextMeeting.After(calcDate) {
			path.startDate = nextMeeting
		}
	}
	if forecast == nil {
		return path
	}
	years := make([]int, 0, len(forecast.Years))
	for year := range forecast.Years {
		if year > calcDate.Year() {
			years = append(years, year)
		}
	}
	sort.Ints(years)
	for _, year := range years {
		anchor := projectionAnchor{Date: time.Date(year, time.July, 1, 0, 0, 0, 0, time.UTC), Value: forecast.Years[year]}
		if !anchor.Date.After(path.startDate) {
			path.startValue = anchor.Value
			continue
		}
		path.anchors = append(path.anchors, anchor)
	}
	return path
}

func (p *keyRatePath) actualValueOn(day time.Time) (float64, bool) {
	day = dateOnly(day)
	idx := sort.Search(len(p.actual), func(i int) bool { return p.actual[i].Date.After(day) }) - 1
	if idx < 0 {
		return 0, false
	}
	return p.actual[idx].Value, true
}

func (p *keyRatePath) valueOn(day time.Time) float64 {
	day = dateOnly(day)
	if !day.After(p.calcDate) {
		if value, ok := p.actualValueOn(day); ok {
			return value
		}
		return p.current
	}
	if !day.After(p.startDate) {
		return p.startValue
	}
	if len(p.anchors) == 0 {
		return p.startValue
	}
	prevDate := p.startDate
	prevValue := p.startValue
	for _, anchor := range p.anchors {
		if !day.After(anchor.Date) {
			span := daysBetween(prevDate, anchor.Date)
			if span <= 0 {
				return anchor.Value
			}
			frac := float64(daysBetween(prevDate, day)) / float64(span)
			return prevValue + (anchor.Value-prevValue)*frac
		}
		prevDate = anchor.Date
		prevValue = anchor.Value
	}
	return prevValue
}

func newProjectionIndex(input legacyProjectionInput, currentKeyRate float64) *projectionIndex {
	calcDate := dateOnly(input.CalcDate)
	keyActual := normalizeProjectionPoints(input.KeyRate, calcDate)
	ruoniaActual := normalizeProjectionPoints(input.Ruonia, calcDate)
	path := computeKeyRatePath(calcDate, keyActual, currentKeyRate, input.NextMeeting, input.Forecast)
	return &projectionIndex{
		calcDate:     calcDate,
		keyRate:      keyActual,
		ruonia:       ruoniaActual,
		keyPath:      path,
		ruoniaSpread: trailingRuoniaSpread(keyActual, ruoniaActual, calcDate, projectionRuoniaSpreadWindow),
	}
}

func (idx *projectionIndex) valueOn(base string, day time.Time) (float64, bool) {
	day = dateOnly(day)
	if !day.After(idx.calcDate) {
		if base == projectionBaseRuonia {
			return projectionActualAt(idx.ruonia, day)
		}
		return projectionActualAt(idx.keyRate, day)
	}
	value := idx.keyPath.valueOn(day)
	if base == projectionBaseRuonia {
		value += idx.ruoniaSpread
	}
	return value, true
}

func (idx *projectionIndex) average(base string, start, end time.Time) (float64, bool) {
	start = dateOnly(start)
	end = dateOnly(end)
	if !start.Before(end) {
		return 0, false
	}
	var sum float64
	var days int
	for day := start; day.Before(end); day = day.AddDate(0, 0, 1) {
		value, ok := idx.valueOn(base, day)
		if !ok {
			return 0, false
		}
		sum += value
		days++
	}
	if days == 0 {
		return 0, false
	}
	return sum / float64(days), true
}

func TestCouponProjectionKeyRatePath(t *testing.T) {
	calc := date(2026, time.December, 16)
	actual := []projectionPoint{
		{Date: date(2026, time.January, 1), Value: 16},
		{Date: date(2026, time.September, 1), Value: 14},
	}
	forecast := &keyRateForecast{
		ReleaseDate: date(2026, time.November, 5),
		MeetingDate: date(2026, time.October, 23),
		Years:       map[int]float64{2027: 13.0, 2028: 9.5, 2029: 8.0},
	}
	path := computeKeyRatePath(calc, actual, 14, date(2026, time.December, 18), forecast)
	cases := []struct {
		day  time.Time
		want float64
	}{
		{date(2026, time.December, 17), 14},
		{date(2026, time.December, 18), 14},
		{date(2027, time.July, 1), 13},
		{date(2028, time.July, 1), 9.5},
		{date(2029, time.July, 1), 8},
		{date(2030, time.July, 1), 8},
	}
	for _, tc := range cases {
		if got := path.valueOn(tc.day); !almostEqual(got, tc.want, 0.001) {
			t.Fatalf("key rate on %s = %.4f, want %.4f", tc.day.Format(dateLayout), got, tc.want)
		}
	}
	// Between anchors 2027-07-01 (13) and 2028-07-01 (9.5) the path is linear.
	mid := date(2028, time.January, 1)
	got := path.valueOn(mid)
	if got >= 13 || got <= 9.5 {
		t.Fatalf("key rate on %s = %.4f, want between 13 and 9.5", mid.Format(dateLayout), got)
	}
}
