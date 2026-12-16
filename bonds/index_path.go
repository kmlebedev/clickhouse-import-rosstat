package bonds

import (
	"errors"
	"math"
	"sort"
	"time"

	log "github.com/sirupsen/logrus"
)

// Траектория индексов флоатеров (пункт ofz-market/1.15): ступенчатая ключевая ставка —
// факт до даты расчёта, далее уровни фьючерсов MOEX KEYRATE на ближайшие заседания, далее
// прогноз ЦБ key_rate_avg, подогнанный под средние за год.

const (
	indexPathSourceActual    = "actual"
	indexPathSourceFutures   = "futures"
	indexPathSourceForecast  = "cbr_forecast"
	indexPathSourceHold      = "hold"
	indexPathSourceSynthetic = "synthetic_meeting"

	// indexPathMinTemplateMeetings — минимум заседаний в году календаря, чтобы он служил
	// шаблоном синтетических дат для лет за горизонтом календаря.
	indexPathMinTemplateMeetings = 6
	// indexPathMinUnfixedShare — если незафиксированных дней в году меньше этой доли,
	// подгонка под среднюю ЦБ не делается (δ = 0): шаг вышел бы абсурдным.
	indexPathMinUnfixedShare = 0.25
	// indexPathMinFuturesDirection — минимальное |последний settle − текущая ставка|,
	// при котором у фьючерсного участка есть направление для проверки конфликта, п.п.
	indexPathMinFuturesDirection = 0.01
)

type keyRateFutureQuote struct {
	SecID        string
	DecisionDate time.Time // дата заседания (экспирация серии)
	TradeDate    time.Time // последний торговый день ≤ даты расчёта
	Settle       float64
	OpenPosition uint64
}

type keyRateMeeting struct {
	Date      time.Time
	Synthetic bool
}

type keyRateStep struct {
	Effective time.Time // первый день действия уровня
	Level     float64
	Source    string
	Conflict  bool
}

// nextWeekday — следующий будний день (пн–пт) строго после day.
func nextWeekday(day time.Time) time.Time {
	d := dateOnly(day).AddDate(0, 0, 1)
	for d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
		d = d.AddDate(0, 0, 1)
	}
	return d
}

// nearestFriday сдвигает дату к ближайшей пятнице: сб −1, вс −2, пн −3, вт +3, ср +2, чт +1.
func nearestFriday(d time.Time) time.Time {
	shift := map[time.Weekday]int{
		time.Saturday: -1, time.Sunday: -2, time.Monday: -3,
		time.Tuesday: 3, time.Wednesday: 2, time.Thursday: 1,
	}
	return d.AddDate(0, 0, shift[d.Weekday()])
}

// futureMeetings — заседания с датой в [calcDate, until]: канонические из календаря и
// синтетические для лет после последнего года календаря (даты шаблонного года, сдвинутые
// к ближайшей пятнице).
func futureMeetings(calcDate time.Time, canonical []time.Time, until time.Time) []keyRateMeeting {
	calc := dateOnly(calcDate)
	until = dateOnly(until)
	seen := make(map[time.Time]bool)
	byYear := make(map[int][]time.Time)
	maxYear := 0
	var out []keyRateMeeting
	for _, c := range canonical {
		d := dateOnly(c)
		if d.IsZero() || seen[d] {
			continue
		}
		seen[d] = true
		byYear[d.Year()] = append(byYear[d.Year()], d)
		if d.Year() > maxYear {
			maxYear = d.Year()
		}
		if !d.Before(calc) && !d.After(until) {
			out = append(out, keyRateMeeting{Date: d})
		}
	}
	templateYear := 0
	for y, dates := range byYear {
		if len(dates) >= indexPathMinTemplateMeetings && y > templateYear {
			templateYear = y
		}
	}
	if templateYear > 0 {
		for y := maxYear + 1; y <= until.Year(); y++ {
			for _, tpl := range byYear[templateYear] {
				day := tpl.Day()
				if tpl.Month() == time.February && day == 29 {
					day = 28
				}
				d := nearestFriday(time.Date(y, tpl.Month(), day, 0, 0, 0, 0, time.UTC))
				if d.Before(calc) || d.After(until) || seen[d] {
					continue
				}
				seen[d] = true
				out = append(out, keyRateMeeting{Date: d, Synthetic: true})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Date.Before(out[j].Date) })
	return out
}

// stepLevelOn — уровень последней ступени с Effective ≤ day; без такой ступени — currentKey и false.
func stepLevelOn(steps []keyRateStep, currentKey float64, day time.Time) (float64, keyRateStep, bool) {
	day = dateOnly(day)
	idx := sort.Search(len(steps), func(i int) bool { return steps[i].Effective.After(day) }) - 1
	if idx < 0 {
		return currentKey, keyRateStep{}, false
	}
	return steps[idx].Level, steps[idx], true
}

// forecastHorizon — последний год прогноза ЦБ и середина его диапазона.
func forecastHorizon(forecast *keyRateForecast) (int, float64, bool) {
	if forecast == nil || len(forecast.Years) == 0 {
		return 0, 0, false
	}
	last := 0
	for y := range forecast.Years {
		if y > last {
			last = y
		}
	}
	return last, forecast.Years[last], true
}

func daysInYear(year int) int {
	return daysBetween(time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC),
		time.Date(year+1, time.January, 1, 0, 0, 0, 0, time.UTC))
}

// keyRateSteps строит ступени ключевой ставки после даты расчёта (решение вступает в силу
// на следующий будний день после заседания).
//
//   - заседание с серией фьючерса (DecisionDate = дата заседания, OpenPosition > 0) — уровень settle;
//   - непокрытые заседания до последнего покрытого, в годах ≤ year(calcDate), после последнего
//     года прогноза и в годах без строки прогноза — удержание текущего уровня;
//   - остальные заседания года y подгоняются: L_k = L0 + k·δ, δ из условия «средняя по дням года =
//     середина диапазона ЦБ»; остаток года < 25% → δ = 0 (Conflict); в первом подгоняемом году
//     знак δ против направления фьючерсов → δ = 0 (Conflict).
func keyRateSteps(calcDate time.Time, currentKey float64, meetings []keyRateMeeting,
	futures []keyRateFutureQuote, forecast *keyRateForecast, until time.Time) []keyRateStep {
	calc := dateOnly(calcDate)
	until = dateOnly(until)
	meetingSet := make(map[time.Time]bool, len(meetings))
	for _, m := range meetings {
		meetingSet[dateOnly(m.Date)] = true
	}
	covered := make(map[time.Time]keyRateFutureQuote)
	for _, q := range futures {
		d := dateOnly(q.DecisionDate)
		if !meetingSet[d] {
			log.Warnf("bond_index_path: серия %s (решение %s) не совпадает ни с одним заседанием календаря — пропущена",
				q.SecID, d.Format(dateLayout))
			continue
		}
		if q.OpenPosition == 0 {
			continue
		}
		if prev, ok := covered[d]; ok && !q.TradeDate.After(prev.TradeDate) {
			continue
		}
		covered[d] = q
	}
	var lastCovered time.Time
	for d := range covered {
		if d.After(lastCovered) {
			lastCovered = d
		}
	}
	direction := 0.0
	hasDirection := false
	if !lastCovered.IsZero() {
		direction = covered[lastCovered].Settle - currentKey
		hasDirection = math.Abs(direction) >= indexPathMinFuturesDirection
	}

	steps := make([]keyRateStep, 0, len(meetings))
	level := currentKey
	firstFit := true
	holdSource := func(m keyRateMeeting) string {
		if m.Synthetic {
			return indexPathSourceSynthetic
		}
		return indexPathSourceHold
	}
	for i := 0; i < len(meetings); {
		m := meetings[i]
		eff := nextWeekday(m.Date)
		if eff.After(until) {
			break
		}
		if q, ok := covered[dateOnly(m.Date)]; ok {
			level = q.Settle
			steps = append(steps, keyRateStep{Effective: eff, Level: level, Source: indexPathSourceFutures})
			i++
			continue
		}
		year := eff.Year()
		mid, hasMid := 0.0, false
		if forecast != nil {
			mid, hasMid = forecast.Years[year]
		}
		if !dateOnly(m.Date).After(lastCovered) || year <= calc.Year() || !hasMid {
			// После последнего года прогноза — константа на уровне его середины: равные шаги внутри
			// года перелетают цель, и последний подогнанный уровень смещён от долгосрочного прогноза.
			if lastYear, lastMid, ok := forecastHorizon(forecast); ok && year > lastYear && !dateOnly(m.Date).Before(lastCovered) {
				level = lastMid
			}
			steps = append(steps, keyRateStep{Effective: eff, Level: level, Source: holdSource(m)})
			i++
			continue
		}
		// Группа подгонки: все оставшиеся заседания с датой вступления в году year.
		j := i
		for j < len(meetings) {
			e := nextWeekday(meetings[j].Date)
			if e.Year() != year || e.After(until) {
				break
			}
			j++
		}
		group := meetings[i:j]
		effs := make([]time.Time, len(group))
		for k, g := range group {
			effs[k] = nextWeekday(g.Date)
		}
		yearStart := time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)
		yearEnd := time.Date(year+1, time.January, 1, 0, 0, 0, 0, time.UTC)
		n := daysInYear(year)
		var fixed float64
		for d := yearStart; d.Before(effs[0]); d = d.AddDate(0, 0, 1) {
			v, _, _ := stepLevelOn(steps, currentKey, d)
			fixed += v
		}
		weights := make([]float64, len(group))
		var unfixed, weighted float64
		for k := range group {
			next := yearEnd
			if k+1 < len(group) {
				next = effs[k+1]
			}
			weights[k] = float64(daysBetween(effs[k], next))
			unfixed += weights[k]
			weighted += float64(k+1) * weights[k]
		}
		l0 := level
		delta := 0.0
		conflict := false
		if unfixed/float64(n) < indexPathMinUnfixedShare || weighted <= 0 {
			conflict = true
		} else {
			delta = (mid*float64(n) - fixed - l0*unfixed) / weighted
			if firstFit && hasDirection && delta != 0 && math.Signbit(delta) != math.Signbit(direction) {
				delta = 0
				conflict = true
			}
		}
		firstFit = false
		for k, g := range group {
			level = l0 + float64(k+1)*delta
			source := indexPathSourceForecast
			if g.Synthetic {
				source = indexPathSourceSynthetic
			}
			steps = append(steps, keyRateStep{Effective: effs[k], Level: level, Source: source, Conflict: conflict})
		}
		i = j
	}
	return steps
}

const (
	projectionAccrualSimple   = "simple"
	projectionAccrualCompound = "compound"
)

// indexPathStart — начало ряда ключевой ставки ЦБ; раньше траектория не строится.
var indexPathStart = time.Date(2013, time.September, 13, 0, 0, 0, 0, time.UTC)

type indexPathInput struct {
	CalcDate time.Time
	KeyRate  []projectionPoint
	Ruonia   []projectionPoint
	Meetings []time.Time // все канонические даты заседаний ЦБ по ключевой ставке
	Futures  []keyRateFutureQuote
	Forecast *keyRateForecast // nil — нет прогноза на дату расчёта
	End      time.Time        // последний день траектории включительно (хранится до End+1)
}

type indexPathDay struct {
	Day           time.Time
	KeyRate       float64
	Ruonia        float64
	Source        string
	PathConflict  bool
	IsBusinessDay bool
	BDIndex       uint32
	// Накопленные индексы на начало дня: Σ_{t<Day} r(t)/100/365 и Σ_{t<Day} ln(1 + r(t)/100/365).
	CumKey, CumRuonia, CumLogKey, CumLogRuonia float64
}

type indexPath struct {
	CalcDate        time.Time
	ForecastRelease time.Time // zero — прогноза нет
	CurrentKeyRate  *float64
	NextMeeting     time.Time // первое заседание строго после CalcDate
	Days            []indexPathDay
}

func isWeekday(d time.Time) bool {
	return d.Weekday() != time.Saturday && d.Weekday() != time.Sunday
}

// buildIndexPath строит непрерывную дневную траекторию от старта ряда до End+1 включительно.
func buildIndexPath(in indexPathInput) (*indexPath, error) {
	calc := dateOnly(in.CalcDate)
	key := normalizeProjectionPoints(in.KeyRate, calc)
	ruo := normalizeProjectionPoints(in.Ruonia, calc)
	if len(key) == 0 {
		return nil, errors.New("bond_index_path: нет ни одной точки ключевой ставки на дату расчёта")
	}
	start := indexPathStart
	if key[0].Date.After(start) {
		start = key[0].Date
	}
	if len(ruo) > 0 && ruo[0].Date.After(start) {
		start = ruo[0].Date
	}
	end := dateOnly(in.End)
	if end.Before(calc) {
		end = calc
	}
	last := end.AddDate(0, 0, 1)
	current := key[len(key)-1].Value
	meetings := futureMeetings(calc, in.Meetings, last)
	steps := keyRateSteps(calc, current, meetings, in.Futures, in.Forecast, last)
	spread := trailingRuoniaSpread(key, ruo, calc, projectionRuoniaSpreadWindow)
	ruoDates := make(map[time.Time]bool, len(ruo))
	for _, p := range ruo {
		ruoDates[p.Date] = true
	}

	path := &indexPath{CalcDate: calc, CurrentKeyRate: projectionFloatPtr(current)}
	if in.Forecast != nil {
		path.ForecastRelease = dateOnly(in.Forecast.ReleaseDate)
	}
	for _, m := range meetings {
		if m.Date.After(calc) {
			path.NextMeeting = m.Date
			break
		}
	}
	path.Days = make([]indexPathDay, 0, daysBetween(start, last)+1)
	var bd uint32
	var cumKey, cumRuo, cumLogKey, cumLogRuo float64
	for d := start; !d.After(last); d = d.AddDate(0, 0, 1) {
		day := indexPathDay{Day: d, CumKey: cumKey, CumRuonia: cumRuo, CumLogKey: cumLogKey, CumLogRuonia: cumLogRuo}
		if !d.After(calc) {
			day.KeyRate, _ = projectionActualAt(key, d)
			day.Source = indexPathSourceActual
			// После последней публикации RUONIA (лаг публикации, отставший импорт) рабочие дни —
			// будни, RUONIA — ключ + спред, как в будущем; до неё — дни публикации.
			if len(ruo) > 0 && !d.After(ruo[len(ruo)-1].Date) {
				r, ok := projectionActualAt(ruo, d)
				if !ok {
					r = day.KeyRate + spread
				}
				day.Ruonia = r
				day.IsBusinessDay = ruoDates[d]
			} else {
				day.Ruonia = day.KeyRate + spread
				day.IsBusinessDay = isWeekday(d)
			}
		} else {
			level, step, ok := stepLevelOn(steps, current, d)
			day.KeyRate = level
			day.Ruonia = level + spread
			day.Source = indexPathSourceHold
			if ok {
				day.Source = step.Source
				day.PathConflict = step.Conflict
			}
			day.IsBusinessDay = isWeekday(d)
		}
		if day.IsBusinessDay {
			bd++
		}
		day.BDIndex = bd
		path.Days = append(path.Days, day)
		cumKey += day.KeyRate / 100 / projectionDaysInYear
		cumRuo += day.Ruonia / 100 / projectionDaysInYear
		cumLogKey += math.Log1p(day.KeyRate / 100 / projectionDaysInYear)
		cumLogRuo += math.Log1p(day.Ruonia / 100 / projectionDaysInYear)
	}
	return path, nil
}

func (p *indexPath) dayIndex(d time.Time) (int, bool) {
	if p == nil || len(p.Days) == 0 {
		return 0, false
	}
	idx := daysBetween(p.Days[0].Day, dateOnly(d))
	if idx < 0 || idx >= len(p.Days) {
		return 0, false
	}
	return idx, true
}

func (p *indexPath) day(d time.Time) (indexPathDay, bool) {
	idx, ok := p.dayIndex(d)
	if !ok {
		return indexPathDay{}, false
	}
	return p.Days[idx], true
}

// shiftBusinessDays — рабочий день на n раньше d; для нерабочего d отсчёт идёт от ближайшего
// предыдущего рабочего дня. n = 0 возвращает сам d.
func (p *indexPath) shiftBusinessDays(d time.Time, n int) (time.Time, bool) {
	day, ok := p.day(d)
	if !ok {
		return time.Time{}, false
	}
	if n == 0 {
		return day.Day, true
	}
	target := int64(day.BDIndex) - int64(n)
	if target < 1 {
		return time.Time{}, false
	}
	idx := sort.Search(len(p.Days), func(i int) bool { return int64(p.Days[i].BDIndex) >= target })
	if idx >= len(p.Days) || !p.Days[idx].IsBusinessDay {
		return time.Time{}, false
	}
	return p.Days[idx].Day, true
}

// windowRate — средняя ставка индекса за окно [start, end), % годовых: простое начисление —
// (cum(e) − cum(s))·365/D·100, сложное — (exp(cumLog(e) − cumLog(s)) − 1)·365/D·100.
func (p *indexPath) windowRate(base, accrual string, start, end time.Time) (float64, bool) {
	si, ok := p.dayIndex(start)
	if !ok {
		return 0, false
	}
	ei, ok := p.dayIndex(end)
	if !ok || ei <= si {
		return 0, false
	}
	s, e := p.Days[si], p.Days[ei]
	var simple, logSum float64
	switch base {
	case projectionBaseKeyRate:
		simple, logSum = e.CumKey-s.CumKey, e.CumLogKey-s.CumLogKey
	case projectionBaseRuonia:
		simple, logSum = e.CumRuonia-s.CumRuonia, e.CumLogRuonia-s.CumLogRuonia
	default:
		return 0, false
	}
	days := float64(ei - si)
	switch accrual {
	case projectionAccrualSimple:
		return simple * projectionDaysInYear / days * projectionPercentMultiplier, true
	case projectionAccrualCompound:
		return math.Expm1(logSum) * projectionDaysInYear / days * projectionPercentMultiplier, true
	default:
		return 0, false
	}
}

// windowConflict — задевает ли окно [start, end) дни с path_conflict.
func (p *indexPath) windowConflict(start, end time.Time) bool {
	si, ok := p.dayIndex(start)
	if !ok {
		return false
	}
	for i := si; i < len(p.Days) && p.Days[i].Day.Before(dateOnly(end)); i++ {
		if p.Days[i].PathConflict {
			return true
		}
	}
	return false
}
