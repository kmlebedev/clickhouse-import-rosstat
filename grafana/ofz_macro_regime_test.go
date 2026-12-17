package main

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode"

	"github.com/grafana/grafana-foundation-sdk/go/dashboard"
)

// ofzMacroRegimeRowTitles — ряды дашборда макрорежима (пункт ofz-market/1.16) в порядке следования.
var ofzMacroRegimeRowTitles = []string{"Премия за срок", "Кривая", "Инфляция", "Ставка", "Предложение"}

func builtOfzMacroRegime(t *testing.T) dashboard.Dashboard {
	t.Helper()
	return mustBuild(t, NewOfzMacroRegime())
}

func TestOfzMacroRegimeHasFifteenPanels(t *testing.T) {
	if panels := panelsOf(builtOfzMacroRegime(t)); len(panels) != 15 {
		t.Fatalf("панелей %d, ожидалось 15", len(panels))
	}
}

func TestOfzMacroRegimeRows(t *testing.T) {
	var titles []string
	for _, entry := range builtOfzMacroRegime(t).Panels {
		if entry.RowPanel == nil {
			continue
		}
		if entry.RowPanel.Id <= 15 {
			t.Fatalf("ряд %q: id %d попадает в диапазон панелей", optionalString(entry.RowPanel.Title), entry.RowPanel.Id)
		}
		titles = append(titles, optionalString(entry.RowPanel.Title))
	}
	if strings.Join(titles, "|") != strings.Join(ofzMacroRegimeRowTitles, "|") {
		t.Fatalf("ряды %v, ожидались %v", titles, ofzMacroRegimeRowTitles)
	}
}

// TestOfzMacroRegimeOnlyView: каждый запрос читает только витрину v_ofz_macro_regime.
func TestOfzMacroRegimeOnlyView(t *testing.T) {
	for _, p := range panelsOf(builtOfzMacroRegime(t)) {
		if len(p.Targets) == 0 {
			t.Fatalf("у панели %q нет запросов", panelTitle(p))
		}
		for _, target := range p.Targets {
			query, ok := chQuery(target)
			if !ok {
				t.Fatalf("панель %q: запрос не является запросом ClickHouse", panelTitle(p))
			}
			if strings.Count(query.RawSql, "FROM ") != 1 || !strings.Contains(query.RawSql, "FROM v_ofz_macro_regime") ||
				strings.Contains(query.RawSql, "JOIN") {
				t.Fatalf("панель %q: запрос читает не только v_ofz_macro_regime:\n%s", panelTitle(p), query.RawSql)
			}
		}
	}
}

func TestOfzMacroRegimeTimeFilter(t *testing.T) {
	for _, p := range panelsOf(builtOfzMacroRegime(t)) {
		if string(p.Type) != "timeseries" {
			continue
		}
		for _, target := range p.Targets {
			query, _ := chQuery(target)
			if !strings.Contains(query.RawSql, "$__timeFilter(date)") {
				t.Fatalf("график %q: запрос без $__timeFilter(date):\n%s", panelTitle(p), query.RawSql)
			}
			if strings.Contains(query.RawSql, "WITH FILL") || strings.Contains(query.RawSql, "ifNull(") ||
				strings.Contains(query.RawSql, "coalesce(") {
				t.Fatalf("график %q: пропуски заполняются:\n%s", panelTitle(p), query.RawSql)
			}
		}
	}
}

// TestOfzMacroRegimeNoVerdicts: дашборд показывает состояние метрик — без value mapping,
// без цветных порогов поверх базового и без слов-вердиктов.
func TestOfzMacroRegimeNoVerdicts(t *testing.T) {
	for _, p := range panelsOf(builtOfzMacroRegime(t)) {
		if p.FieldConfig != nil {
			if len(p.FieldConfig.Defaults.Mappings) > 0 {
				t.Fatalf("панель %q: value mapping", panelTitle(p))
			}
			if th := p.FieldConfig.Defaults.Thresholds; th != nil && len(th.Steps) > 1 {
				t.Fatalf("панель %q: цветные пороги %v", panelTitle(p), th.Steps)
			}
		}
		words := strings.FieldsFunc(strings.ToLower(panelTitle(p)+" "+optionalString(p.Description)), func(r rune) bool {
			return !unicode.IsLetter(r)
		})
		for _, w := range words {
			for _, banned := range []string{"покупа", "купи", "продава", "дно", "дна", "рекоменду"} {
				if w == banned || (len([]rune(banned)) > 3 && strings.HasPrefix(w, banned)) {
					t.Fatalf("панель %q: слово-вердикт %q", panelTitle(p), w)
				}
			}
		}
	}
}

// TestOfzMacroRegimeStatsNeutral: у плиток один нейтральный порог и без окраски значения — иначе
// Grafana подставит свой светофор (зелёный / красный от 80), то есть цветовой вердикт.
func TestOfzMacroRegimeStatsNeutral(t *testing.T) {
	d := builtOfzMacroRegime(t)
	for _, id := range []uint32{1, 2, 3} {
		p := panelByID(t, d, id)
		th := p.FieldConfig.Defaults.Thresholds
		if th == nil || len(th.Steps) != 1 || th.Steps[0].Value != nil {
			t.Fatalf("плитка %q: нужен один базовый порог, есть %+v", panelTitle(p), th)
		}
		raw, err := json.Marshal(p.Options)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `"colorMode":"none"`) {
			t.Fatalf("плитка %q: colorMode не none: %s", panelTitle(p), raw)
		}
	}
}

// TestOfzMacroRegimeTexts: рост премии — длинный конец дешевеет (доходность вверх, цена вниз);
// никаких утверждений о том, что что-то «предшествует» развороту; описание вклада фьючерсов
// говорит, с чем они сравниваются на самом деле.
func TestOfzMacroRegimeTexts(t *testing.T) {
	d := builtOfzMacroRegime(t)
	if desc := optionalString(panelByID(t, d, 2).Description); !strings.Contains(desc, "дешевеет") || strings.Contains(desc, "дорожает") {
		t.Fatalf("панель 2: %q", desc)
	}
	for _, p := range panelsOf(d) {
		if strings.Contains(optionalString(p.Description), "предшеству") {
			t.Fatalf("панель %q: утверждение об опережении разворота", panelTitle(p))
		}
	}
	if desc := optionalString(panelByID(t, d, 12).Description); !strings.Contains(desc, "до конца текущего года") {
		t.Fatalf("панель 12: %q", desc)
	}
	if desc := optionalString(panelByID(t, d, 4).Description); !strings.Contains(desc, "январ") {
		t.Fatalf("панель 4: %q", desc)
	}
}
