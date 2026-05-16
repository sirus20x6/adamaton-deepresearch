package bibtex

import "testing"

const fixture = `
@article{einstein1905,
  author  = {Albert Einstein},
  title   = {On the Electrodynamics of Moving Bodies},
  journal = {Annalen der Physik},
  volume  = {17},
  year    = {1905},
  pages   = {891--921}
}

@inproceedings{vaswani2017attention,
  author    = {Vaswani, Ashish and Shazeer, Noam},
  title     = {Attention Is All You Need},
  booktitle = {NeurIPS},
  year      = {2017},
  pages     = {5998-6008}
}

@misc{anonymous2026placeholder,
  title = {A Placeholder Citation},
  year  = {2026}
}
`

func TestParseFixture(t *testing.T) {
	entries, err := Parse(fixture)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got, want := len(entries), 3; got != want {
		t.Fatalf("entry count = %d, want %d", got, want)
	}

	// article
	a := entries[0]
	if a.Key != "einstein1905" {
		t.Errorf("[0].Key = %q, want einstein1905", a.Key)
	}
	if a.Type != "article" {
		t.Errorf("[0].Type = %q, want article", a.Type)
	}
	if got, want := a.Fields["title"], "On the Electrodynamics of Moving Bodies"; got != want {
		t.Errorf("[0].Fields[title] = %q, want %q", got, want)
	}
	if got, want := a.Fields["journal"], "Annalen der Physik"; got != want {
		t.Errorf("[0].Fields[journal] = %q, want %q", got, want)
	}
	if got, want := a.Fields["year"], "1905"; got != want {
		t.Errorf("[0].Fields[year] = %q, want %q", got, want)
	}
	if got, want := a.Fields["volume"], "17"; got != want {
		t.Errorf("[0].Fields[volume] = %q, want %q", got, want)
	}
	if got, want := a.Fields["pages"], "891--921"; got != want {
		t.Errorf("[0].Fields[pages] = %q, want %q", got, want)
	}

	// inproceedings
	ip := entries[1]
	if ip.Key != "vaswani2017attention" {
		t.Errorf("[1].Key = %q, want vaswani2017attention", ip.Key)
	}
	if ip.Type != "inproceedings" {
		t.Errorf("[1].Type = %q, want inproceedings", ip.Type)
	}
	if got, want := ip.Fields["booktitle"], "NeurIPS"; got != want {
		t.Errorf("[1].Fields[booktitle] = %q, want %q", got, want)
	}
	if got, want := ip.Fields["author"], "Vaswani, Ashish and Shazeer, Noam"; got != want {
		t.Errorf("[1].Fields[author] = %q, want %q", got, want)
	}

	// misc
	m := entries[2]
	if m.Key != "anonymous2026placeholder" {
		t.Errorf("[2].Key = %q, want anonymous2026placeholder", m.Key)
	}
	if m.Type != "misc" {
		t.Errorf("[2].Type = %q, want misc", m.Type)
	}
	if got, want := m.Fields["title"], "A Placeholder Citation"; got != want {
		t.Errorf("[2].Fields[title] = %q, want %q", got, want)
	}
	if _, ok := m.Fields["journal"]; ok {
		t.Errorf("[2].Fields[journal] unexpectedly present")
	}
}

func TestParseEmpty(t *testing.T) {
	if _, err := Parse(""); err != nil {
		t.Errorf("empty Parse should not error, got %v", err)
	}
	if _, err := Parse("   \n\n  "); err != nil {
		t.Errorf("whitespace Parse should not error, got %v", err)
	}
}

func TestTitleFallsBackToBooktitle(t *testing.T) {
	e := Entry{Fields: map[string]string{"booktitle": "NeurIPS"}}
	if got := e.Title(); got != "NeurIPS" {
		t.Errorf("Title() = %q, want NeurIPS", got)
	}
	e2 := Entry{Fields: map[string]string{"title": "Real Title", "booktitle": "NeurIPS"}}
	if got := e2.Title(); got != "Real Title" {
		t.Errorf("Title() = %q, want Real Title", got)
	}
}

func TestParseQuotedValue(t *testing.T) {
	src := `@article{q1, title = "Quoted Title", year = 2024}`
	entries, err := Parse(src)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("len=%d", len(entries))
	}
	if got, want := entries[0].Fields["title"], "Quoted Title"; got != want {
		t.Errorf("title = %q, want %q", got, want)
	}
	if got, want := entries[0].Fields["year"], "2024"; got != want {
		t.Errorf("year = %q, want %q", got, want)
	}
}
