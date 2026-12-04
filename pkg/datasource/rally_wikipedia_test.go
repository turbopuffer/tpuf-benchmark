package datasource

import (
	"bufio"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

func TestReadRallyWikipediaDocument(t *testing.T) {
	const action = `{"index":{"_index":"wikipedia","_id":"abc"}}` + "\n"
	long := strings.Repeat("é", 70_000)
	r := bufio.NewReader(strings.NewReader(action + `{"title":"Article","content":"` + long + `"}` + "\n" +
		action + `{"title":"Redirect","redirect":"Article","content":null}`))
	doc, err := readRallyWikipediaDocument(r)
	if err != nil || doc.Title != "Article" || doc.Content != long ||
		doc.ID != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatalf("document: ID=%s, title=%s, content length=%d, error=%v", doc.ID, doc.Title, len(doc.Content), err)
	}
	redirect, err := readRallyWikipediaDocument(r)
	if err != nil || redirect.Title != "Redirect" || redirect.Content != "" || redirect.ID != doc.ID {
		t.Fatalf("redirect: %+v, %v", redirect, err)
	}
	if _, err := readRallyWikipediaDocument(r); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}

	for _, input := range []string{"{", "{}\n", action, action + "{", action + "{}\n"} {
		if _, err := readRallyWikipediaDocument(bufio.NewReader(strings.NewReader(input))); err == nil {
			t.Errorf("expected an error for %q", input)
		}
	}
}

func TestSampleRallyWikipediaQueries(t *testing.T) {
	const header = "query,probability\n"
	got, err := sampleRallyWikipediaQueries(strings.NewReader(header+"Durand (2023),1\n\"--MIXED, Case\",3\n0,0\n"), 12, 42)
	const a, b = "durand 2023 ", " mixed case"
	want := []string{b, a, b, a, b, b, b, a, b, a, a, b}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %q, %v; expected CPython random.choices result %q", got, err, want)
	}
	for _, input := range []string{"", "title,weight\n", header, header + "empty,0\n", header + "bad,NaN\n",
		header + "negative,-1\n", header + "infinite,+Inf\n", header + "extra,1,2\n"} {
		if _, err := sampleRallyWikipediaQueries(strings.NewReader(input), 10, 42); err == nil {
			t.Errorf("expected an error for %q", input)
		}
	}
}

func TestRallyRandomMatchesCPythonAcrossBatches(t *testing.T) {
	rng := newRallyRandom(42)
	want := map[int]float64{0: 0.6394267984578837, 311: 0.21007653833975404, 312: 0.24952973922292443, 99999: 0.5832142839103495}
	for i := range 100_000 {
		got := rng.float64()
		if value, ok := want[i]; ok && got != value {
			t.Fatalf("draw %d: got %.17g, want %.17g", i, got, value)
		}
	}
}
