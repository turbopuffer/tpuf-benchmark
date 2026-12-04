package datasource

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadRallyPassageDocument(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("{\"id\":\"0\",\"text\":\"first\",\"text_expansion_elser\":{\"token\":1}}\n{\"id\":\"1\",\"text\":\"\"}"))
	for _, want := range []string{`{"id":"0","text":"first"}`, `{"id":"1","text":""}`} {
		if got, err := readRallyPassageDocument(r); err != nil || got != want {
			t.Fatalf("got %q, %v; want %s", got, err, want)
		}
	}
	if _, err := readRallyPassageDocument(r); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want EOF", err)
	}
	if _, err := readRallyPassageDocument(bufio.NewReader(strings.NewReader(`{"id":"1"}`))); err == nil {
		t.Fatal("accepted missing text")
	}
}

func TestRallyPassageQueryCycles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, rallyPassageQueriesKey),
		[]byte(`[{"query":"Hello?"},{"query":"Day Two."}]`), 0600); err != nil {
		t.Fatal(err)
	}
	ds := Make(t.Context(), DatasourceRallyMSMARCOPassage, Config{CacheDir: dir})
	next := ds.FuncMap(t.Context())["rally_passage_query"].(func() (string, error))
	for _, want := range []string{"Hello?", "Day Two.", "Hello?"} {
		if got, err := next(); err != nil || got != want {
			t.Fatalf("got %q, %v; want %q", got, err, want)
		}
	}
	for _, invalid := range []string{`[]`, `[{"id":"x"}]`, `["broken"]`, `[] {}`} {
		if _, err := loadRallyPassageQueries(strings.NewReader(invalid)); err == nil {
			t.Fatalf("accepted %q", invalid)
		}
	}
}
