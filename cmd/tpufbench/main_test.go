package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/turbopuffer/tpuf-benchmark/pkg/bench"
	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
)

func TestRunSanityUsesProvidedNamespace(t *testing.T) {
	const namespace = "benchmark_sanity"
	requests := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case requests <- r.Method + " " + r.URL.Path:
		default:
		}
		http.Error(w, "stop after checking the namespace", http.StatusBadRequest)
	}))
	defer server.Close()

	cfg := bench.ServiceConfig{Endpoint: server.URL, APIKey: "test"}
	client := cfg.NewClient()
	if err := runSanity(t.Context(), &client, namespace, output.NewLogger(io.Discard)); err == nil {
		t.Fatal("expected the sanity check to stop on the mock DELETE error")
	}
	select {
	case got := <-requests:
		if want := "DELETE /v2/namespaces/" + namespace; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	default:
		t.Fatal("sanity check made no request")
	}
}
