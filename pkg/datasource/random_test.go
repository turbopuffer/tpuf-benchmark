package datasource

import "testing"

func TestRandomQueryVectorStream(t *testing.T) {
	ctx := t.Context()
	ds := RandomDatasource(ctx, Config{VectorDimensions: 4, Seed: 1})
	docs := ds.FuncMap(ctx)["vector"].(func(int) string)
	queries := ds.FuncMap(ctx)["query_vector"].(func(int) string)
	for range 5 {
		if doc, query := docs(4), queries(4); doc == query {
			t.Fatalf("query stream repeated document vector %s", doc)
		}
	}
}
