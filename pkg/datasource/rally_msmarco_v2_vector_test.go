package datasource

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
)

func TestRallyV2Document(t *testing.T) {
	var emb [rallyV2VectorBytes]byte
	binary.BigEndian.PutUint32(emb[:], math.Float32bits(-0.25))
	binary.BigEndian.PutUint32(emb[4:], math.Float32bits(0.5))
	raw := fmt.Sprintf(`{"docid":"01_42","text":"ignored","emb":"%s"}`, base64.StdEncoding.EncodeToString(emb[:]))
	out, err := renderRallyV2Document([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		ID     int64
		Vector []byte
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.ID != 1<<32|42 || len(doc.Vector) != len(emb) ||
		binary.LittleEndian.Uint32(doc.Vector) != math.Float32bits(-0.25) ||
		binary.LittleEndian.Uint32(doc.Vector[4:]) != math.Float32bits(0.5) ||
		strings.Contains(out, "ignored") {
		t.Fatalf("incorrect transformed document %s", out[:min(len(out), 80)])
	}
	for _, invalid := range []string{`{}`, `{"docid":"00_1","emb":"AQ=="}`, strings.Replace(raw, "01_42", "bad", 1)} {
		if _, err := renderRallyV2Document([]byte(invalid)); err == nil {
			t.Fatalf("accepted malformed document")
		}
	}
}

func TestRallyV2Queries(t *testing.T) {
	vector := "[" + strings.Repeat("0,", 1023) + "1]"
	queries, err := loadRallyV2Queries(strings.NewReader(vector + "\n" + vector + "\n"))
	if err != nil || len(queries) != 2 || queries[0] != vector {
		t.Fatalf("got %d queries and %v", len(queries), err)
	}
	for _, invalid := range []string{"", "[0]", "invalid"} {
		if _, err := loadRallyV2Queries(strings.NewReader(invalid)); err == nil {
			t.Fatalf("accepted invalid query file %q", invalid)
		}
	}
}

func TestRallyV2Recall(t *testing.T) {
	vector := "[" + strings.Repeat("0,", 1023) + "1]"
	neighbors := make([]string, 10)
	for i := range neighbors {
		neighbors[i] = fmt.Sprintf(`["01_%d",0.5]`, i)
	}
	query := fmt.Sprintf(`{"emb":%s,"ids":[%s]}`+"\n", vector, strings.Join(neighbors, ","))
	samples, err := loadRallyV2Recall(strings.NewReader(strings.Repeat(query, 76)))
	if err != nil || len(samples) != 76 || samples[75].Vector != vector || samples[0].Neighbors[9] != 1<<32|9 {
		t.Fatalf("got %d recall samples and %v", len(samples), err)
	}
	if _, err := loadRallyV2Recall(strings.NewReader(query)); err == nil {
		t.Fatal("accepted incomplete recall file")
	}
}
