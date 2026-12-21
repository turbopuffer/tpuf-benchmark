package runner

import "slices"

type Latency struct {
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
}

type Billing struct {
	Count    int     `json:"samples"`
	Queried  float64 `json:"queried_bytes"`
	Returned float64 `json:"returned_bytes"`
}

type Summary struct {
	Billing      *Billing `json:"billing,omitempty"`
	Planned      int      `json:"planned"`
	Sent         int      `json:"sent"`
	Success      int      `json:"success"`
	Failed       int      `json:"failed"`
	Skipped      int      `json:"skipped"`
	Empty        int      `json:"empty"`
	Cold         int      `json:"cold"`
	Warm         int      `json:"warm"`
	Hot          int      `json:"hot"`
	Unindexed    int      `json:"unindexed_queries"`
	MaxUnindexed int      `json:"max_unindexed_documents_per_query,omitempty"`
	Client       Latency  `json:"client"`
	Server       Latency  `json:"server"`
}

// Step summarizes one offered query rate, including updates and missed arrivals.
type Step struct {
	StartedMS     int64   `json:"started_unix_ms,omitempty"`
	QPS           int     `json:"offered_qps"`
	Achieved      float64 `json:"successful_qps"`
	Seconds       float64 `json:"elapsed_seconds"`
	SearchSeconds float64 `json:"search_elapsed_seconds,omitempty"`
	// Skip reasons combine both streams. Canceled arrivals are excluded.
	SkippedLate int       `json:"skipped_late,omitempty"`
	SkippedBusy int       `json:"skipped_busy,omitempty"`
	All         Summary   `json:"reads"`
	Families    []Summary `json:"families"`
	Writes      Summary   `json:"updates"`
}

type measurements struct {
	client  Metrics
	server  []float64
	summary Summary
}

func (m *measurements) record(x Sample) {
	m.client.Record(x)
	if !x.Success {
		return
	}
	m.server = append(m.server, x.Server)
	s := &m.summary
	if x.Billed {
		if s.Billing == nil {
			s.Billing = &Billing{}
		}
		s.Billing.Count++
		s.Billing.Queried += x.Queried
		s.Billing.Returned += x.Returned
	}
	if x.Empty {
		s.Empty++
	}
	if x.Unindexed > 0 {
		s.MaxUnindexed = max(s.MaxUnindexed, x.Unindexed)
		s.Unindexed++
	}
	switch x.Cache {
	case "hot":
		s.Hot++
	case "warm":
		s.Warm++
	case "cold":
		s.Cold++
	}
}

func (m *measurements) summarize() Summary {
	s := m.summary
	s.Success, s.Failed = m.client.Success, m.client.Failed
	s.Sent = s.Success + s.Failed
	s.Skipped = s.Planned - s.Sent
	s.Client = Latency{m.client.Quantile(.50), m.client.Quantile(.95), m.client.Quantile(.99)}
	slices.Sort(m.server)
	s.Server = Latency{quantile(m.server, .50), quantile(m.server, .95), quantile(m.server, .99)}
	return s
}

// Mix describes a deterministic assignment of query sequence numbers to
// zero-based families. Class must also cover requests that were skipped.
type Mix struct {
	Families int
	Class    func(sequence int) int
}

// Reduce summarizes a measured window. The read rate includes time spent
// draining reads but excludes any additional time waiting for writes.
// An invalid family assignment returns the zero Step.
func (m Mix) Reduce(samples []Sample, qps, updates, seconds int, elapsed float64) Step {
	w := m.newWindow(seconds * qps)
	if w == nil {
		return Step{}
	}
	for _, x := range samples {
		if !x.Write && (x.Class < 0 || x.Class >= m.Families) {
			return Step{}
		}
		w.record(x)
	}
	return w.step(qps, updates, seconds, elapsed)
}

type window struct {
	reads, writes measurements
	families      []measurements
	lastSearch    float64
}

// Count the entire offered mix before sending traffic, including arrivals
// that may be skipped. A single family can reuse the aggregate summary.
func (m Mix) newWindow(planned int) *window {
	if m.Families < 1 || m.Class == nil {
		return nil
	}
	w := &window{}
	w.reads.summary.Planned = planned
	if m.Families > 1 {
		w.families = make([]measurements, m.Families)
	}
	for i := range planned {
		family := m.Class(i)
		if family < 0 || family >= m.Families {
			return nil
		}
		if w.families != nil {
			w.families[family].summary.Planned++
		}
	}
	return w
}

func (w *window) record(x Sample) error {
	if x.Write {
		w.writes.record(x)
	} else {
		w.lastSearch = max(w.lastSearch, x.Finished)
		w.reads.record(x)
		if w.families != nil {
			w.families[x.Class].record(x)
		}
	}
	return nil
}

func (w *window) step(qps, updates, seconds int, elapsed float64) Step {
	w.writes.summary.Planned = seconds * updates
	v := Step{
		QPS: qps, Seconds: elapsed,
		All: w.reads.summarize(), Writes: w.writes.summarize(),
	}
	if w.families == nil {
		v.Families = []Summary{v.All}
	} else {
		for i := range w.families {
			v.Families = append(v.Families, w.families[i].summarize())
		}
	}
	// A final outstanding write can outlast every search. Preserve the
	// full step duration for write throughput and server-side correlation.
	if v.Writes.Planned > 0 && w.lastSearch > 0 && elapsed >= float64(seconds) {
		v.SearchSeconds = max(w.lastSearch, float64(seconds))
	}
	v.Achieved = v.SearchRate(seconds)
	return v
}

func (x Step) SearchRate(window int) float64 {
	duration := x.Seconds
	if x.SearchSeconds > 0 {
		duration = x.SearchSeconds
	}
	return Throughput(x.All.Success, max(duration, float64(window)))
}
