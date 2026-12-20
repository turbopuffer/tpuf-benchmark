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
	// Keep the private measurement window for matching server-side utilization.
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

// Sample records one attempted operation. Client and Server use milliseconds.
type Sample struct {
	Billed                bool
	Queried, Returned     float64
	Class                 int
	Write, Success, Empty bool
	Unindexed             int
	Cache                 string
	Client, Server        float64
	Finished              float64 // seconds from the start of this step
}

func percentile(sorted []float64, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[(len(sorted)*p+99)/100-1]
}

func percentiles(times []float64) Latency {
	slices.Sort(times)
	return Latency{percentile(times, 50), percentile(times, 95), percentile(times, 99)}
}

func summarize(samples []Sample, planned int) Summary {
	m := Summary{Planned: planned, Sent: len(samples), Skipped: planned - len(samples)}
	var c, s []float64
	for _, x := range samples {
		if !x.Success {
			m.Failed++
			continue
		}
		m.Success++
		if x.Billed {
			if m.Billing == nil {
				m.Billing = &Billing{}
			}
			m.Billing.Count++
			m.Billing.Queried += x.Queried
			m.Billing.Returned += x.Returned
		}
		c = append(c, x.Client)
		s = append(s, x.Server)
		if x.Empty {
			m.Empty++
		}
		if x.Unindexed > 0 {
			m.MaxUnindexed = max(m.MaxUnindexed, x.Unindexed)
			m.Unindexed++
		}
		switch x.Cache {
		case "hot":
			m.Hot++
		case "warm":
			m.Warm++
		case "cold":
			m.Cold++
		}
	}
	m.Client = percentiles(c)
	m.Server = percentiles(s)
	return m
}

// Mix describes a deterministic assignment of query sequence numbers to
// zero-based families. Class must also cover requests that were skipped.
type Mix struct {
	Families int
	Class    func(sequence int) int
}

// Reduce summarizes a measured window. The read rate includes time spent
// draining reads but excludes any additional time waiting for writes.
func (m Mix) Reduce(samples []Sample, qps, updates, seconds int, elapsed float64) Step {
	var reads, writes []Sample
	var lastSearch float64
	by := make([][]Sample, m.Families)
	for _, x := range samples {
		if x.Write {
			writes = append(writes, x)
		} else {
			lastSearch = max(lastSearch, x.Finished)
			reads = append(reads, x)
			by[x.Class] = append(by[x.Class], x)
		}
	}
	planned := seconds * qps
	counts := make([]int, len(by))
	for i := range planned {
		counts[m.Class(i)]++
	}
	v := Step{QPS: qps, Seconds: elapsed, All: summarize(reads, planned), Writes: summarize(writes, seconds*updates)}
	for i, group := range by {
		v.Families = append(v.Families, summarize(group, counts[i]))
	}
	// A final outstanding write can outlast every search. Preserve the
	// full step duration for write throughput and server-side correlation.
	if v.Writes.Planned > 0 && lastSearch > 0 && elapsed >= float64(seconds) {
		v.SearchSeconds = max(lastSearch, float64(seconds))
	}
	v.Achieved = v.SearchRate(seconds)
	return v
}

func (x Step) SearchRate(window int) float64 {
	// Older workers recorded only the combined duration.
	duration := x.Seconds
	if x.SearchSeconds > 0 {
		duration = x.SearchSeconds
	}
	return float64(x.All.Success) / max(duration, float64(window))
}
