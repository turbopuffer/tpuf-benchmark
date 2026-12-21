package runner

import (
	"math"
	"slices"

	"github.com/RaduBerinde/tdigest"
)

// Sample records one attempted operation. Client and Server use milliseconds.
type Sample struct {
	Billed                bool
	Queried, Returned     float64
	Class                 int
	Namespace             int   // ordinal in the caller's namespace list
	Bytes                 int   // request bytes for a batch write
	Exhaustive            int64 // exhaustive search count
	Write, Success, Empty bool
	Unindexed             int
	Cache                 string
	Client, Server        float64
	Finished              float64 // seconds from the start of this step
}

// Metrics counts attempts and measures client latency for successful requests.
// The zero value keeps exact samples. Use NewStreamingMetrics for long runs.
// Calls must be serialized.
type Metrics struct {
	Success, Failed int
	exact           []float64
	sorted          bool
	digest          *tdigest.Builder
}

// NewStreamingMetrics estimates quantiles with bounded memory.
func NewStreamingMetrics() *Metrics {
	d := tdigest.MakeBuilder(128)
	return &Metrics{digest: &d}
}

func (m *Metrics) Record(x Sample) {
	if !x.Success {
		m.Failed++
		return
	}
	m.Success++
	if m.digest != nil {
		m.digest.Add(x.Client, 1)
	} else {
		m.exact = append(m.exact, x.Client)
		m.sorted = false
	}
}

func (m *Metrics) Reset() {
	m.Success, m.Failed = 0, 0
	m.exact = m.exact[:0]
	if m.digest != nil {
		m.digest.Reset()
	}
}

// Quantile returns the client latency in milliseconds at q in [0,1].
// Exact measurements use nearest rank. Empty windows return zero.
func (m *Metrics) Quantile(q float64) float64 {
	if !(q >= 0 && q <= 1) {
		return math.NaN()
	}
	if m.Success == 0 {
		return 0
	}
	if m.digest != nil {
		d := m.digest.Digest()
		return d.Quantile(q)
	}
	if !m.sorted {
		slices.Sort(m.exact)
		m.sorted = true
	}
	return quantile(m.exact, q)
}

func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[max(0, int(math.Ceil(q*float64(len(sorted))))-1)]
}

// Throughput counts successful requests per second over the measured window,
// including the time to drain requests in that stream.
func Throughput(success int, seconds float64) float64 {
	if seconds <= 0 {
		return 0
	}
	return float64(success) / seconds
}
