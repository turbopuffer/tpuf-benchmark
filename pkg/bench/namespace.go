package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/turbopuffer/turbopuffer-go"
	"github.com/turbopuffer/turbopuffer-go/option"
	"github.com/turbopuffer/turbopuffer-go/packages/respjson"
	"golang.org/x/sync/errgroup"
)

// Namespace is a handle to a turbopuffer namespace, and is used
// to perform requests against the namespace.
type Namespace struct {
	client *turbopuffer.Client
	inner  turbopuffer.Namespace
}

// NewNamespace creates a new namespace handle with a given name.
// The namespace will use the provided HTTP client to make requests.
func NewNamespace(
	ctx context.Context,
	client *turbopuffer.Client,
	name string,
) *Namespace {
	return &Namespace{
		client: client,
		inner:  client.Namespace(name),
	}
}

// ID reports the ID of the namespace.
func (n *Namespace) ID() string {
	return n.inner.ID()
}

// Clear deletes all documents from the namespace, effectively resetting
// it to an empty state. This will delete all documents in the namespace.
func (n *Namespace) Clear(ctx context.Context) error {
	_, err := n.inner.DeleteAll(ctx, turbopuffer.NamespaceDeleteAllParams{})
	if err != nil {
		var apiErr *turbopuffer.Error
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			return nil // Namespace doesn't exist, nothing to clear
		}
		return fmt.Errorf("failed to clear namespace: %w", err)
	}
	return nil
}

// CurrentSize queries the namespace for its current size, i.e. the
// number of documents it contains.
func (n *Namespace) CurrentSize(ctx context.Context) (int64, error) {
	response, err := n.inner.Query(ctx, turbopuffer.NamespaceQueryParams{
		Consistency: turbopuffer.NamespaceQueryParamsConsistency{
			Level: turbopuffer.NamespaceQueryParamsConsistencyLevelEventual,
		},
		AggregateBy: map[string]turbopuffer.AggregateBy{
			"id_count": turbopuffer.NewAggregateByCount(),
		},
	})
	if err != nil {
		var apiErr *turbopuffer.Error
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			return 0, nil
		}
		return 0, fmt.Errorf("failed to get namespace size: %w", err)
	}
	count := response.Aggregations["id_count"].(respjson.Number)
	return count.Int64()
}

// PurgeCache purges the cache for the namespace, i.e. it ensures that
// the namespace is in a cold state when the benchmark begins.
func (n *Namespace) PurgeCache(ctx context.Context) error {
	url := fmt.Sprintf("/v1/namespaces/%s/_debug/purge_cache", n.ID())
	err := n.client.Get(ctx, url, nil, nil)
	if err != nil {
		var apiErr *turbopuffer.Error
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			return nil
		}
		return fmt.Errorf("failed to purge cache: %w", err)
	}
	return nil
}

// WarmCache warms the cache for the namespace, i.e. it ensures that the
// namespace is in a warm state when the benchmark begins.
func (n *Namespace) WarmCache(ctx context.Context) error {
	url := fmt.Sprintf("/v1/namespaces/%s/_debug/warm_cache", n.ID())
	err := n.client.Get(ctx, url, nil, nil)
	if err != nil {
		var apierr *turbopuffer.Error
		if errors.As(err, &apierr) {
			if apierr.StatusCode == http.StatusConflict {
				// Already warm; ignore.
				return nil
			}
		}
		return fmt.Errorf("failed to warm cache: %w", err)
	}
	return nil
}

// Upsert upserts a number of documents into the namespace, generating
// the documents using its upsert template. The caller must be aware of
// batch sizes, and tune accordingly (i.e. the API may not accept more
// than a certain number of documents in a single request).
func (n *Namespace) Upsert(ctx context.Context, numDocs int, docTmpl, upsertTmpl Template) (time.Duration, int, error) {
	var docsBuf bytes.Buffer
	for range numDocs {
		if docsBuf.Len() > 0 {
			docsBuf.WriteByte(',')
		}
		if err := docTmpl.Execute(&docsBuf, nil); err != nil {
			return 0, 0, fmt.Errorf("exec doc template: %w", err)
		}
	}

	var upsertBuf bytes.Buffer
	if err := upsertTmpl.Execute(&upsertBuf, struct {
		UpsertBatchPlaceholder string
	}{
		UpsertBatchPlaceholder: "__UPSERT_BATCH__",
	}); err != nil {
		return 0, 0, fmt.Errorf("failed to execute upsert template: %w", err)
	}

	before, after, ok := bytes.Cut(upsertBuf.Bytes(), []byte("__UPSERT_BATCH__"))
	if !ok {
		return 0, 0, fmt.Errorf("failed to cut upsert request")
	}

	return n.UpsertPrerendered(ctx, [][]byte{before, docsBuf.Bytes(), after})
}

type multiSliceReader struct {
	slices [][]byte
	idx    int
	offset int
}

func (msr *multiSliceReader) Read(p []byte) (n int, err error) {
	if msr.idx >= len(msr.slices) {
		return 0, io.EOF
	}
	slice := msr.slices[msr.idx]
	remaining := len(slice) - msr.offset

	if remaining <= 0 {
		msr.idx++
		msr.offset = 0
		return msr.Read(p)
	}

	cl := min(len(p), remaining)
	copy(p, slice[msr.offset:msr.offset+cl])
	msr.offset += cl
	return cl, nil
}

func readerOverSlices(slices [][]byte) io.ReadCloser {
	if len(slices) == 0 {
		return nil
	} else if len(slices) == 1 {
		return io.NopCloser(bytes.NewReader(slices[0]))
	}
	return io.NopCloser(&multiSliceReader{slices: slices})
}

// UpsertPrerendered is the same as `Upsert()`, but instead of generating
// the documents using the upsert template, it takes the upsert request body
// as a parameter. This is used for pre-rendered documents, i.e. when we
// are upserting a ton of documents and want to avoid burning excessive CPU.
func (n *Namespace) UpsertPrerendered(
	ctx context.Context,
	upsertChunks [][]byte,
	opts ...option.RequestOption,
) (time.Duration, int, error) {
	start := time.Now()

	var totalByteSize int
	for _, chunk := range upsertChunks {
		totalByteSize += len(chunk)
	}

	// Set the (*http.Request).GetBody() function to return a reader over the upsert
	// chunks, s.t. the request body can be read multiple times if needed (e.g. for retries).
	opts = append(opts, option.WithRequestBodyFunc(func() (io.ReadCloser, error) {
		return readerOverSlices(upsertChunks), nil
	}, int64(totalByteSize)), option.WithHeader("Content-Type", "application/json"))

	var respBytes []byte
	if err := n.client.Post(
		ctx,
		fmt.Sprintf("/v2/namespaces/%s", n.ID()),
		nil,        /*params=nil; we use a request option instead*/
		&respBytes, /* TODO(jackson): remove once the SDK supports nil */
		opts...); err != nil {
		return 0, 0, fmt.Errorf("failed to upsert documents: %w", err)
	}
	return time.Since(start), totalByteSize, nil
}

// Query queries the namespace for a given query, generating the query
// using its query template. Returns server timing information as well as
// client time duration if successful, i.e. we don't care about the actual
// query result.
func (n *Namespace) Query(ctx context.Context, maxRetries int, queryTmpl Template) (*turbopuffer.QueryPerformance, time.Duration, error) {
	perf, _, elapsed, err := n.QueryWithData(ctx, maxRetries, queryTmpl, nil, false)
	return perf, elapsed, err
}

// QueryWithData renders queryTmpl with data and executes the query. When
// extractIDs is true, the returned row IDs are parsed and returned in rank
// order for recall evaluation.
func (n *Namespace) QueryWithData(
	ctx context.Context,
	maxRetries int,
	queryTmpl Template,
	data any,
	extractIDs bool,
) (*turbopuffer.QueryPerformance, []int64, time.Duration, error) {
	var buf bytes.Buffer
	if err := queryTmpl.Execute(&buf, data); err != nil {
		return nil, nil, 0, fmt.Errorf("failed to execute query template: %w", err)
	}
	return n.queryRaw(ctx, maxRetries, buf.Bytes(), extractIDs)
}

func (n *Namespace) queryRaw(
	ctx context.Context,
	maxRetries int,
	body []byte,
	extractIDs bool,
) (*turbopuffer.QueryPerformance, []int64, time.Duration, error) {
	var response turbopuffer.NamespaceQueryResponse
	var opts []option.RequestOption
	if maxRetries != 0 {
		opts = append(opts, option.WithMaxRetries(maxRetries))
	}
	start := time.Now()
	url := fmt.Sprintf("/v2/namespaces/%s/query", n.ID())
	if err := n.client.Post(ctx, url, body, &response, opts...); err != nil {
		var apiErr *turbopuffer.Error
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			return nil, nil, 0, nil
		}
		return nil, nil, 0, fmt.Errorf("failed to query namespace: %w", err)
	}
	elapsed := time.Since(start)

	var ids []int64
	if extractIDs {
		ids = make([]int64, 0, len(response.Rows))
		for _, row := range response.Rows {
			idVal, ok := row["id"]
			if !ok {
				continue
			}
			if id, ok := parseRowID(idVal); ok {
				ids = append(ids, id)
			}
		}
	}

	return &response.Performance, ids, elapsed, nil
}

func parseRowID(v any) (int64, bool) {
	switch id := v.(type) {
	case int64:
		return id, true
	case uint64:
		return int64(id), true
	case float64:
		return int64(id), true
	case json.Number:
		n, err := id.Int64()
		return n, err == nil
	case respjson.Number:
		n, err := id.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(id, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

// Pin pins the namespace with the requested replica count via PATCH metadata.
func (n *Namespace) Pin(ctx context.Context, replicas int) error {
	url := fmt.Sprintf("/v1/namespaces/%s/metadata", n.ID())
	body := map[string]any{
		"pinning": map[string]any{
			"replicas": replicas,
		},
	}
	if err := n.client.Patch(ctx, url, body, nil); err != nil {
		return fmt.Errorf("failed to pin namespace %s to %d replica(s): %w", n.ID(), replicas, err)
	}
	return nil
}

// ReadyPinReplicas returns the number of warm, ready pinned replicas reported
// by GET /v1/namespaces/<id>/metadata.
func (n *Namespace) ReadyPinReplicas(ctx context.Context) (int, error) {
	url := fmt.Sprintf("/v1/namespaces/%s/metadata", n.ID())
	var resp struct {
		Pinning *struct {
			Status *struct {
				ReadyReplicas int `json:"ready_replicas"`
			} `json:"status"`
		} `json:"pinning"`
	}
	if err := n.client.Get(ctx, url, nil, &resp); err != nil {
		return 0, fmt.Errorf("failed to read pinning metadata for %s: %w", n.ID(), err)
	}
	if resp.Pinning == nil || resp.Pinning.Status == nil {
		return 0, nil
	}
	return resp.Pinning.Status.ReadyReplicas, nil
}

// Metadata queries for namespace metadata.
func (n *Namespace) Metadata(ctx context.Context) (*turbopuffer.NamespaceMetadata, error) {
	return n.inner.NamespaceService.Metadata(ctx, turbopuffer.NamespaceMetadataParams{})
}

// CacheTemperature is an enum over the possible cache temperatures
// reported by the turbopuffer API for a given query.
type CacheTemperature string

// Possible cache temperatures reported by the turbopuffer API.
const (
	CacheTemperatureHot  CacheTemperature = "hot"
	CacheTemperatureWarm CacheTemperature = "warm"
	CacheTemperatureCold CacheTemperature = "cold"
)

// Valid returns true if the provided CacheTemperature is valid
func (ct CacheTemperature) Valid() bool {
	switch ct {
	case CacheTemperatureHot, CacheTemperatureWarm, CacheTemperatureCold:
		return true
	default:
		return false
	}
}

// All returns a slice of all possible CacheTemperature values.
func AllCacheTemperatures() []CacheTemperature {
	return []CacheTemperature{
		CacheTemperatureCold,
		CacheTemperatureWarm,
		CacheTemperatureHot,
	}
}

// forEachNamespace calls fn for each namespace in parallel with bounded
// concurrency, returning results in the same order as the input slice.
func forEachNamespace[T any](
	ctx context.Context,
	namespaces []*Namespace,
	fn func(ctx context.Context, ns *Namespace) (T, error),
) ([]T, error) {
	results := make([]T, len(namespaces))
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(128)
	for i, ns := range namespaces {
		eg.Go(func() error {
			v, err := fn(ctx, ns)
			if err != nil {
				return err
			}
			results[i] = v
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return results, nil
}
