package bench

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"text/template"

	"github.com/dustin/go-humanize"
	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
	"github.com/turbopuffer/tpuf-benchmark/pkg/runner"
	"github.com/turbopuffer/turbopuffer-go"
	"github.com/turbopuffer/turbopuffer-go/option"
)

// setupNamespaces configures all the namespaces we'll be benchmarking with and
// pre-populates them with data according to the provided flags.
//
// Returns the namespaces themselves and their associated sizes.
func setupNamespaces(
	ctx context.Context,
	client *turbopuffer.Client,
	def *Definition,
	cfg RuntimeConfig,
	logger *output.Logger,
) ([]*Namespace, []int, error) {
	if def.Namespaces == 0 {
		return nil, nil, errors.New("namespace count must be greater than 0")
	}

	// Load all the namespace objects
	namespaces := make([]*Namespace, def.Namespaces)
	for i := range def.Namespaces {
		namespaces[i] = NewNamespace(ctx, client,
			fmt.Sprintf("%s_%d", cfg.NamespacePrefix, i))
	}

	// Generate sizes for each namespace
	sizes := make([]int, def.Namespaces)
	switch def.Setup.NamespaceSizeDistribution {
	case "uniform":
		logger.Detailf("using uniform size distribution for namespaces")
		eachSize := int64(def.Setup.DocumentCount) / int64(def.Namespaces)
		logger.Detailf("%d documents per namespace", eachSize)
		for i := range sizes {
			sizes[i] = int(eachSize)
		}
	case "lognormal":
		logger.Detailf("using lognormal size distribution for namespaces")
		logger.Detailf("mu: %.3f, sigma: %.3f", def.Setup.NamespaceSizeLogNormalMu, def.Setup.NamespaceSizeLogNormalSigma)
		sizes = generateLognormalSizes(
			def.Namespaces,
			int64(def.Setup.DocumentCount),
			def.Setup.NamespaceSizeLogNormalMu,
			def.Setup.NamespaceSizeLogNormalSigma,
		)
		printSizeDistributionOverview(sizes, logger)
	default:
		return nil, nil, fmt.Errorf(
			"unsupported namespace size distribution: %s",
			def.Setup.NamespaceSizeDistribution,
		)
	}

	// Get the existing sizes of the namespaces.
	// If the namespace doesn't exist, the size will be 0.
	existingSizes, err := forEachNamespace(ctx, namespaces,
		func(ctx context.Context, ns *Namespace) (int, error) {
			size, err := ns.CurrentSize(ctx)
			if err != nil {
				return 0, fmt.Errorf("getting current size: %w", err)
			}
			if size > int64(math.MaxInt) {
				return 0, fmt.Errorf("namespace size too large: %d", size)
			}
			return int(size), nil
		})
	if err != nil {
		return nil, nil, err
	}

	// Check whether any namespaces already have data.
	var totalExisting int64
	for _, s := range existingSizes {
		totalExisting += int64(s)
	}
	if totalExisting > 0 {
		switch cfg.IfNonempty {
		case "clear":
			_, err := forEachNamespace(ctx, namespaces,
				func(ctx context.Context, ns *Namespace) (struct{}, error) {
					return struct{}{}, ns.Clear(ctx)
				})
			if err != nil {
				return nil, nil, fmt.Errorf("clearing namespaces: %w", err)
			}
		case "skip-upsert":
			return namespaces, existingSizes, nil
		case "abort":
			return nil, nil, fmt.Errorf(
				"namespaces are non-empty (%d existing documents); aborting due to --if-nonempty=abort",
				totalExisting,
			)
		default:
			return nil, nil, fmt.Errorf("unsupported --if-nonempty value: %q", cfg.IfNonempty)
		}
	}

	// Upsert documents into the namespaces.
	if err := upsertDocumentsToNamespaces(
		ctx, def.Setup.DocumentTemplate, def.Setup.UpsertTemplate, namespaces, sizes,
		cfg.NamespaceSetupConcurrency, cfg.NamespaceSetupConcurrencyMax,
		logger,
	); err != nil {
		return nil, nil, fmt.Errorf("upserting documents to namespaces: %w", err)
	}

	return namespaces, sizes, nil
}

// Split the rendered request once so setup batches can share both slices.
func splitUpsertTemplate(t Template) ([]byte, []byte, error) {
	const marker = "__UPSERT_BATCH__"
	var buf bytes.Buffer
	if err := t.Execute(&buf, struct{ UpsertBatchPlaceholder string }{marker}); err != nil {
		return nil, nil, fmt.Errorf("failed to execute upsert template: %w", err)
	}
	before, after, ok := bytes.Cut(buf.Bytes(), []byte(marker))
	if !ok {
		return nil, nil, errors.New("upsert template is missing .UpsertBatchPlaceholder")
	}
	if bytes.Contains(after, []byte(marker)) {
		return nil, nil, errors.New("upsert template must contain exactly one .UpsertBatchPlaceholder")
	}
	return before, after, nil
}

// upsertDocumentsToNamespaces upserts documents to the given namespaces, as
// fast as possible.
func upsertDocumentsToNamespaces(
	ctx context.Context,
	docTmpl Template,
	upsertTmpl Template,
	namespaces []*Namespace,
	sizes []int,
	setupConcurrency, setupConcurrencyMax int,
	logger *output.Logger,
) error {
	logger.NextStage(output.StageUpserting)
	logger.Detailf("upserting documents to namespaces: %d namespaces, %d sizes", len(namespaces), len(sizes))
	if len(namespaces) != len(sizes) {
		return errors.New("namespaces and sizes must be the same length")
	}
	var totalUpserts, maxDocs int
	for _, size := range sizes {
		totalUpserts += size
		maxDocs = max(maxDocs, size)
	}

	concurrentRequests := min(max(1, setupConcurrency*len(namespaces)), setupConcurrencyMax)
	task := logger.Task("upserting documents", totalUpserts)
	logger.Detailf("upserting documents with %d concurrent batches\n", concurrentRequests)

	requestPrefix, requestSuffix, err := splitUpsertTemplate(upsertTmpl)
	if err != nil {
		return err
	}

	// Smaller namespaces reuse prefixes of the largest namespace's stream.
	// Start the renderers with the upload context so a failed write stops them.
	var buffers <-chan prerenderedBuffer
	next := func(ctx context.Context, _ int) (runner.Batch, error) {
		if buffers == nil {
			buffers = prerenderTemplateBuffers(ctx, docTmpl.Template, runtime.GOMAXPROCS(0), uint64(maxDocs))
		}
		var pb prerenderedBuffer
		var open bool
		select {
		case <-ctx.Done():
			return runner.Batch{}, ctx.Err()
		case pb, open = <-buffers:
			if !open {
				return runner.Batch{}, io.ErrUnexpectedEOF
			}
		}
		if pb.err != nil {
			return runner.Batch{}, pb.err
		}
		write := func(ctx context.Context, i, rows int) error {
			docs := pb.getNDocuments(rows)
			_, _, err := namespaces[i].UpsertPrerendered(ctx,
				[][]byte{requestPrefix, docs, requestSuffix}, option.WithMaxRetries(20))
			if err != nil {
				return fmt.Errorf("failed to upsert documents: %w", err)
			}
			task.Advance(rows, "upserted %d (%s) documents", rows, humanize.Bytes(uint64(len(docs))))
			return nil
		}
		return runner.Batch{Rows: len(pb.Offsets), Write: write}, nil
	}
	_, err = runner.UploadBatches(ctx, sizes, concurrentRequests, next)
	if buffers != nil {
		// Wait for renderers to release the template before setup returns.
		for range buffers {
		}
	}
	return err
}

// prerenderedBuffer holds comma-separated documents or a rendering error.
type prerenderedBuffer struct {
	err    error
	Buffer []byte
	// Offsets is a list of byte offsets within the buffer where each document
	// begins. There are len(Offsets) documents in the buffer.
	Offsets []int
}

func (pb *prerenderedBuffer) getNDocuments(n int) []byte {
	if n > len(pb.Offsets) {
		panic(errors.New("n is greater than the number of offsets"))
	} else if n == len(pb.Offsets) {
		return pb.Buffer
	}
	// NB: -1 to exclude the trailing comma separator
	return pb.Buffer[:pb.Offsets[n]-1]
}

// prerenderTemplateBuffers launches goroutines to prerender the provided
// template into batches of up to 128 MiB of documents. It returns a channel of
// prerendered buffers. The concurrency parameter controls the number of worker
// goroutines to launch.
//
// When [maxDocs] documents have been pre-rendered, rendering stops, the
// goroutines exit, and the channel is closed. If the context is cancelled, the
// rendering stops early.
func prerenderTemplateBuffers(
	ctx context.Context,
	tmpl *template.Template,
	concurrency int,
	maxDocs uint64,
) <-chan prerenderedBuffer {
	const maxBytesPer = 128 << 20 // 128 MiB
	var (
		wg    sync.WaitGroup
		count atomic.Uint64
		ch    = make(chan prerenderedBuffer)
	)
	workers := min(uint64(concurrency), maxDocs)
	for range workers {
		wg.Go(func() {
			var buf bytes.Buffer
			var offsets []int
			// Reserve about 4 KiB per expected row for small setups. Large
			// workloads still preallocate a full batch for each renderer.
			const rowEstimate = 4 << 10
			buf.Grow(int(min(maxDocs/workers, maxBytesPer/rowEstimate)) * rowEstimate)

			flushBuf := func() prerenderedBuffer {
				pb := prerenderedBuffer{
					Buffer:  slices.Clone(buf.Bytes()),
					Offsets: slices.Clone(offsets),
				}
				buf.Reset()
				offsets = offsets[:0]
				return pb
			}

			for ctx.Err() == nil && count.Add(1) <= maxDocs {
				if buf.Len() > 0 {
					buf.WriteByte(',')
				}
				offsets = append(offsets, buf.Len())
				if err := tmpl.Execute(&buf, nil); err != nil {
					select {
					case ch <- prerenderedBuffer{err: fmt.Errorf("rendering document: %w", err)}:
					case <-ctx.Done():
					}
					return
				}
				if buf.Len() > maxBytesPer {
					select {
					case ch <- flushBuf():
					case <-ctx.Done():
						return
					}
				}
			}
			if ctx.Err() == nil && buf.Len() > 0 {
				// No further writes, so the last block can transfer ownership.
				select {
				case ch <- prerenderedBuffer{Buffer: buf.Bytes(), Offsets: offsets}:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	go func() {
		wg.Wait()
		close(ch)
	}()
	return ch
}
