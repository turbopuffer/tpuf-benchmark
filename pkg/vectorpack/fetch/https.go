// Package fetch downloads public vector files without a service client.
package fetch

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

var client = &http.Client{
	Timeout: 15 * time.Minute,
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		h := req.URL.Hostname()
		if len(via) > 5 || req.URL.Scheme != "https" || req.URL.User != nil || req.URL.Port() != "" || !(h == "huggingface.co" || strings.HasSuffix(h, ".huggingface.co") || strings.HasSuffix(h, ".hf.co")) {
			return errors.New("unexpected redirect downloading embeddings")
		}
		return nil
	},
}

// Get implements vectorpack.Fetch. Only public, revision-pinned files are used.
func Get(ctx context.Context, url string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if req.URL.Scheme != "https" || req.URL.Host != "huggingface.co" || req.URL.User != nil {
		return nil, errors.New("unexpected vector source")
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, errors.New("failed to fetch public embeddings")
	}
	return resp.Body, nil
}
