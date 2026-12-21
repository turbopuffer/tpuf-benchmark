package datasource

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Pinned public datasets have no service credentials or cookies.
var publicDatasetClient = &http.Client{
	Timeout: 15 * time.Minute,
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		h := req.URL.Hostname()
		allowed := h == "huggingface.co" || strings.HasSuffix(h, ".huggingface.co") || strings.HasSuffix(h, ".hf.co")
		if !allowed || len(via) > 5 || req.URL.Scheme != "https" || req.URL.User != nil || req.URL.Port() != "" {
			return errors.New("unexpected redirect downloading embeddings")
		}
		return nil
	},
}

// Optional checks apply equally to cached files and incoming downloads.
// A download is verified while writing, before the cache entry is visible.
type fileCheck struct {
	size   int64
	sha256 string
}

type checkedReader struct {
	ctx context.Context
	r   io.Reader
}

func (c checkedReader) Read(b []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(b)
}

func (s *fileCheck) copy(ctx context.Context, w io.Writer, r io.Reader) error {
	if s == nil {
		_, err := io.Copy(w, r)
		return err
	}
	size := s.size
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), io.LimitReader(checkedReader{ctx, r}, size+1))
	if err != nil {
		return err
	}
	if n != size || fmt.Sprintf("%x", h.Sum(nil)) != s.sha256 {
		return errors.New("dataset file size or checksum mismatch")
	}
	return nil
}
