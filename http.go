package stream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ServeHTTP serves GET and metadata-only HEAD. Callers own authorization,
// validators and conditional request handling. Only single ranges are accepted.
// Wrappers around network writers must support ResponseController write
// deadlines (or Unwrap) and propagate http.ErrAbortHandler.
func (s *Session) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.serve(nil, w, r)
}

// ServePlayback is like ServeHTTP, but uses gaps between consecutive GETs
// to fetch up to 8 MiB more for active playback. The caller must authorize
// each request and cancel its context on revoke. Pass the longer-lived lease
// context to bound work after a successful response; the request deadline
// also applies, but normal HTTP completion does not revoke the lease.
func (s *Session) ServePlayback(lease context.Context, w http.ResponseWriter, r *http.Request) {
	s.serve(lease, w, r)
}

func (s *Session) serve(lease context.Context, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	// Don't let net/http drain an unfinished HTTP/1 request while writing
	// the first media bytes. A write deadline cannot interrupt that read.
	if r.ContentLength != 0 || len(r.TransferEncoding) > 0 {
		if r.ProtoMajor == 1 {
			w.Header().Set("Connection", "close")
			http.NewResponseController(w).SetReadDeadline(time.Now())
		}
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if s.ctx.Err() != nil || (lease != nil && lease.Err() != nil) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Accept-Ranges", "bytes")
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", s.info.MediaType)
		w.Header().Set("Content-Length", strconv.FormatInt(s.info.Length, 10))
		w.WriteHeader(http.StatusOK)
		return
	}
	out := &response{ResponseWriter: w, file: s.info, length: s.info.Length}
	if ranges := r.Header.Values("Range"); len(ranges) > 0 {
		var ok bool
		out.start, out.length, ok = byteRange(ranges[0], s.info.Length)
		if !ok || len(ranges) != 1 {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", s.info.Length))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		out.partial = true
	}
	var complete func()
	if lease != nil {
		deadline, _ := r.Context().Deadline()
		complete = s.beginRange(lease, deadline, out.start, out.length)
	}
	err := s.read(r.Context(), out.start, out.length, out.write)
	if err == nil {
		if complete != nil && r.Context().Err() == nil {
			complete()
		}
		return
	}
	if out.sent {
		panic(http.ErrAbortHandler)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		w.WriteHeader(http.StatusGatewayTimeout)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}

// Delay the success status until the first verified bytes exist.
type response struct {
	http.ResponseWriter
	file          File
	start, length int64
	partial, sent bool
}

func (w *response) write(ctx context.Context, p []byte) error {
	// Interrupt backpressure on either request cancellation or lease loss.
	// Join the callback before returning ownership of the writer to net/http.
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now())
		close(finished)
	})
	defer func() {
		if !stop() {
			<-finished
		}
	}()
	if !w.sent {
		w.Header().Set("Content-Type", w.file.MediaType)
		w.Header().Set("Content-Length", strconv.FormatInt(w.length, 10))
		if w.partial {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", w.start, w.start+w.length-1, w.file.Length))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		w.sent = true
	}
	_, err := w.ResponseWriter.Write(p)
	return err
}

func byteRange(value string, size int64) (start, length int64, ok bool) {
	unit, pair, found := strings.Cut(value, "=")
	if !found || !strings.EqualFold(unit, "bytes") {
		return
	}
	a, b, found := strings.Cut(pair, "-")
	if !found {
		return
	}
	end := size - 1
	if b != "" {
		n, err := strconv.ParseUint(b, 10, 63)
		if err != nil {
			return
		}
		if a == "" {
			length = min(size, int64(n))
			return size - length, length, length > 0
		}
		end = min(end, int64(n))
	}
	n, err := strconv.ParseUint(a, 10, 63)
	if err != nil || int64(n) > end {
		return
	}
	return int64(n), end - int64(n) + 1, true
}
