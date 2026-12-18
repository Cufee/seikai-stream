// Package stream serves immutable torrent files to byte-seeking players.
//
// The default build provides the Go engine through New. With cgo enabled,
// -tags=seikai_native selects the native backend and NewNativeSession.
// Use -tags=seikai_native,seikai_compare to include both backends.
// Without cgo, the Go engine remains available in all three builds.
package stream

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// File identifies a representation independently of its cache location.
type File struct {
	InfoHash  string
	Index     int
	Length    int64
	MediaType string
}

type priority uint8

const (
	play priority = iota
	warm
	idle
)

type emitBytes func(context.Context, []byte) error

// Both transports share the same HTTP, warmup, and lease semantics.
type mediaSource interface {
	read(context.Context, int64, int64, priority, emitBytes) error
	buffered(offset, limit int64) int64
	close()
}

// Session pins one file until Close. It can serve simultaneous requests.
type Session struct {
	source        mediaSource
	offset, piece int64
	info          File
	ctx           context.Context
	cancel        context.CancelFunc
	active        sync.RWMutex
	once          sync.Once

	playMu    sync.Mutex
	serial    uint64
	next      int64
	stopAhead context.CancelFunc
}

// Keep the file hash and mutable playback state out of routine logs.
func (*Session) String() string         { return "stream.Session[redacted]" }
func (s *Session) GoString() string     { return s.String() }
func (s *Session) LogValue() slog.Value { return slog.StringValue(s.String()) }

func newSession(source mediaSource, hash string, index int, name string, length, offset, piece int64) *Session {
	mediaType := map[string]string{
		".mkv": "video/x-matroska", ".mp4": "video/mp4", ".m4v": "video/mp4",
		".mov": "video/quicktime", ".webm": "video/webm", ".ts": "video/mp2t",
	}[strings.ToLower(path.Ext(name))]
	if mediaType == "" {
		mediaType = "application/octet-stream"
	}
	life, cancel := context.WithCancel(context.Background())
	return &Session{source: source, info: File{hash, index, length, mediaType}, offset: offset, piece: piece, ctx: life, cancel: cancel}
}

// Close stops this session's reads before releasing the shared swarm.
func (s *Session) Close() error {
	s.once.Do(func() {
		s.cancel()
		s.active.Lock()
		defer s.active.Unlock()
		s.source.close()
	})
	return nil
}

func (s *Session) File() File { return s.info }

// Buffered returns consecutive complete bytes starting at a file offset.
// It counts neither holes nor bytes belonging to adjacent batch files.
func (s *Session) Buffered(offset int64) int64 {
	return s.buffered(offset, s.info.Length)
}

func (s *Session) buffered(offset, limit int64) int64 {
	s.active.RLock()
	defer s.active.RUnlock()
	if offset < 0 || offset >= s.info.Length || s.ctx.Err() != nil {
		return 0
	}
	return s.source.buffered(offset, min(limit, s.info.Length-offset))
}

// Only the latest successful range may schedule speculative reads. An older
// in-flight GET can still finish normally after a seek, without moving it back.
func (s *Session) beginRange(lease context.Context, deadline time.Time, start, length int64) func() {
	s.playMu.Lock()
	defer s.playMu.Unlock()
	if s.stopAhead != nil {
		s.stopAhead()
		s.stopAhead = nil
	}
	s.serial++
	id := s.serial
	sequential := start != 0 && start == s.next
	s.next = 0
	end := start + length
	if length < 64<<10 || end == s.info.Length {
		return nil
	}
	return func() {
		s.playMu.Lock()
		defer s.playMu.Unlock()
		if id != s.serial || s.ctx.Err() != nil || lease.Err() != nil {
			return
		}
		s.next = end
		if !sequential {
			return
		}
		if idle := time.Now().Add(5 * time.Second); deadline.IsZero() || idle.Before(deadline) {
			deadline = idle
		}
		ctx, cancel := context.WithDeadline(lease, deadline)
		s.stopAhead = cancel
		go func() {
			defer cancel()
			s.readAhead(ctx, end)
		}()
	}
}

func (s *Session) readAhead(ctx context.Context, end int64) {
	// During a burst the player already supplies the next range.
	select {
	case <-s.ctx.Done():
		return
	case <-ctx.Done():
		return
	case <-time.After(150 * time.Millisecond):
	}
	// Round down in torrent coordinates. Stop a byte short of the boundary:
	// the reader keeps its current piece wanted even at zero readahead.
	limit := end + min(8<<20, s.info.Length-end)
	n := limit - (s.offset+limit)%s.piece - end - 1
	if n <= 0 {
		return
	}
	skip := s.buffered(end, n)
	if skip < n && ctx.Err() == nil {
		_ = s.read(ctx, end+skip, n-skip, idle, nil)
	}
}

// Warm fetches header, container index and optional resume windows concurrently.
// A successful warm is not a codec or playability check. Play can use the same
// session immediately, even while Warm is still running.
func (s *Session) Warm(ctx context.Context, resume int64) error {
	if resume < 0 || resume >= s.info.Length {
		return errors.New("resume offset outside file")
	}
	g, ctx := errgroup.WithContext(ctx)
	starts := map[int64]bool{0: true, max(0, s.info.Length-65536): true, resume: true}
	for start := range starts {
		g.Go(func() error { return s.Prefetch(ctx, start, min(128<<10, s.info.Length-start)) })
	}
	return g.Wait()
}

// Prefetch warms an exact file-relative window, for example a Matroska cue
// or a known resume cluster. Cancel ctx to retire just this hint.
func (s *Session) Prefetch(ctx context.Context, start, length int64) error {
	if start < 0 || length <= 0 || start > s.info.Length || length > s.info.Length-start {
		return errors.New("prefetch outside file")
	}
	return s.read(ctx, start, length, warm, nil)
}

// Each range owns its reader. The torrent scheduler unions their windows and
// removes only this reader's demand on cancellation or a completed short probe.
func (s *Session) read(ctx context.Context, start, length int64, p priority, emit emitBytes) error {
	s.active.RLock()
	defer s.active.RUnlock()
	if s.ctx.Err() != nil {
		return io.ErrClosedPipe
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	return s.source.read(ctx, start, length, p, emit)
}
