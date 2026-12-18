// Package stream serves immutable torrent files to byte-seeking players.
package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent"
	"golang.org/x/sync/errgroup"
)

// Source is a trusted metainfo or magnet spec and a zero-based file index.
type Source struct {
	Spec  *torrent.TorrentSpec
	Index int
}

// File describes the exact representation, independent of a worker's cache.
type File struct {
	InfoHash  string
	Index     int
	Length    int64
	MediaType string
}

// Engine shares peers and cached pieces across playback and preload leases.
type Engine struct {
	client  *torrent.Client
	timeout time.Duration
	mu      sync.Mutex
	refs    map[*torrent.Torrent]int
}

// New takes exclusive control of the torrents in an initially empty client.
// Enable CancelUnwantedRequests and use worker-private, per-infohash storage
// (storage.NewFileByInfoHash). Never share a backing file between swarms.
// The caller owns client shutdown. A nonpositive idle timeout selects 15s.
func New(client *torrent.Client, idleTimeout time.Duration) *Engine {
	if idleTimeout <= 0 {
		idleTimeout = 15 * time.Second
	}
	return &Engine{client: client, timeout: idleTimeout, refs: make(map[*torrent.Torrent]int)}
}

// Session pins one file until Close. It can serve simultaneous requests.
type Session struct {
	e      *Engine
	file   *torrent.File
	info   File
	ctx    context.Context
	cancel context.CancelFunc
	active sync.RWMutex
	once   sync.Once

	playMu    sync.Mutex
	serial    uint64
	next      int64
	stopAhead context.CancelFunc
}

// Open resolves metadata without requesting media. ctx limits resolution only.
func (e *Engine) Open(ctx context.Context, src Source) (*Session, error) {
	if src.Spec == nil || src.Spec.InfoHash.IsZero() || src.Index < 0 {
		return nil, errors.New("expected a v1 infohash and nonnegative file index")
	}
	// The default file store infers completion from size. A stale cache is
	// not evidence that these bytes match the advertised piece hashes.
	spec := *src.Spec
	spec.Storage = nil
	spec.IgnoreUnverifiedPieceCompletion = true
	spec.DisableInitialPieceCheck = false
	e.mu.Lock()
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		return nil, err
	}
	t, _, err := e.client.AddTorrentSpec(&spec)
	if err == nil {
		e.refs[t]++
	}
	e.mu.Unlock()
	if err != nil {
		return nil, err
	}
	select {
	case <-t.GotInfo():
	case <-ctx.Done():
	case <-t.Closed():
		e.release(t)
		return nil, io.ErrClosedPipe
	}
	if err := ctx.Err(); err != nil {
		e.release(t)
		return nil, err
	}
	if !t.Info().HasV1() || t.InfoHash() != src.Spec.InfoHash {
		e.release(t)
		return nil, errors.New("resolved torrent does not match requested v1 infohash")
	}
	files := t.Files()
	if src.Index >= len(files) || files[src.Index].Length() <= 0 {
		e.release(t)
		return nil, fmt.Errorf("missing or empty torrent file %d", src.Index)
	}
	f := files[src.Index]
	mediaType := map[string]string{
		".mkv": "video/x-matroska", ".mp4": "video/mp4", ".m4v": "video/mp4",
		".mov": "video/quicktime", ".webm": "video/webm", ".ts": "video/mp2t",
	}[strings.ToLower(path.Ext(f.DisplayPath()))]
	if mediaType == "" {
		mediaType = "application/octet-stream"
	}
	life, cancel := context.WithCancel(context.Background())
	return &Session{e: e, file: f, info: File{t.InfoHash().HexString(), src.Index, f.Length(), mediaType}, ctx: life, cancel: cancel}, nil
}

func (e *Engine) release(t *torrent.Torrent) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.refs[t]--
	if e.refs[t] == 0 {
		delete(e.refs, t)
		t.Drop()
	}
}

// Close stops this session's reads before releasing the shared swarm.
func (s *Session) Close() error {
	s.once.Do(func() {
		s.cancel()
		s.active.Lock()
		defer s.active.Unlock()
		s.e.release(s.file.Torrent())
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
	t := s.file.Torrent()
	size := t.Info().PieceLength
	start := s.file.Offset() + offset
	end := start + min(limit, s.info.Length-offset)
	pos := start
	for pos < end && t.Piece(int(pos/size)).State().Complete {
		pos += min(size-pos%size, end-pos)
	}
	return pos - start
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
	piece := s.file.Torrent().Info().PieceLength
	n := limit - (s.file.Offset()+limit)%piece - end - 1
	if n <= 0 {
		return
	}
	skip := s.buffered(end, n)
	if skip < n && ctx.Err() == nil {
		_ = s.read(ctx, end+skip, n-skip, nil)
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
		g.Go(func() error { return s.read(ctx, start, min(128<<10, s.info.Length-start), nil) })
	}
	return g.Wait()
}

// Each range owns its reader. The torrent scheduler unions their windows and
// removes only this reader's demand on cancellation or a completed short probe.
func (s *Session) read(ctx context.Context, start, length int64, emit func(context.Context, []byte) error) error {
	s.active.RLock()
	defer s.active.RUnlock()
	if s.ctx.Err() != nil {
		return io.ErrClosedPipe
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	r := s.file.NewReader()
	closeReader := sync.OnceFunc(func() { r.Close() })
	defer closeReader()
	if _, err := r.Seek(start, io.SeekStart); err != nil {
		return err
	}
	// Keep the next piece in flight, without queuing megabytes of obsolete
	// work on a slow peer when the player jumps elsewhere.
	ahead := max(s.file.Torrent().Info().PieceLength+1, 256<<10)
	r.SetReadaheadFunc(func(c torrent.ReadaheadContext) int64 {
		return min(start+length-c.CurrentPos, ahead)
	})
	buf := make([]byte, min(length, 64<<10))
	for left := length; left > 0; {
		wait, done := context.WithTimeout(ctx, s.e.timeout)
		r.SetContext(wait)
		n, err := r.Read(buf[:min(left, int64(len(buf)))])
		done()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		left -= int64(n)
		if left == 0 {
			// The reader may already be asking for the next piece. Don't
			// leave that demand active during a blocked final write.
			closeReader()
		}
		if n > 0 && emit != nil {
			if writeErr := emit(ctx, buf[:n]); writeErr != nil {
				return writeErr
			}
		}
		if err != nil && left > 0 {
			return err
		}
	}
	return nil
}
