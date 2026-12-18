//go:build !seikai_native || !cgo || seikai_compare

package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/anacrolix/torrent"
)

// Source is a trusted metainfo or magnet spec and a zero-based file index.
type Source struct {
	Spec  *torrent.TorrentSpec
	Index int
}

// Engine shares peers and cached pieces across sessions.
type Engine struct {
	client  *torrent.Client
	timeout time.Duration
	mu      sync.Mutex
	refs    map[*torrent.Torrent]int
}

// New takes exclusive control of the torrents in an initially empty client.
// Use storage.NewFileByInfoHash with a directory exclusive to this client.
// The caller owns client shutdown. A nonpositive idle timeout selects 15s.
func New(client *torrent.Client, idleTimeout time.Duration) *Engine {
	if idleTimeout <= 0 {
		idleTimeout = 15 * time.Second
	}
	return &Engine{client: client, timeout: idleTimeout, refs: make(map[*torrent.Torrent]int)}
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
	return newSession(torrentSource{e, f}, t.InfoHash().HexString(), src.Index, f.DisplayPath(), f.Length(), f.Offset(), t.Info().PieceLength), nil
}

// Prepare races ranked alternatives until one supplies actual startup pieces.
// The deadline on ctx applies to all candidates.
func (e *Engine) Prepare(ctx context.Context, ranked []Source) (*Session, error) {
	session, _, err := prepare(ctx, len(ranked), func(ctx context.Context, i int) (*Session, error) {
		return e.Open(ctx, ranked[i])
	})
	return session, err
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

type torrentSource struct {
	e    *Engine
	file *torrent.File
}

func (t torrentSource) close() { t.e.release(t.file.Torrent()) }

func (s torrentSource) buffered(offset, limit int64) int64 {
	t := s.file.Torrent()
	size := t.Info().PieceLength
	start := s.file.Offset() + offset
	end := start + limit
	pos := start
	for pos < end && t.Piece(int(pos/size)).State().Complete {
		pos += min(size-pos%size, end-pos)
	}
	return pos - start
}

func (s torrentSource) read(ctx context.Context, start, length int64, _ priority, emit emitBytes) error {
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
