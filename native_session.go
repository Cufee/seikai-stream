//go:build cgo && seikai_native

package stream

import (
	"context"
	"encoding/hex"
	"errors"
	"time"

	"github.com/Cufee/seikai-stream/native"
)

// NativeSource identifies one file in a caller-owned, already opened swarm.
type NativeSource struct {
	Swarm *native.Swarm
	Index int
}

// PrepareNative opens and warms one to three ranked sources. It closes the
// other sessions and returns the winning zero-based rank, or -1 on error.
// The caller owns every swarm and discovery context. Use NewNativeSession
// to open one file without waiting for the warmup.
func PrepareNative(ctx context.Context, ranked []NativeSource, idleTimeout time.Duration) (*Session, int, error) {
	return prepare(ctx, len(ranked), func(ctx context.Context, i int) (*Session, error) {
		return NewNativeSession(ctx, ranked[i].Swarm, ranked[i].Index, idleTimeout)
	})
}

// NewNativeSession waits for metadata and opens a zero-based file index.
// Multiple sessions can share one swarm. Close them before closing the swarm.
// A hash-only swarm needs peers or a call to ProvideMetadata.
func NewNativeSession(ctx context.Context, swarm *native.Swarm, index int, idleTimeout time.Duration) (*Session, error) {
	if swarm == nil || index < 0 {
		return nil, native.ErrInvalid
	}
	m, err := swarm.Wait(ctx)
	if err != nil {
		return nil, err
	}
	f, err := swarm.File(index)
	if err != nil {
		return nil, err
	}
	if f.Padding || f.Length == 0 {
		return nil, errors.New("empty or padding file")
	}
	return newSession(nativeSource{swarm, index, idleTimeout}, hex.EncodeToString(m.Hash[:]), index, f.Name, f.Length, f.Offset, m.PieceLength), nil
}

type nativeSource struct {
	swarm   *native.Swarm
	file    int
	timeout time.Duration
}

func (s nativeSource) close() {} // host owns the swarm

func (s nativeSource) buffered(offset, limit int64) int64 {
	n, _ := s.swarm.Buffered(s.file, offset)
	return min(n, limit)
}

func (s nativeSource) read(ctx context.Context, start, length int64, p priority, emit emitBytes) error {
	priorities := [...]native.Priority{play: native.Play, warm: native.Warm, idle: native.Idle}
	r, err := s.swarm.Request(ctx, s.file, start, length, priorities[p], s.timeout)
	if err != nil {
		return err
	}
	defer r.Close()
	var b []byte
	if emit != nil {
		b = make([]byte, min(length, 64<<10))
	}
	for left := length; left > 0; {
		var n int
		if emit == nil {
			n, err = r.Advance()
		} else {
			n, err = r.Read(b)
		}
		if err != nil {
			return err
		}
		left -= int64(n)
		if emit != nil {
			if left == 0 {
				r.Close()
			}
			if err := emit(ctx, b[:n]); err != nil {
				return err
			}
		}
	}
	return nil
}
