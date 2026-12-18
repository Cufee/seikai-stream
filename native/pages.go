//go:build cgo && seikai_native

package native

import (
	"bytes"
	"context"
	"sync"
	"time"
)

// PageFetcher reads an exact interval from the publisher's SKI2 pages
// object. It must honor cancellation, use the approved network route, and
// never call Swarm.Close or Online. It may be called concurrently.
type PageFetcher func(ctx context.Context, offset, length int64) ([]byte, error)

type pageSource struct {
	meta  Metadata
	fetch PageFetcher
	mu    sync.Mutex
	// false while fetching, true once the proof has been authenticated.
	pages  map[int]bool
	active int
	full   bool
}

// SetPagedIndex installs a pinned SKI2 root with a caller-provided fetcher for
// the first 64 KiB of a play request or 128 KiB of an explicit warm hint.
// Idle readahead never starts a proof fetch. A successful proof can be reused
// for subsequent seeks. Fetch errors fall back to normal v1 verification.
// The cache must fit a v1 piece for this fallback. Use SetIndex and SetPage
// directly to manage delivery yourself.
func (s *Swarm) SetPagedIndex(root []byte, pin [32]byte, fetch PageFetcher) error {
	if !bytes.HasPrefix(root, []byte("SKI2")) || fetch == nil {
		return ErrInvalid
	}
	meta, ready, err := s.Poll()
	if err != nil {
		return err
	}
	if !ready {
		return ErrBusy
	}
	if err := s.SetIndex(root, pin); err != nil {
		return err
	}
	s.pages.Store(&pageSource{meta: meta, fetch: fetch, pages: make(map[int]bool)})
	return nil
}

func (p *pageSource) probe(s *Swarm, file int, offset, length int64, priority Priority) {
	if p.meta.PieceLength == 16384 {
		return // v1 already verifies a single block
	}
	size := int64(64 << 10)
	if priority == Warm {
		size *= 2
	}
	end := offset + min(length, size)
	// Replaying verified bytes should not initiate a publisher request.
	ready, err := s.Buffered(file, offset)
	if err != nil || ready >= end-offset {
		return
	}
	info, err := s.File(file)
	if err != nil {
		return
	}
	start := info.Offset + offset + ready
	for i := start / p.meta.PieceLength; i <= (info.Offset+end-1)/p.meta.PieceLength; i++ {
		p.request(s, int(i))
	}
}

func (p *pageSource) request(s *Swarm, piece int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, found := p.pages[piece]; found || p.active >= 8 || p.full {
		return
	}
	// Capture the route before starting the goroutine. A slow launch
	// cannot cross a disconnect and resume on a different network.
	route := s.holdRoute()
	if route == nil {
		return
	}
	// A 4 KiB fetch covers up to 2 MiB of playback. Group neighboring
	// small pages so the next sequential read keeps the same granularity.
	// A single large piece can itself require up to 64 KiB of hashes.
	offset, n, _ := p.meta.PageRange(piece)
	p.pages[piece] = false
	end := piece + 1
	for n < 4096 && end < piece+16 {
		if _, found := p.pages[end]; found {
			break
		}
		_, size, err := p.meta.PageRange(end)
		if err != nil || n+size > 4096 {
			break
		}
		p.pages[end] = false
		n += size
		end++
	}
	p.active++
	go func() {
		defer route.active.Done()
		// A proof can serve multiple overlapping readers. Let it survive
		// cancellation of an individual HTTP request, but bound the wait.
		ctx, cancel := context.WithTimeout(route.ctx, 3*time.Second)
		defer cancel()
		var hashes []byte
		var err error
		if ctx.Err() == nil {
			hashes, err = p.fetch(ctx, offset, n)
		}
		for i := piece; i < end; i++ {
			ok := false
			var install error
			if err == nil && ctx.Err() == nil && int64(len(hashes)) == n {
				start, size, _ := p.meta.PageRange(i)
				install = s.SetPage(i, hashes[start-offset:start-offset+size])
				ok = install == nil
			}
			p.mu.Lock()
			if install == ErrBusy {
				p.full = true // authenticated page budget exhausted
			}
			if ok {
				p.pages[i] = true
			} else {
				delete(p.pages, i)
			}
			p.mu.Unlock()
		}
		p.mu.Lock()
		p.active--
		p.mu.Unlock()
	}()
}
