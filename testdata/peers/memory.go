package peers

import (
	"bytes"
	"context"
	"io"
	"sync"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// Cold in-memory comparison for the generated v1 fixtures only. Allocate
// pages lazily, keep all touched pieces, and leave hashing to the client.
type ramStore struct{}

func (ramStore) OpenTorrent(_ context.Context, info *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	pieces := make([]ramPiece, info.NumPieces())
	for i := range pieces {
		pieces[i].length = info.Piece(i).Length()
	}
	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl { return &pieces[p.Index()] },
		Close: func() error { return nil },
	}, nil
}

type ramPiece struct {
	mu       sync.RWMutex
	length   int64
	data     []byte
	complete bool
}

func (p *ramPiece) ReadAt(dst []byte, off int64) (int, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return bytes.NewReader(p.data).ReadAt(dst, off)
}

func (p *ramPiece) WriteAt(src []byte, off int64) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if off < 0 || off > p.length || int64(len(src)) > p.length-off {
		return 0, io.ErrShortWrite
	}
	if p.data == nil {
		p.data = make([]byte, p.length)
	}
	return copy(p.data[off:], src), nil
}

func (p *ramPiece) Completion() storage.Completion {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return storage.Completion{Ok: true, Complete: p.complete}
}

func (p *ramPiece) MarkComplete() error    { return p.mark(true) }
func (p *ramPiece) MarkNotComplete() error { return p.mark(false) }

func (p *ramPiece) mark(ok bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.complete = ok
	return nil
}
