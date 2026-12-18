//go:build cgo && seikai_native

package native

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMagnetHintsAreInertAndRedacted(t *testing.T) {
	const uri = "magnet:?xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT&tr=https%3A%2F%2Ft.invalid%2Fsecret&tr=udp%3A%2F%2Ft.invalid%3A80&x.index=3&x.path=dir%2Ftest.mkv&dn=hello+world"
	m, err := ParseMagnet(uri)
	if err != nil || m.Hash[19] != 19 {
		t.Fatal(err)
	}
	hints := m.Hints("TR")
	tiers, err := TrackerTiers([]byte(uri))
	if err != nil || len(tiers) != 1 || !slices.Equal(tiers[0], hints) {
		t.Fatal("lost tracker tier", err)
	}
	if !slices.Equal(hints, []string{"https://t.invalid/secret", "udp://t.invalid:80"}) ||
		m.Hints("x.path")[0] != "dir/test.mkv" || m.Hints("dn")[0] != "hello world" || m.Hints("x.index")[0] != "3" {
		t.Fatal("lost magnet hints")
	}
	hints[0] = ""
	if m.Hints("tr")[0] == "" || strings.Contains(fmt.Sprintf("%v %#v", m, m), "secret") {
		t.Fatal("mutable or unredacted hint")
	}
	if _, err := ParseMagnet(uri + "&xt=urn:btih:BAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"); !errors.Is(err, ErrInvalid) {
		t.Fatal("accepted an ambiguous infohash", err)
	}
}

func TestHybridMagnetAndTrustedTorrent(t *testing.T) {
	data := []byte("abc")
	leaf, piece := sha256.Sum256(data), sha1.Sum(data)
	info := fmt.Appendf(nil, "d9:file treed1:xd0:d6:lengthi3e11:pieces root32:%seee6:lengthi3e12:meta versioni2e4:name1:x12:piece lengthi16384e6:pieces20:%se", leaf[:], piece[:])
	torrent := append(append([]byte("d4:info"), info...), "12:piece layersdee"...)
	v1, v2 := sha1.Sum(info), sha256.Sum256(info)
	magnet := fmt.Sprintf("magnet:?xt=urn:btih:%x&tr=https%%3A%%2F%%2Ft.invalid%%2Fprivate", v1)
	if _, ok, err := MagnetHybridHash(magnet); ok || err != nil {
		t.Fatal("unexpected SHA-256 topic", err)
	}
	magnet += fmt.Sprintf("&xt=urn%%3Abtmh%%3A1220%X", v2)
	pin, ok, err := MagnetHybridHash(magnet)
	if err != nil || !ok || pin != v2 {
		t.Fatal("hybrid topic missing", err)
	}
	if _, ok, err := MagnetHybridHash(magnet + "&xt=urn:btmh:1220" + strings.Repeat("aa", 32)); ok || err != nil {
		t.Fatal("conflicting topics", err)
	}
	if _, ok, err := MagnetHybridHash("magnet:?xt=urn:btmh:1220"); ok || !errors.Is(err, ErrInvalid) {
		t.Fatal("missing v1 topic", err)
	}
	cfg := Config{Policy: AttachedOnly}
	if _, err := OpenHybrid(torrent, [32]byte{}, cfg); !errors.Is(err, ErrInvalid) {
		t.Fatal("accepted incorrect pin", err)
	}
	s, err := OpenHybrid(torrent, pin, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	meta, ready, err := s.Poll()
	if err != nil || !ready || meta.Hash != v1 || meta.Total != 3 {
		t.Fatal("lost v1 discovery identity", err)
	}
	if _, err := OpenHybridHash(v1, [32]byte{}, cfg); !errors.Is(err, ErrInvalid) {
		t.Fatal("accepted empty pin", err)
	}
	wrong, err := OpenHybridHash(v1, [32]byte{1}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if err := wrong.ProvideMetadata(info); !errors.Is(err, ErrInvalid) {
		t.Fatal("accepted mismatching pin", err)
	}
	fromHash, err := OpenHybridHash(v1, pin, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer fromHash.Close()
	if m, ready, err := fromHash.Poll(); err != nil || ready || m.Hash != v1 {
		t.Fatal("missing pending discovery identity", err)
	}
	if err := fromHash.ProvideMetadata(info); err != nil {
		t.Fatal("cached info", err)
	}
	if err := fromHash.ProvideMetadata(torrent); err != nil {
		t.Fatal("late torrent", err)
	}
	if m, ready, err := fromHash.Poll(); err != nil || !ready || m.Hash != v1 || m.Total != 3 {
		t.Fatal("failed to resolve trusted magnet", err)
	}
}

func TestEventHistoryIsBoundedAndIndependent(t *testing.T) {
	s, err := OpenHash([20]byte{2}, nil, Config{Policy: AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := range 70 {
		if err := s.Online(i%2 != 0); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		var last uint64
		for i := range 64 {
			event, found, err := s.NextEvent(last)
			if err != nil || !found || event.Sequence != uint64(7+i) || event.Elapsed != 0 ||
				(i%2 == 0 && event.Kind != EventOffline) || (i%2 != 0 && event.Kind != EventOnline) {
				t.Fatal(last, event, found, err)
			}
			last = event.Sequence
		}
		if _, ok, err := s.NextEvent(last); ok || err != nil {
			t.Fatal(ok, err)
		}
	}
}

func TestProviderAndWaitersCanRace(t *testing.T) {
	info := []byte("d6:lengthi1e4:name1:x12:piece lengthi1e6:pieces20:012345678901234567897:privatei1ee")
	hash := sha1.Sum(info)
	pool, err := OpenHash(hash, nil, Config{Policy: AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.ProvideMetadata(nil); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	torrent := append(append([]byte("d8:announce7:udp://a4:info"), info...), 'e')
	done := make(chan error, 24)
	for range 8 {
		go func() {
			meta, err := pool.Wait(ctx)
			if err == nil && (meta.Hash != hash || !meta.Private) {
				t.Error("wrong metadata returned")
			}
			done <- err
		}()
		go func() { done <- pool.ProvideMetadata(torrent) }()
		go func() { done <- pool.ProvideMetadata(info) }()
	}
	for range cap(done) {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if _, more, err := pool.NextEvent(1); err != nil || more {
		t.Fatal("duplicate metadata events", err)
	}
}

func TestPagedProbesCoalesceAndStopWithRoute(t *testing.T) {
	const size = 128 << 10
	const count = 19
	const length = size*(count-1) + 1
	info := fmt.Appendf(nil, "d6:lengthi%de4:name5:x.mkv12:piece lengthi%de6:pieces%d:", length, size, count*20)
	info = append(info, make([]byte, count*20)...)
	info = append(info, 'e')
	hash := sha1.Sum(info)
	s, err := OpenHash(hash, info, Config{Policy: AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	m, ready, err := s.Poll()
	if err != nil || !ready || m.MultiFile || m.Name != "x.mkv" {
		t.Fatal(m, ready, err)
	}
	root := append([]byte("SKI2"), hash[:]...)
	for piece := range count {
		offset, n, err := m.PageRange(piece)
		if err != nil || offset != int64(piece)*256 || (piece < count-1 && n != 256) || (piece == count-1 && n != 32) {
			t.Fatal(piece, offset, n, err)
		}
		digest := sha256.Sum256(make([]byte, n))
		root = append(root, digest[:]...)
	}
	if _, _, err := m.PageRange(count); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	started, stopped := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	err = s.SetPagedIndex(root, sha256.Sum256(root), func(ctx context.Context, off, n int64) ([]byte, error) {
		calls.Add(1)
		switch off {
		case 0:
			if n != 4096 {
				t.Errorf("expected 16 adjacent pages, got %d + %d", off, n)
			}
			return make([]byte, n), nil
		case 4096:
			if n != 544 {
				t.Errorf("wrong tail pages %d + %d", off, n)
			}
			close(started)
			<-ctx.Done()
			close(stopped)
			return nil, ctx.Err()
		}
		t.Error("unexpected page download")
		return nil, ErrIO
	})
	if err != nil {
		t.Fatal(err)
	}
	// A delayed duplicate result must preserve the installed page root.
	if err := s.ProvideMetadata(info); err != nil {
		t.Fatal(err)
	}
	for _, piece := range []int{0, 1, 8, 15, 16, 18} {
		priority := Play
		if piece == 0 {
			priority = Warm // explicit warm hints also get block proofs
		}
		r, err := s.Request(ctx, 0, int64(piece*size), 1, priority, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		r.Close()
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	p := s.pages.Load()
	for {
		p.mu.Lock()
		ok := p.pages[15]
		p.mu.Unlock()
		if ok {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("proofs not installed")
		}
		time.Sleep(time.Millisecond)
	}
	if err := s.Online(false); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("proof download still active")
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
	if v, _ := s.Stats(); v.Requests != 0 || v.Ranges != 0 || v.Peers != 0 {
		t.Fatal(v)
	}
}
