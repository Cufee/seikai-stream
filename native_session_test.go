//go:build cgo && seikai_native

package stream_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/native"
	"github.com/Cufee/seikai-stream/testdata/peers"
)

func TestNativeMagnetAndRanges(t *testing.T) {
	dir, spec, data := batchSpec(t)
	seed := netip.MustParseAddrPort(peers.Seed(t, dir, spec, 0))
	hash := spec.InfoHash
	for _, text := range []string{hash.HexString(), base32.StdEncoding.EncodeToString(hash[:])} {
		got, err := native.MagnetHash("magnet:?xt=urn%3Abtih%3A" + text + "&tr=http://ignored.invalid")
		if err != nil || got != hash {
			t.Fatal(got, err)
		}
	}
	swarm, err := native.OpenHash(hash, nil, native.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer swarm.Close()
	if err := swarm.AddPeer(seed); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := stream.NewNativeSession(ctx, swarm, 1, 2*time.Second)
	if err != nil {
		v, _ := swarm.Stats()
		t.Fatal(err, v)
	}
	defer s.Close()
	meta, err := swarm.Wait(ctx)
	info, infoErr := swarm.InfoBytes()
	if err != nil || infoErr != nil || meta.Private || meta.Hash != hash || meta.FileCount != 3 ||
		!meta.MultiFile || meta.Name != "batch" || !bytes.Equal(info, spec.InfoBytes) {
		t.Fatal(meta, err, infoErr)
	}
	if s.File() != (stream.File{InfoHash: hash.HexString(), Index: 1, Length: int64(len(data)), MediaType: "video/x-matroska"}) {
		t.Fatal(s.File())
	}
	if w := request(ctx, s, "HEAD", ""); w.Code != 200 || w.Body.Len() != 0 {
		t.Fatal(w.Code)
	}
	if w := request(ctx, s, "GET", "bytes=0-1,4-6"); w.Code != 416 {
		t.Fatal(w.Code)
	}
	if v, _ := swarm.Stats(); v.Requests != 0 {
		t.Fatalf("metadata-only request downloaded media: %+v", v)
	}
	metadata, ok, err := swarm.NextEvent(0)
	if err != nil || !ok || metadata.Kind != native.EventMetadata || metadata.Sequence != 1 {
		t.Fatal(metadata, ok, err)
	}
	if _, ok, err := swarm.NextEvent(metadata.Sequence); err != nil || ok {
		t.Fatal("metadata probes counted as playback", err)
	}
	w := request(ctx, s, "GET", "bytes=-65536")
	if w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[len(data)-65536:]) || s.Buffered(0) != 0 || s.Buffered(int64(len(data))-65536) != 65536 {
		v, _ := swarm.Stats()
		t.Fatalf("bad suffix: %d %+v", w.Code, v)
	}
	event, ok, err := swarm.NextEvent(metadata.Sequence)
	if err != nil || !ok || event.Kind != native.EventFirstByte || event.Sequence != 2 || event.Elapsed <= 0 {
		t.Fatal(event, ok, err)
	}
	if v, err := swarm.Stats(); err != nil || v.AcceptedBytes < 65536 ||
		v.AcceptedBytes > v.ReceivedBytes || v.CompletePeers != 1 {
		t.Fatal(v, err)
	}
	// The suffix touches a full piece and a final shared piece. The
	// selected-file total must exclude the following file's bytes.
	for index, want := range []int64{0, 65536 + 713 + 391, 4096} {
		if got, err := swarm.Cached(index); err != nil || got != want {
			t.Fatal(index, got, want, err)
		}
	}
	if err := s.Warm(ctx, 540000); err != nil {
		t.Fatal(err)
	}
	if s.Buffered(540000) < 128<<10 || s.Buffered(400000) != 0 {
		t.Fatal("warm collapsed a hole or missed the resume range")
	}
	other, err := stream.NewNativeSession(ctx, swarm, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	s.Close()
	for _, span := range [][2]int{{0, 2000}, {63000, 83000}, {874321, 898766}, {54328, 712015}, {0, len(data) - 1}} {
		w := request(ctx, other, "GET", fmt.Sprintf("bytes=%d-%d", span[0], span[1]))
		if w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[span[0]:span[1]+1]) {
			t.Fatalf("wrong range %v code %d", span, w.Code)
		}
	}
	if other.Buffered(0) != int64(len(data)) {
		t.Fatal("crossed file boundary")
	}
}

func TestPrepareNativeAdoptsRankWithoutClosingBorrowedPools(t *testing.T) {
	dir, spec, data := batchSpec(t)
	seed := netip.MustParseAddrPort(peers.Seed(t, dir, spec, 0))
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	var ranked []stream.NativeSource
	for range 2 {
		pool, err := native.OpenHash(spec.InfoHash, spec.InfoBytes, native.Config{})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		ranked = append(ranked, stream.NativeSource{Swarm: pool, Index: 1})
	}
	if err := ranked[0].Swarm.Online(false); err != nil {
		t.Fatal(err)
	}
	if err := ranked[1].Swarm.AddPeer(seed); err != nil {
		t.Fatal(err)
	}
	s, winner, err := stream.PrepareNative(ctx, ranked, time.Second)
	if err != nil || winner != 1 {
		t.Fatal(winner, err)
	}
	defer s.Close()
	if s.Buffered(0) < 128<<10 || s.Buffered(int64(len(data))-65536) != 65536 {
		t.Fatal("winner missing startup bytes")
	}
	s.Close()
	for _, src := range ranked {
		if v, err := src.Swarm.Stats(); err != nil || v.Ranges != 0 {
			t.Fatal(v, err)
		}
	}
	if _, rank, err := stream.PrepareNative(ctx, ranked[:1], time.Second); rank != -1 || !errors.Is(err, native.ErrOffline) {
		t.Fatal(rank, err)
	}
}

func TestNativeAttachedOnlyAndDisconnect(t *testing.T) {
	dir, spec, data := batchSpec(t)
	seed := netip.MustParseAddrPort(peers.Seed(t, dir, spec, 0))
	swarm, err := native.OpenHash(spec.InfoHash, spec.InfoBytes, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer swarm.Close()
	if err := swarm.AddPeer(seed); !errors.Is(err, native.ErrPolicy) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := stream.NewNativeSession(ctx, swarm, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	attach := func() {
		conn, err := net.DialTCP("tcp", nil, net.TCPAddrFromAddrPort(seed))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := swarm.Attach(conn); err != nil {
			t.Fatal(err)
		}
	}
	attach()
	if err := s.Prefetch(ctx, 0, 1); err != nil {
		t.Fatal(err)
	}
	if err := swarm.Online(false); err != nil {
		t.Fatal(err)
	}
	if v, _ := swarm.Stats(); v.Peers != 0 || v.PendingBytes != 0 || v.CompletePeers != 0 {
		t.Fatal(v)
	}
	if err := s.Prefetch(ctx, 430000, 512); !errors.Is(err, native.ErrOffline) {
		t.Fatal(err)
	}
	if w := request(ctx, s, "GET", "bytes=0-255"); w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[:256]) {
		t.Fatal("lost verified cache on disconnect")
	}
	if err := swarm.Online(true); err != nil {
		t.Fatal(err)
	}
	if err := swarm.AddPeer(seed); !errors.Is(err, native.ErrPolicy) {
		t.Fatal(err)
	}
	if v, _ := swarm.Stats(); v.Peers != 0 {
		t.Fatal("unapproved reconnect", v)
	}
	attach()
	if err := s.Prefetch(ctx, 430000, 512); err != nil {
		t.Fatal(err)
	}
}

func TestNativeIndexedSeek(t *testing.T) {
	data := make([]byte, (4<<20)+257)
	for i := range data {
		data[i] = byte(i/317 + i*17)
	}
	file := filepath.Join(t.TempDir(), "clip.mp4")
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	spec := peers.Spec(t, file, 2<<20)
	seed := peers.Seed(t, file, spec, 0)
	index := append([]byte("SKI1"), spec.InfoHash[:]...)
	for b := data; len(b) > 0; {
		n := min(len(b), 16<<10)
		sum := sha256.Sum256(b[:n])
		index = append(index, sum[:]...)
		b = b[n:]
	}
	pin := sha256.Sum256(index)
	swarm, err := native.OpenHash(spec.InfoHash, spec.InfoBytes, native.Config{CacheBytes: 128 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer swarm.Close()
	if err := swarm.SetIndex(index, [32]byte{}); !errors.Is(err, native.ErrInvalid) {
		t.Fatal("untrusted pin accepted", err)
	}
	if err := swarm.SetIndex(index, pin); err != nil {
		t.Fatal(err)
	}
	if err := swarm.AddPeer(netip.MustParseAddrPort(seed)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	s, err := stream.NewNativeSession(ctx, swarm, 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := request(ctx, s, "GET", "bytes=3000000-3000100")
	if w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[3000000:3000101]) {
		t.Fatal(w.Code)
	}
	if v, _ := swarm.Stats(); v.Requests != 1 || v.VerifiedBytes != 16<<10 || v.ReceivedBytes != 16<<10 {
		t.Fatalf("wanted one authenticated block, got %+v", v)
	}
	if err := swarm.SetIndex(index, pin); !errors.Is(err, native.ErrInvalid) {
		t.Fatal("late trust change", err)
	}
	if w := request(ctx, s, "GET", "bytes=-40"); w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[len(data)-40:]) {
		t.Fatal("short last block", w.Code)
	}
}

func TestNativeInterrupt(t *testing.T) {
	_, spec, _ := batchSpec(t)
	swarm, err := native.OpenHash(spec.InfoHash, spec.InfoBytes, native.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer swarm.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r, err := swarm.Request(ctx, 1, 0, 1, native.Play, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	result := make(chan error, 1)
	go func() { _, err := r.Read(make([]byte, 1)); result <- err }()
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked after cancel")
	}
	s, err := stream.NewNativeSession(t.Context(), swarm, 1, 15*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if w := request(t.Context(), s, "GET", "bytes=0-9"); w.Code != 504 {
		t.Fatal(w.Code)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { _ = r.Close(); _ = swarm.Close() })
	}
	wg.Wait()
	if _, err := swarm.Stats(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}
