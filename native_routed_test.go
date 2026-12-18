//go:build cgo && seikai_native && unix

package stream_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/native"
	"github.com/Cufee/seikai-stream/native/discovery"
	"github.com/Cufee/seikai-stream/native/tracker"
	"github.com/Cufee/seikai-stream/testdata/peers"
	"github.com/anacrolix/dht/v2"
)

func TestNativeStructuredLogs(t *testing.T) {
	magnet, err := native.ParseMagnet("magnet:?xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT&tr=https%3A%2F%2Fhost.invalid%2Fsecret")
	if err != nil {
		t.Fatal(err)
	}
	_, spec, _ := batchSpec(t)
	pool, err := native.OpenHash(spec.InfoHash, spec.InfoBytes, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	session, err := stream.NewNativeSession(t.Context(), pool, batchFileIndex, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	r, err := pool.Request(t.Context(), batchFileIndex, 0, 1, native.Play, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for _, arg := range []any{
		pool, session, r,
		magnet,
		native.Metadata{Hash: magnet.Hash, Name: "secret"},
		native.File{Name: "secret.mkv"},
		discovery.Swarm{InfoHash: magnet.Hash},
		discovery.Sources{Trackers: magnet.Hints("tr"), Peers: []netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:123")}},
		tracker.Announce{PeerID: magnet.Hash, InfoHash: magnet.Hash},
	} {
		var buf bytes.Buffer
		fmt.Fprintf(&buf, "%v %+v %#v ", arg, arg, arg)
		slog.New(slog.NewTextHandler(&buf, nil)).Info("lookup", "source", arg)
		slog.New(slog.NewJSONHandler(&buf, nil)).Info("lookup", "source", arg)
		got := buf.String()
		if strings.Count(got, "[redacted]") != 5 || strings.Contains(got, "secret") || strings.Contains(got, "192.0.2.1") {
			t.Fatalf("unredacted discovery log for %T", arg)
		}
	}
	var buf bytes.Buffer
	e := native.Event{Kind: native.EventFirstByte, Sequence: 7, Elapsed: 1532 * time.Microsecond}
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("playback", "event", e)
	for _, field := range []string{`"kind":"first_byte"`, `"sequence":7`, `"elapsed_us":1532`} {
		if !strings.Contains(buf.String(), field) {
			t.Fatalf("missing %s in %s", field, &buf)
		}
	}
}

func TestNativeRoutedMagnet(t *testing.T) {
	dir, spec, data := batchSpec(t)
	seed := netip.MustParseAddrPort(peers.Seed(t, dir, spec, 0))
	pool, err := native.OpenHash(spec.InfoHash, nil, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	peerID, err := pool.PeerID()
	if err != nil {
		t.Fatal(err)
	}
	meta, ready, err := pool.Poll()
	if err != nil || ready || meta.Hash != spec.InfoHash {
		t.Fatal(meta, ready, err)
	}
	compact := binary.BigEndian.AppendUint16(seed.Addr().AsSlice(), seed.Port())
	reply := append([]byte("d5:peers18:"), compact...)
	reply = append(reply, compact...)              // same peer advertised twice
	reply = append(reply, 192, 0, 2, 1, 1, 2, 'e') // policy must reject this address
	tr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("info_hash") != string(spec.InfoHash[:]) || q.Get("peer_id") != string(peerID[:]) {
			t.Error("wrong swarm in announce")
		}
		_, _ = w.Write(reply)
	}))
	defer tr.Close()
	var dials atomic.Int32
	stalled := make(chan struct{})
	left := make(chan struct{})
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == "slow.invalid:80" {
			close(stalled)
			<-ctx.Done()
			close(left)
			return nil, ctx.Err()
		}
		if addr != tr.Listener.Addr().String() {
			t.Errorf("unexpected dial %q", addr)
			return nil, native.ErrPolicy
		}
		dials.Add(1)
		return new(net.Dialer).DialContext(ctx, network, addr)
	}
	route := discovery.Sources{
		KnownPublic: true,
		Trackers:    []string{"http://slow.invalid/announce", tr.URL},
		Announce:    tracker.Announce{Port: 6881, Left: 1},
		Dial:        dial,
		PeerDial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != seed.String() {
				t.Error("unexpected peer dial")
				return nil, native.ErrPolicy
			}
			dials.Add(1)
			return new(net.Dialer).DialContext(ctx, network, address)
		},
		Allow: func(addr netip.AddrPort) bool { return addr == seed },
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	missingTracker := route
	missingTracker.Dial = nil
	if _, err := discovery.Connect(ctx, pool, missingTracker); !errors.Is(err, native.ErrInvalid) {
		t.Fatal("tracker must have its own dialer", err)
	}
	type outcome struct {
		report discovery.Report
		err    error
	}
	result := make(chan outcome, 1)
	go func() {
		report, err := discovery.Connect(ctx, pool, route)
		result <- outcome{report, err}
	}()
	select {
	case <-stalled:
	case <-ctx.Done():
		t.Fatal("tracker lookup did not start")
	}
	s, err := stream.NewNativeSession(ctx, pool, batchFileIndex, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := request(ctx, s, "GET", "bytes=154893-202320")
	if w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[154893:202321]) {
		t.Fatal(w.Code, w.Body.Len())
	}
	if dials.Load() != 2 {
		t.Fatal("expected one tracker and one peer dial", dials.Load())
	}
	select {
	case <-result:
		t.Fatal("stalled tracker unexpectedly completed")
	default:
	}
	if err := pool.Online(false); err != nil {
		t.Fatal(err)
	}
	out := <-result
	if !errors.Is(out.err, context.Canceled) || out.report.Rejected != 1 || out.report.Attempted != 1 || out.report.Attached != 1 {
		t.Fatal(out)
	}
	select {
	case <-left:
	case <-ctx.Done():
		t.Fatal("tracker dial leaked across disconnect")
	}
	if _, err := discovery.Connect(ctx, pool, route); !errors.Is(err, native.ErrOffline) {
		t.Fatal(err)
	}
	if err := pool.Online(true); err != nil {
		t.Fatal(err)
	}
	route.Trackers = nil
	route.Dial = nil // A peer-only round does not need a tracker dialer.
	route.Peers = []netip.AddrPort{seed, seed}
	report, err := discovery.Connect(ctx, pool, route)
	if err != nil || report.Attached != 1 || report.Attempted != 1 {
		t.Fatal(report, err)
	}
	w = request(ctx, s, "GET", "bytes=-2500")
	if w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[len(data)-2500:]) {
		t.Fatal("failed to resume", w.Code)
	}
}

func TestNativePrivateDiscovery(t *testing.T) {
	pool, err := native.OpenTorrent([]byte("d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:012345678901234567897:privatei1eee"), native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	route := discovery.Sources{
		DHT: new(dht.Server), KnownPublic: true,
		Dial: func(context.Context, string, string) (net.Conn, error) {
			t.Error("dial on private swarm")
			return nil, native.ErrPolicy
		},
		Allow: func(netip.AddrPort) bool { return true },
	}
	if _, err := discovery.Connect(t.Context(), pool, route); !errors.Is(err, native.ErrPolicy) {
		t.Fatal(err)
	}
	route.DHT = nil
	route.Announce.Port = 6881
	route.Trackers = []string{"udp://one.invalid:1234", "udp://two.invalid:1234"}
	if _, err := discovery.Connect(t.Context(), pool, route); !errors.Is(err, native.ErrPolicy) {
		t.Fatal("announced private torrent to multiple trackers", err)
	}
}
