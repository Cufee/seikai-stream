//go:build cgo && seikai_native && unix

package discovery

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream/native"
	"github.com/Cufee/seikai-stream/native/tracker"
)

func TestHybridRoundUsesSameIdentityForTrackerAndPeer(t *testing.T) {
	payload := []byte("abc")
	leaf, piece := sha256.Sum256(payload), sha1.Sum(payload)
	info := fmt.Appendf(nil, "d9:file treed1:xd0:d6:lengthi3e11:pieces root32:%seee6:lengthi3e12:meta versioni2e4:name1:x12:piece lengthi16384e6:pieces20:%se", leaf[:], piece[:])
	torrent := append(append([]byte("d4:info"), info...), "12:piece layersdee"...)
	v1, pin := sha1.Sum(info), sha256.Sum256(info)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, v2 := range []bool{false, true} {
		pool, err := native.OpenHybrid(torrent, pin, native.Config{Policy: native.AttachedOnly})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		expected := v1
		if v2 {
			expected = [20]byte(pin[:20])
		}
		seed := netip.MustParseAddrPort("192.0.2.2:6881")
		tr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("info_hash") != string(expected[:]) {
				t.Error("tracker received the wrong identity")
			}
			addr := binary.BigEndian.AppendUint16(seed.Addr().AsSlice(), seed.Port())
			fmt.Fprintf(w, "d5:peers6:%se", addr)
		}))
		defer tr.Close()
		client, peer := net.Pipe()
		defer peer.Close()
		src := Sources{
			V2: v2, Trackers: []string{tr.URL}, Announce: tracker.Announce{Port: 6881},
			Dial: new(net.Dialer).DialContext, Allow: func(addr netip.AddrPort) bool { return addr == seed },
			PeerDial: func(context.Context, string, string) (net.Conn, error) { return client, nil },
		}
		report, err := Connect(ctx, pool, src)
		if err != nil || report.Attached != 1 {
			t.Fatal("failed to connect", report, err)
		}
		deadline, _ := ctx.Deadline()
		peer.SetReadDeadline(deadline)
		var handshake [68]byte
		if _, err := io.ReadFull(peer, handshake[:]); err != nil || [20]byte(handshake[28:48]) != expected {
			t.Fatal("wrong peer handshake", err)
		}
		if (handshake[27]&0x10 != 0) == v2 {
			t.Fatal("offer upgrade only on the v1 swarm")
		}
	}
}

func TestV2RoundRejectsClassicBeforeDiscovery(t *testing.T) {
	pool, err := native.OpenHash([20]byte{1}, nil, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	src := Sources{
		V2: true, Peers: []netip.AddrPort{netip.MustParseAddrPort("192.0.2.2:6881")},
		Allow: func(netip.AddrPort) bool { return true },
		PeerDial: func(context.Context, string, string) (net.Conn, error) {
			t.Error("dialed a peer on a missing v2 identity")
			return nil, io.EOF
		},
	}
	if _, err := Connect(t.Context(), pool, src); !errors.Is(err, native.ErrInvalid) {
		t.Fatal("unexpected error", err)
	}
}

func TestTrackerQueue(t *testing.T) {
	pool, err := native.OpenHash([20]byte{1}, nil, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	// Block all active trackers until the test frees one slot at a time.
	started := make(chan string, MaxTrackers+1)
	release := make(chan struct{})
	var active atomic.Int32
	src := Sources{
		Announce: tracker.Announce{Port: 6881},
		Allow:    func(netip.AddrPort) bool { return true },
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if active.Add(1) > 8 || network != "udp" {
				t.Errorf("unexpected dial %s %s", network, address)
			}
			defer active.Add(-1)
			started <- "udp://" + address
			select {
			case <-release:
				return nil, io.EOF
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	for i := range 33 {
		src.Trackers = append(src.Trackers, fmt.Sprintf("udp://tracker-%d.invalid:80", i))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := Connect(ctx, pool, src); !errors.Is(err, native.ErrInvalid) || len(started) != 0 {
		t.Fatal("accepted oversized tracker list", err)
	}
	src.Trackers = src.Trackers[:32]
	if _, err := Connect(ctx, pool, src); !errors.Is(err, native.ErrPolicy) || len(started) != 0 {
		t.Fatal("sent an unknown hash to multiple trackers", err)
	}
	src.KnownPublic = true
	done := make(chan struct{})
	go func() {
		defer close(done)
		report, err := Connect(ctx, pool, src)
		if !errors.Is(err, ErrNoPeers) || report.LookupsFailed != 32 {
			t.Errorf("unexpected tracker result %v %v", report, err)
		}
	}()

	// The first eight can start in any order. Later slots are released singly.
	first := make(map[string]bool)
	for _, url := range src.Trackers[:8] {
		first[url] = true
	}
	for i, want := range src.Trackers {
		if i >= 8 {
			select {
			case release <- struct{}{}:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		select {
		case got := <-started:
			if i < 8 {
				if !first[got] {
					t.Fatalf("unexpected initial tracker %s", got)
				}
				delete(first, got)
			} else if got != want {
				t.Fatalf("dialed %s, want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	<-done
	src.Trackers = []string{src.Trackers[0], src.Trackers[0]}
	report, err := Connect(ctx, pool, src)
	if !errors.Is(err, ErrNoPeers) || report.LookupsFailed != 1 || len(started) != 1 {
		t.Fatal("duplicate tracker received more than one announce", report, err)
	}
}

func TestSeedDuringTrackerBacklog(t *testing.T) {
	pool, err := native.OpenHash([20]byte{1}, nil, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	seed := netip.MustParseAddrPort("192.0.2.1:6881")
	client, remote := net.Pipe()
	defer client.Close()
	defer remote.Close()
	started := make(chan struct{}, 11)
	var stopped atomic.Int32
	src := Sources{
		KnownPublic: true,
		Peers:       []netip.AddrPort{seed},
		Announce:    tracker.Announce{Port: 6881},
		Allow:       func(addr netip.AddrPort) bool { return addr == seed },
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network == "tcp" && address == seed.String() {
				return client, nil
			}
			started <- struct{}{}
			<-ctx.Done()
			stopped.Add(1)
			return nil, ctx.Err()
		},
	}
	for i := range 11 {
		src.Trackers = append(src.Trackers, fmt.Sprintf("http://tracker-%d.invalid", i))
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		report, err := Connect(ctx, pool, src)
		if !errors.Is(err, context.Canceled) || report.Attached != 1 {
			t.Errorf("unexpected discovery result %v %v", report, err)
		}
	}()
	for range 8 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	deadline, _ := ctx.Deadline()
	remote.SetReadDeadline(deadline)
	if _, err := io.ReadFull(remote, make([]byte, 68)); err != nil {
		t.Fatal("seed handshake stalled", err)
	}
	cancel()
	<-done
	if len(started) != 0 || stopped.Load() != 8 {
		t.Fatal("queued tracker started or active dial outlived discovery")
	}
}

// The fastest tracker may have a completely stale list. A later tracker
// must still get a chance before the first TCP timeout, even if the early
// list would consume the whole round's attempt budget.
func TestLateTracker(t *testing.T) {
	for _, tc := range []struct {
		trackers int
		scenario string
	}{{2, "refused"}, {2, "stalled"}, {MaxTrackers, "refused"}, {MaxTrackers, "stalled"}} {
		t.Run(fmt.Sprintf("%d/%s", tc.trackers, tc.scenario), func(t *testing.T) {
			pool, err := native.OpenHash([20]byte{1}, nil, native.Config{Policy: native.AttachedOnly})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			var replies atomic.Int32
			seed := netip.MustParseAddrPort("192.0.2.2:6881")
			ready := make(chan struct{})
			tr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var peers []byte
				if r.URL.Path == "/late" {
					select {
					case <-ready:
					case <-r.Context().Done():
						return
					}
					// Let the first response fill the queue before replying.
					time.Sleep(20 * time.Millisecond)
					peers = binary.BigEndian.AppendUint16(seed.Addr().AsSlice(), seed.Port())
				} else {
					base := 2000 + int(replies.Add(1))*112
					for port := range 112 {
						peers = binary.BigEndian.AppendUint16(append(peers, 192, 0, 2, 1), uint16(base+port))
					}
				}
				fmt.Fprintf(w, "d5:peers%d:%se", len(peers), peers)
			}))
			defer tr.Close()
			client, remote := net.Pipe()
			defer client.Close()
			defer remote.Close()
			var attempted, active atomic.Int32
			var urls []string
			for i := range tc.trackers - 1 {
				urls = append(urls, fmt.Sprintf("%s/%d", tr.URL, i))
			}
			src := Sources{
				Trackers:    append(urls, tr.URL+"/late"),
				Announce:    tracker.Announce{Port: 6881},
				KnownPublic: true,
				Dial:        new(net.Dialer).DialContext,
				Allow:       func(netip.AddrPort) bool { return true },
				PeerDial: func(ctx context.Context, network, addr string) (net.Conn, error) {
					if active.Add(1) > 48 {
						t.Error("peer dial concurrency exceeded")
					}
					defer active.Add(-1)
					if addr == seed.String() {
						return client, nil
					}
					if attempted.Add(1) == 12 {
						close(ready)
					}
					if tc.scenario == "stalled" {
						<-ctx.Done()
					}
					return nil, io.EOF
				},
			}
			done := make(chan Report, 1)
			start := time.Now()
			go func() {
				report, _ := Connect(ctx, pool, src)
				done <- report
			}()
			deadline, _ := ctx.Deadline()
			remote.SetReadDeadline(deadline)
			_, err = io.ReadFull(remote, make([]byte, 68))
			cancel()
			report := <-done
			t.Log("handshake", time.Since(start), "dials", report.Attempted)
			if err != nil || report.Attached != 1 || report.Attempted > 96 || active.Load() != 0 {
				t.Fatal("later seed was starved or dial budget exceeded", err, report)
			}
		})
	}
}
