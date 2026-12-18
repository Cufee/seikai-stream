package discovery

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/anacrolix/dht/v2"
	"github.com/anacrolix/dht/v2/krpc"
	peerstore "github.com/anacrolix/dht/v2/peer-store"
	"golang.org/x/time/rate"
)

var public = Swarm{InfoHash: [20]byte{42}, KnownPublic: true}

type fixturePeers struct{}

func (fixturePeers) AddPeer(peerstore.InfoHash, krpc.NodeAddr) {}

func (fixturePeers) GetPeers(hash peerstore.InfoHash) []krpc.NodeAddr {
	if hash != public.InfoHash {
		return nil
	}
	return []krpc.NodeAddr{{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 6881}}
}

func localServer(t *testing.T, cfg dht.ServerConfig) *dht.Server {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Conn = conn
	cfg.NoSecurity = true
	// Repeated tests can exhaust the process-wide limiter and drop replies.
	limit := dht.DefaultSendLimiter
	cfg.SendLimiter = rate.NewLimiter(limit.Limit(), limit.Burst())
	cfg.StartingNodes = func() ([]dht.Addr, error) {
		t.Error("unexpected bootstrap")
		return nil, errors.New("bootstrap disabled")
	}
	s, err := dht.NewServer(&cfg)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func addNode(t *testing.T, client, node *dht.Server) {
	t.Helper()
	a := node.Addr().(*net.UDPAddr)
	if err := client.AddNode(krpc.NodeInfo{ID: node.ID(), Addr: krpc.NodeAddr{IP: a.IP, Port: a.Port}}); err != nil {
		t.Fatal(err)
	}
}

func TestLookupDHT(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	client := localServer(t, dht.ServerConfig{})
	var got []netip.AddrPort
	yield := func(addr netip.AddrPort) bool {
		got = append(got, addr)
		return true
	}
	if err := LookupDHT(ctx, client, public, yield); err == nil {
		t.Fatal("accepted empty routing table")
	}
	addNode(t, client, localServer(t, dht.ServerConfig{PeerStore: fixturePeers{}}))
	for _, swarm := range []Swarm{{InfoHash: public.InfoHash}, {KnownPublic: true}} {
		if err := LookupDHT(ctx, client, swarm, yield); err == nil {
			t.Fatal("accepted untrusted or missing hash")
		}
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	if err := LookupDHT(stopped, client, public, yield); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled lookup: %v", err)
	}
	if n := client.Stats().OutboundQueriesAttempted; n != 0 {
		t.Fatalf("sent %d queries before opt-in", n)
	}
	if err := LookupDHT(ctx, client, public, yield); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:6881")}) {
		t.Fatalf("got %v", got)
	}
	if n := client.Stats().OutboundQueriesAttempted; n != 1 {
		t.Fatalf("sent %d queries, want only get_peers", n)
	}
}

func TestCancelInFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	client := localServer(t, dht.ServerConfig{})
	addNode(t, client, localServer(t, dht.ServerConfig{
		OnQuery: func(*krpc.Msg, net.Addr) bool {
			cancel()
			return false
		},
	}))
	err := LookupDHT(ctx, client, public, func(netip.AddrPort) bool {
		t.Error("unexpected peer")
		return false
	})
	if !errors.Is(err, context.Canceled) || client.Stats().OutstandingTransactions != 0 {
		t.Fatalf("lookup did not shut down: %v, %+v", err, client.Stats())
	}
}

func TestStreamPeers(t *testing.T) {
	ip := net.IPv4(127, 0, 0, 1)
	replies := make(chan dht.PeersValues, 2)
	replies <- dht.PeersValues{Peers: []dht.Peer{
		{IP: nil, Port: 1}, {IP: ip, Port: 0}, {IP: ip, Port: 65536}, {IP: ip, Port: 1},
	}}
	peers := []dht.Peer{{IP: ip.To4(), Port: 1}, {IP: net.IPv6loopback, Port: 1}}
	for port := 2; port <= maxPeers+1; port++ {
		peers = append(peers, dht.Peer{IP: ip, Port: port})
	}
	replies <- dht.PeersValues{Peers: peers}
	close(replies)
	var got []netip.AddrPort
	err := streamPeers(t.Context(), replies, func(a netip.AddrPort) bool {
		got = append(got, a)
		return true
	})
	if err != nil || len(got) != maxPeers || got[0].String() != "127.0.0.1:1" || got[1].String() != "[::1]:1" {
		t.Fatalf("unexpected results: %v (%v)", got, err)
	}
}

func TestStopWithinReply(t *testing.T) {
	for _, cancelDuringYield := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		replies := make(chan dht.PeersValues, 1)
		replies <- dht.PeersValues{Peers: []dht.Peer{
			{IP: net.IPv6loopback, Port: 1}, {IP: net.IPv6loopback, Port: 2},
		}}
		calls := 0
		err := streamPeers(ctx, replies, func(netip.AddrPort) bool {
			calls++
			if cancelDuringYield {
				cancel()
				return true
			}
			return false
		})
		cancel()
		var wantErr error
		if cancelDuringYield {
			wantErr = context.Canceled
		}
		if calls != 1 || !errors.Is(err, wantErr) {
			t.Fatalf("cancel=%v: %d calls, err=%v", cancelDuringYield, calls, err)
		}
	}
}
