//go:build cgo && seikai_native && unix

package discovery

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/Cufee/seikai-stream/native"
	"github.com/Cufee/seikai-stream/native/tracker"
	"github.com/anacrolix/dht/v2"
)

// MaxTrackers is the number of approved tracker URLs allowed per Connect
// call. URLs are queued in host priority order, with up to eight in flight.
const MaxTrackers = 32

// Sources is one explicitly approved discovery round. Dial handles tracker
// DNS and sockets. It also handles peers unless PeerDial is provided, for
// example to negotiate MSE or use a host-owned µTP socket. Both dialers
// must honor cancellation and use the same approved route. PeerDial is
// never used for a tracker. Allow must vet every literal peer address.
// DHT must already use the same route, including its bootstrap policy.
// Supply tracker counters and a real announce port for approved trackers.
// The pool supplies the infohash and peer ID. No torrent hints are followed.
// Only assert KnownPublic for hashes from a trusted public source. Before
// metadata resolves, this is required for DHT or parallel tracker lookups.
// For private torrents, supply a single authorized tracker and only peers
// learned from that tracker. Retire the route before switching trackers.
type Sources struct {
	// V2 selects the hybrid swarm's truncated SHA-256 identity for all
	// trackers, DHT and peer handshakes in this round. Only supply known
	// v2 endpoints. When using MSE, configure it with pool.V2Topic too.
	// The default round uses v1 discovery and offers an in-band upgrade.
	V2          bool
	Peers       []netip.AddrPort
	Trackers    []string
	Announce    tracker.Announce
	DHT         *dht.Server
	KnownPublic bool
	Dial        tracker.DialFunc
	PeerDial    tracker.DialFunc
	Allow       func(netip.AddrPort) bool
}

// Keep URLs, passkeys and peer addresses out of routine log arguments.
func (Sources) String() string         { return "discovery.Sources[redacted]" }
func (Sources) GoString() string       { return "discovery.Sources[redacted]" }
func (s Sources) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Report describes socket admission. An attached peer must still complete
// the BitTorrent handshake and prove its data against the requested hash.
type Report struct {
	LookupsFailed int
	Rejected      int
	Attempted     int
	Attached      int
}

var ErrNoPeers = errors.New("discovery: no approved peer connected")

// Connect streams candidates into pool while lookups are running. Start it
// alongside Wait or NewNativeSession. Cancel ctx to finish discovery without
// dropping admitted peers. Online(false) and Close stop both. Call Connect
// again with fresh sources after a route change. No retries or background
// announcements outlive this call. A round tries at most 96 distinct
// approved peers, with up to 48 dials in flight. A host can further limit
// concurrency or rate in PeerDial. Always use AttachedOnly for a VPN.
func Connect(ctx context.Context, pool *native.Swarm, src Sources) (report Report, err error) {
	if src.PeerDial == nil {
		src.PeerDial = src.Dial
	}
	if pool == nil || src.PeerDial == nil || src.Allow == nil || len(src.Trackers) > MaxTrackers ||
		len(src.Peers) > maxPeers || len(src.Trackers) != 0 && (src.Announce.Port == 0 || src.Dial == nil) ||
		src.DHT != nil && !src.KnownPublic {
		return report, native.ErrInvalid
	}
	if len(src.Trackers) > 1 {
		unique := make([]string, 0, len(src.Trackers))
		for _, url := range src.Trackers {
			if !slices.Contains(unique, url) {
				unique = append(unique, url)
			}
		}
		src.Trackers = unique
	}
	err = pool.WithRoute(ctx, func(ctx context.Context) error {
		meta, ready, err := pool.Poll()
		if err != nil {
			return err
		}
		public := ready && !meta.Private || !ready && src.KnownPublic
		if !public && (src.DHT != nil || len(src.Trackers) > 1) {
			return native.ErrPolicy
		}
		src.Announce.InfoHash = meta.Hash
		if src.V2 {
			topic, ok := pool.V2Topic()
			if !ok {
				return native.ErrInvalid
			}
			src.Announce.InfoHash = topic
		}
		src.Announce.PeerID, err = pool.PeerID()
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		report = connect(ctx, pool, src)
		if err := ctx.Err(); err != nil {
			return err
		}
		if report.Attached == 0 {
			return ErrNoPeers
		}
		return nil
	})
	return
}

type candidates struct {
	source int
	peers  []netip.AddrPort
	failed bool
}

func lookup(ctx context.Context, src Sources) <-chan candidates {
	matches := make(chan candidates, 32)
	send := func(item candidates) bool {
		select {
		case matches <- item:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var lookups sync.WaitGroup
	// Queue without blocking the consumer while the first trackers are busy.
	urls := make(chan int, len(src.Trackers))
	for i := range src.Trackers {
		urls <- i
	}
	close(urls)
	for range min(8, len(src.Trackers)) {
		lookups.Go(func() {
			for i := range urls {
				if ctx.Err() != nil {
					return
				}
				peers, err := tracker.Lookup(ctx, src.Dial, src.Trackers[i], src.Announce)
				send(candidates{source: i + 1, peers: peers, failed: err != nil})
			}
		})
	}
	if src.DHT != nil {
		lookups.Go(func() {
			source := len(src.Trackers) + 1
			yield := func(a netip.AddrPort) bool {
				return send(candidates{source: source, peers: []netip.AddrPort{a}})
			}
			err := LookupDHT(ctx, src.DHT, Swarm{src.Announce.InfoHash, src.KnownPublic}, yield)
			send(candidates{source: source, failed: err != nil})
		})
	}
	go func() { lookups.Wait(); close(matches) }()
	return matches
}

type peerQueue struct {
	peers     []netip.AddrPort
	tried     int
	responded bool
}

// Prefer the least sampled source, breaking ties in caller order.
func nextQueue(queues []peerQueue) *peerQueue {
	var best *peerQueue
	for i := range queues {
		q := &queues[i]
		if len(q.peers) != 0 && (best == nil || q.tried < best.tried) {
			best = q
		}
	}
	return best
}

func connect(ctx context.Context, pool *native.Swarm, src Sources) (report Report) {
	attach := pool.DialPeer
	if src.V2 {
		attach = pool.DialPeerV2
	}
	const parallel = 48
	pending := len(src.Trackers)
	if src.DHT != nil {
		pending++
	}
	queues := make([]peerQueue, pending+1)
	queues[0].peers = src.Peers
	matches := lookup(ctx, src)
	results := make(chan bool, parallel)
	seen := make(map[netip.AddrPort]bool)
	active := 0
	for {
		// Fast refusals can consume the entire budget in milliseconds.
		// Silent peers can occupy all slots for seconds. Reserve one slot
		// and two attempts per outstanding source, plus three extra slots
		// so even the final source can try several peers immediately.
		limit := parallel
		if pending > 0 {
			limit -= pending + 3
		}
		for active < limit && report.Attempted < 2*limit && ctx.Err() == nil {
			q := nextQueue(queues)
			if q == nil {
				break
			}
			a := q.peers[0]
			q.peers = q.peers[1:]
			addr := netip.AddrPortFrom(a.Addr().Unmap(), a.Port())
			if seen[addr] {
				continue
			}
			seen[addr] = true
			if !addr.IsValid() || addr.Port() == 0 || addr.Addr().IsUnspecified() ||
				addr.Addr().IsMulticast() || !src.Allow(addr) {
				report.Rejected++
				continue
			}
			q.tried++
			report.Attempted++
			active++
			go func() {
				dial, cancel := context.WithTimeout(ctx, 4*time.Second)
				err := attach(dial, addr, src.PeerDial)
				cancel()
				results <- err == nil
			}()
		}
		if matches == nil && active == 0 {
			return report
		}
		select {
		case item, ok := <-matches:
			if !ok {
				matches = nil
				continue
			}
			q := &queues[item.source]
			if !q.responded {
				q.responded = true
				pending--
			}
			if item.failed {
				report.LookupsFailed++
				continue
			}
			q.peers = append(q.peers, item.peers...)
		case attached := <-results:
			active--
			if attached {
				report.Attached++
			}
		}
	}
}
