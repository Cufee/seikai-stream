// Package discovery streams untrusted peer candidates to the playback host.
package discovery

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"

	"github.com/anacrolix/dht/v2"
)

// Swarm selects a v1 or truncated v2 identity. Set KnownPublic only from a trusted source.
// Leave it false for private torrents and hashes of unknown privacy.
type Swarm struct {
	InfoHash    [20]byte
	KnownPublic bool
}

func (Swarm) String() string         { return "discovery.Swarm[redacted]" }
func (s Swarm) GoString() string     { return s.String() }
func (s Swarm) LogValue() slog.Value { return slog.StringValue(s.String()) }

const maxPeers = 256

// LookupDHT queries the host's populated DHT routing table for swarm. This
// discloses the hash to DHT nodes but never announces a local peer. The host
// owns the server, its network policy and the lookup deadline.
//
// yield runs synchronously for up to 256 unique addresses. Vet each address
// before use and return false to stop. LookupDHT never dials these peers.
func LookupDHT(ctx context.Context, server *dht.Server, swarm Swarm, yield func(netip.AddrPort) bool) error {
	if !swarm.KnownPublic {
		return errors.New("discovery: DHT requires a known public torrent")
	}
	if server == nil || swarm.InfoHash == [20]byte{} || yield == nil {
		return errors.New("discovery: invalid DHT lookup parameters")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// An empty table makes AnnounceTraversal fall back to StartingNodes,
	// which can resolve public bootstrap hosts.
	if server.NumNodes() == 0 {
		return errors.New("discovery: DHT routing table is empty")
	}
	lookup, err := server.AnnounceTraversal(swarm.InfoHash)
	if err != nil {
		return err
	}
	defer func() {
		lookup.Close()
		// In-flight replies can block on the unbuffered Peers channel
		// until consumed, preventing the traversal from shutting down.
		for range lookup.Peers {
		}
	}()
	return streamPeers(ctx, lookup.Peers, yield)
}

func streamPeers(ctx context.Context, replies <-chan dht.PeersValues, yield func(netip.AddrPort) bool) error {
	seen := make(map[netip.AddrPort]bool)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case reply, ok := <-replies:
			if !ok {
				return ctx.Err()
			}
			for _, peer := range reply.Peers {
				if err := ctx.Err(); err != nil {
					return err
				}
				ip, ok := netip.AddrFromSlice(peer.IP)
				if !ok || peer.Port <= 0 || peer.Port > 65535 {
					continue
				}
				addr := netip.AddrPortFrom(ip.Unmap(), uint16(peer.Port))
				if seen[addr] {
					continue
				}
				seen[addr] = true
				if !yield(addr) || len(seen) == maxPeers {
					return ctx.Err()
				}
			}
		}
	}
}
