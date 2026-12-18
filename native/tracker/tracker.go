// Package tracker performs one-shot announces to a single host-approved tracker.
package tracker

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Announce identifies the v1 swarm and the caller's peer, listening port and byte counts.
type Announce struct {
	InfoHash, PeerID           [20]byte
	Port                       uint16
	Downloaded, Left, Uploaded uint64
}

func (Announce) String() string         { return "tracker.Announce[redacted]" }
func (a Announce) GoString() string     { return a.String() }
func (a Announce) LogValue() slog.Value { return slog.StringValue(a.String()) }

// DialFunc routes a TCP or UDP connection, including any hostname resolution.
type DialFunc = func(context.Context, string, string) (net.Conn, error)

const (
	maxResponse = 64 << 10
	maxPeers    = 256
)

var errResponse = errors.New("tracker: invalid response")

// Lookup sends one eventless announce with a 15-second upper bound. The dialer
// must honor ctx, handle DNS itself, and return a connected socket. For UDP,
// RemoteAddr must identify the tracker IP family and match any udp4 or udp6
// restriction. Only compact peer lists are accepted. The caller must vet the
// returned addresses before using them. Transport errors omit host and wire
// details from logs. Use errors.Is or errors.As to inspect the cause.
func Lookup(ctx context.Context, dial DialFunc, rawURL string, a Announce) ([]netip.AddrPort, error) {
	if dial == nil || a.Port == 0 || len(rawURL) > 8192 {
		return nil, errors.New("tracker: invalid lookup parameters")
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.Contains(rawURL, "#") ||
		strings.HasSuffix(u.Host, ":") {
		return nil, errors.New("tracker: invalid URL")
	}
	if u.Port() != "" || u.Scheme == "udp" || u.Scheme == "udp4" || u.Scheme == "udp6" {
		if port, err := strconv.ParseUint(u.Port(), 10, 16); err != nil || port == 0 {
			return nil, errors.New("tracker: invalid port")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var peers []netip.AddrPort
	switch u.Scheme {
	case "http", "https":
		peers, err = lookupHTTP(ctx, dial, u, a)
	case "udp", "udp4", "udp6":
		peers, err = lookupUDP(ctx, dial, u, a)
	default:
		return nil, errors.New("tracker: unsupported scheme")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return peers, err
}

// BEPs 23 and 7 encode each peer as IP bytes followed by a network-order port.
func compact(peers []netip.AddrPort, data []byte, ipLen int) ([]netip.AddrPort, error) {
	stride := ipLen + 2
	if len(data)%stride != 0 {
		return nil, errResponse
	}
	for len(data) > 0 && len(peers) < maxPeers {
		ip, _ := netip.AddrFromSlice(data[:ipLen])
		if port := binary.BigEndian.Uint16(data[ipLen:]); port != 0 {
			peers = append(peers, netip.AddrPortFrom(ip.Unmap(), port))
		}
		data = data[stride:]
	}
	return peers, nil
}
