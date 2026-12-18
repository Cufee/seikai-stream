//go:build cgo && seikai_native && unix

// Package transport adapts host-routed peer streams for native.Swarm.DialPeer
// and discovery.Sources.PeerDial. These adapters never retry on another route
// or fall back to plaintext. Keep tracker and discovery sockets separate.
package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"

	utp "github.com/anacrolix/go-utp"
	"github.com/anacrolix/torrent/mse"
)

// DialFunc accepts the "tcp" stream request and vetted IP:port from DialPeer.
// Canceling the context after a successful dial leaves the stream usable.
type DialFunc = func(context.Context, string, string) (net.Conn, error)

// Adapter errors omit peer addresses, keys and details from the wire.
var (
	ErrInvalid   = errors.New("transport: invalid peer or dialer")
	ErrDial      = errors.New("transport: peer connection failed")
	ErrHandshake = errors.New("transport: MSE negotiation failed")
)

func validPeer(network, address string) bool {
	p, err := netip.ParseAddrPort(address)
	ip := p.Addr().Unmap()
	return network == "tcp" && err == nil && p.Port() != 0 &&
		!ip.IsUnspecified() && !ip.IsMulticast()
}

func connected(ctx context.Context, c net.Conn, err error) (net.Conn, error) {
	if err == nil && c != nil && ctx.Err() == nil {
		return c, nil
	}
	if c != nil {
		c.Close()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, ErrDial
}

// UTP uses a caller-owned µTP socket, e.g. utp.PureGo.NewSocket(packetConn).
// Bind the packet connection to the approved route. The host controls inbound
// filtering and must close the socket after Online(false) on route changes.
func UTP(socket utp.Socket) DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if socket == nil || !validPeer(network, address) {
			return nil, ErrInvalid
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c, err := socket.DialContext(ctx, "udp", address)
		return connected(ctx, c, err)
	}
}

// MSE negotiates legacy BitTorrent RC4 obfuscation for compatibility. Use a
// VPN for privacy. Pass a routed TCP dialer or wrap UTP(socket), for example
// src.PeerDial = transport.MSE(transport.UTP(socket), topic). A caller using
// DialPeer directly should set a context deadline covering the handshake.
func MSE(dial DialFunc, topic [20]byte) DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if dial == nil || topic == [20]byte{} || !validPeer(network, address) {
			return nil, ErrInvalid
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := dial(ctx, network, address)
		raw, err = connected(ctx, raw, err)
		if err != nil {
			return nil, err
		}
		// Interrupt both directions, including a blocked handshake writer.
		closed := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			raw.Close()
			close(closed)
		})
		stream, method, err := mse.InitiateHandshakeContext(ctx, raw, topic[:], nil, mse.CryptoMethodRC4)
		if !stop() {
			<-closed
			return nil, ctx.Err()
		}
		if err != nil || method != mse.CryptoMethodRC4 || ctx.Err() != nil {
			raw.Close()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, ErrHandshake
		}
		return &mseConn{Conn: raw, stream: stream}, nil
	}
}

// Expose only net.Conn so a raw descriptor or io.Copy fast path cannot
// bypass the cipher. Each direction has independent, mutable cipher state.
type mseConn struct {
	net.Conn
	stream          io.ReadWriter
	readMu, writeMu sync.Mutex
	writeErr        error
}

func (c *mseConn) Read(b []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	return c.stream.Read(b)
}

func (c *mseConn) Write(b []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	n, err := c.stream.Write(b)
	if n != len(b) {
		// A short write advances the cipher beyond the transmitted bytes.
		if err == nil {
			err = io.ErrShortWrite
		}
		c.writeErr = err
	}
	return n, err
}
