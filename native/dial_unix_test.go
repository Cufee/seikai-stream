//go:build cgo && seikai_native && unix

package native

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestRelayWriteTimeout(t *testing.T) {
	c, peer := net.Pipe()
	defer c.Close()
	defer peer.Close()
	done := make(chan error, 1)
	go func() {
		_, err := (relayWriter{c, 15 * time.Millisecond}).Write([]byte("handshake"))
		done <- err
	}()
	select {
	case err := <-done:
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("silent peer stranded the writer")
	}
}

func TestDialRejectsMappedInvalidAddress(t *testing.T) {
	s, err := OpenHash([20]byte{1}, nil, Config{Policy: AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, raw := range []string{"[::ffff:0.0.0.0]:80", "[::ffff:224.0.0.1]:80"} {
		err := s.DialPeer(t.Context(), netip.MustParseAddrPort(raw), func(context.Context, string, string) (net.Conn, error) {
			t.Error("invalid IP reached the host dialer")
			return nil, ErrPolicy
		})
		if !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
}

func TestRetireRouteWhileDialing(t *testing.T) {
	for _, action := range []string{"offline", "close"} {
		t.Run(action, func(t *testing.T) {
			s, err := OpenHash([20]byte{1}, nil, Config{Policy: AttachedOnly})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			endpoint := netip.MustParseAddrPort("192.0.2.1:6881")
			client, remote := net.Pipe()
			defer remote.Close()
			if err := s.DialPeer(ctx, endpoint, func(context.Context, string, string) (net.Conn, error) {
				return client, nil
			}); err != nil {
				t.Fatal(err)
			}
			deadline, _ := ctx.Deadline()
			remote.SetReadDeadline(deadline)
			if _, err := io.ReadFull(remote, make([]byte, 73)); err != nil {
				t.Fatal(err)
			}
			started, release := make(chan struct{}), make(chan struct{})
			dialed := make(chan error, 1)
			go func() {
				dialed <- s.DialPeer(ctx, endpoint, func(dial context.Context, _, _ string) (net.Conn, error) {
					close(started)
					<-dial.Done()
					select {
					case <-release:
					case <-ctx.Done():
					}
					return nil, dial.Err()
				})
			}()
			<-started
			stopped := make(chan error, 1)
			go func() {
				if action == "close" {
					stopped <- s.Close()
				} else {
					stopped <- s.Online(false)
				}
			}()
			// A slow dial must not delay disconnect of already active peers.
			_, err = remote.Read(make([]byte, 1))
			close(release)
			if !errors.Is(err, io.EOF) || ctx.Err() != nil {
				t.Fatal("relay still connected", err, ctx.Err())
			}
			if err := <-dialed; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if err := <-stopped; err != nil {
				t.Fatal(err)
			}
		})
	}
}
