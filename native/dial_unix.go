//go:build cgo && seikai_native && unix

package native

import (
	"context"
	"io"
	"net"
	"net/netip"
	"os"
	"syscall"
	"time"

	"github.com/Cufee/seikai-stream/native/internal/routeerr"
)

// DialPeer connects a vetted peer through the supplied route only. For a
// user-space WireGuard tunnel pass the netstack's DialContext. For an OS
// tunnel pass a dialer bound to that route. The dialer must honor ctx and
// must not call back into Swarm. Canceling ctx limits the dial, not playback.
// Online(false) cancels outstanding dials and all userspace bridges.
// Raw TCP sockets take the descriptor path without a data copy.
// Other connections must support write deadlines and unblock I/O on Close.
// Host dial errors are redacted. Use errors.Is or errors.As to classify them.
func (s *Swarm) DialPeer(ctx context.Context, addr netip.AddrPort, dial func(context.Context, string, string) (net.Conn, error)) error {
	return s.dialPeer(ctx, addr, dial, false)
}

// DialPeerV2 sends the v2 identity from the first handshake. Use it for
// known v2 peers. If using MSE, also pass V2Topic to transport.MSE.
func (s *Swarm) DialPeerV2(ctx context.Context, addr netip.AddrPort, dial func(context.Context, string, string) (net.Conn, error)) error {
	if _, ok := s.V2Topic(); !ok {
		return ErrInvalid
	}
	return s.dialPeer(ctx, addr, dial, true)
}

func (s *Swarm) dialPeer(ctx context.Context, addr netip.AddrPort, dial func(context.Context, string, string) (net.Conn, error), v2 bool) error {
	ip := addr.Addr().Unmap()
	if dial == nil || !addr.IsValid() || addr.Port() == 0 || ip.IsUnspecified() || ip.IsMulticast() {
		return ErrInvalid
	}
	return s.withRoute(ctx, func(wait context.Context, r *route) error {
		c, err := dial(wait, "tcp", addr.String())
		if err != nil {
			return routeerr.Wrap("peer dial", err)
		}
		if c == nil {
			return ErrIO
		}
		if wait.Err() != nil || r.ctx.Err() != nil {
			c.Close()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrOffline
		}
		if tcp, ok := c.(*net.TCPConn); ok {
			defer tcp.Close()
			return s.attach(tcp, v2)
		}
		if err := s.bridge(r, c, v2); err != nil {
			c.Close()
			return err
		}
		return nil
	})
}

// A userspace connection has no socket descriptor. A local socket pair
// provides bounded backpressure and lets the core use the same readiness
// loop without putting a listener on the machine or bypassing the tunnel.
func (s *Swarm) bridge(r *route, c net.Conn, v2 bool) error {
	syscall.ForkLock.RLock()
	pair, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(pair[0])
		syscall.CloseOnExec(pair[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return err
	}
	reader := os.NewFile(uintptr(pair[0]), "stream-relay")
	writer := os.NewFile(uintptr(pair[1]), "stream-core")
	defer writer.Close()
	pipe, err := net.FileConn(reader)
	reader.Close()
	if err != nil {
		return err
	}
	if err = s.attach(writer, v2); err != nil {
		pipe.Close()
		return err
	}
	r.active.Go(func() {
		ctx, cancel := context.WithCancel(r.ctx)
		defer cancel()
		done := make(chan struct{}, 2)
		copyStream := func(dst io.Writer, src io.Reader) {
			_, _ = io.Copy(dst, src)
			cancel()
			done <- struct{}{}
		}
		go copyStream(relayWriter{c, 6 * time.Second}, pipe)
		go copyStream(pipe, c)
		<-ctx.Done()
		pipe.Close()
		c.Close()
		<-done
		<-done
	})
	return nil
}

// A peer that stops consuming data can strand both directions of the
// relay after the core closes its socket. Bound each outstanding write.
// Expose only Write so io.Copy cannot bypass the deadline via ReaderFrom.
type relayWriter struct {
	conn    net.Conn
	timeout time.Duration
}

func (w relayWriter) Write(b []byte) (int, error) {
	if err := w.conn.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil {
		return 0, err
	}
	return w.conn.Write(b)
}
