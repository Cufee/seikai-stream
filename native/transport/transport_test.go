//go:build cgo && seikai_native && unix

package transport_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream/native/transport"
	utp "github.com/anacrolix/go-utp"
	"github.com/anacrolix/torrent/mse"
)

func socket(t *testing.T) utp.Socket {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s, err := utp.PureGo.NewSocket(pc)
	if err != nil {
		pc.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestPeerStream(t *testing.T) {
	for _, tc := range []struct {
		name     string
		utp, mse bool
	}{{"tcp-mse", false, true}, {"utp", true, false}, {"utp-mse", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			var listener net.Listener
			dial := new(net.Dialer).DialContext
			if tc.utp {
				listener = socket(t)
				dial = transport.UTP(socket(t))
			} else {
				l, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer l.Close()
				listener = l
			}
			topic := [20]byte{1, 9, 5}
			if tc.mse {
				dial = transport.MSE(dial, topic)
			}
			deadline := time.Now().Add(5 * time.Second)
			payload := bytes.Repeat([]byte("piece"), 8192)
			received := make(chan error, 1)
			go func() {
				c, err := listener.Accept()
				if err != nil {
					received <- err
					return
				}
				defer c.Close()
				if err := c.SetDeadline(deadline); err != nil {
					received <- err
					return
				}
				var stream io.ReadWriter = c
				if tc.mse {
					stream, _, err = mse.ReceiveHandshake(t.Context(), c, func(f func([]byte) bool) {
						f(topic[:])
					}, func(mse.CryptoMethod) mse.CryptoMethod { return mse.CryptoMethodRC4 })
					if err != nil {
						received <- err
						return
					}
				}
				got := make([]byte, len(payload))
				if _, err = io.ReadFull(stream, got); err == nil {
					_, err = stream.Write(got)
				}
				received <- err
			}()
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			c, err := dial(ctx, "tcp", listener.Addr().String())
			cancel() // Connect cancels its per-peer dial before playback starts.
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err = c.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if _, err = c.Write(payload); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(payload))
			if _, err = io.ReadFull(c, got); err != nil || !bytes.Equal(got, payload) {
				t.Fatal("peer stream mismatch", err)
			}
			if err = <-received; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMSECancel(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dial := transport.MSE(func(context.Context, string, string) (net.Conn, error) {
		return a, nil
	}, [20]byte{1})
	done := make(chan error, 1)
	go func() {
		_, err := dial(ctx, "tcp", "127.0.0.1:1")
		done <- err
	}()
	if err := b.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// Read a single byte then stall both the handshake writer and reader.
	if _, err := b.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stalled handshake outlived its route")
	}
	if _, err := b.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatal("peer was left open", err)
	}
}

func TestPeerPolicy(t *testing.T) {
	topic := [20]byte{1}
	const peer = "127.0.0.1:1"
	deny := func(context.Context, string, string) (net.Conn, error) {
		t.Error("unexpected network operation")
		return nil, errors.New("unexpected")
	}
	for _, dial := range []transport.DialFunc{transport.MSE(deny, topic), transport.UTP(socket(t))} {
		for _, address := range []string{"example.invalid:80", "0.0.0.0:1", "224.0.0.1:1", "[::1]:0", "[::ffff:0.0.0.0]:1", "[::ffff:224.0.0.1]:1"} {
			if _, err := dial(t.Context(), "tcp", address); err != transport.ErrInvalid {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := dial(ctx, "tcp", peer); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	for _, dial := range []transport.DialFunc{transport.MSE(deny, [20]byte{}), transport.MSE(nil, topic), transport.UTP(nil)} {
		if _, err := dial(t.Context(), "tcp", peer); err != transport.ErrInvalid {
			t.Fatal(err)
		}
	}
	dial := transport.MSE(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("sensitive route details")
	}, topic)
	if _, err := dial(t.Context(), "tcp", peer); err != transport.ErrDial {
		t.Fatal("dial error leaked")
	}
	a, b := net.Pipe()
	b.Close()
	dial = transport.MSE(func(context.Context, string, string) (net.Conn, error) {
		return a, nil
	}, topic)
	if _, err := dial(t.Context(), "tcp", peer); err != transport.ErrHandshake {
		t.Fatal("handshake error leaked")
	}
}
