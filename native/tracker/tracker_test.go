package tracker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

var sample = Announce{
	InfoHash: [20]byte{0xff, ' ', '+', '&'}, PeerID: [20]byte{'?', '/', 0xee},
	Port: 65535, Downloaded: 9, Left: 1 << 33, Uploaded: 7,
}

const (
	tokenPath = "/a%2fb?k=x+y&k=%2F"
	ip4       = "\xc0\x00\x02\x01\x1a\xe1"
	ip6       = "\x20\x01\x0d\xb8" + "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x1a\xe1"
)

type connected struct {
	net.Conn
	remote net.Addr
}

func (c connected) RemoteAddr() net.Addr { return c.remote }

// Each pipe write corresponds to one read for the small datagrams in these tests.
func pipeDial(t *testing.T, network, host, ip string, serve func(net.Conn)) DialFunc {
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer server.Close()
		serve(server)
	}()
	t.Cleanup(func() {
		client.Close()
		<-done
	})
	var count atomic.Int32
	return func(ctx context.Context, n, addr string) (net.Conn, error) {
		if n != network || addr != host || count.Add(1) != 1 {
			t.Errorf("unexpected dial %s %s", n, addr)
			return nil, errors.New("unexpected dial")
		}
		if d, ok := ctx.Deadline(); !ok || time.Until(d) > 15*time.Second {
			t.Error("unbounded dial")
		}
		return connected{client, &net.UDPAddr{IP: net.ParseIP(ip), Port: 80}}, nil
	}
}

func TestHTTP(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://proxy.invalid:9000")
	for _, tc := range []struct{ name, status, body string }{
		{"compact", "200 OK", "d5:peers6:" + ip4 + "6:peers618:" + ip6 + "e"},
		{"redirect", "302 Found", "d5:peers0:e"},
		{"rejected", "200 OK", "d14:failure reason6:secret5:peers0:e"},
		{"partial", "200 OK", "d5:peers1:xe"},
		{"trailing", "200 OK", "d5:peers0:ee"},
		{"oversized", "200 OK", strings.Repeat("x", maxResponse+1)},
		{"large-length", "200 OK", "d5:peers999999999:e"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dial := pipeDial(t, "tcp", "tracker.invalid:80", "192.0.2.2", func(c net.Conn) {
				req, err := http.ReadRequest(bufio.NewReader(c))
				if err != nil {
					t.Error(err)
					return
				}
				q := req.URL.Query()
				if !strings.HasPrefix(req.RequestURI, tokenPath+"&") || q.Get("compact") != "1" ||
					q.Get("info_hash") != string(sample.InfoHash[:]) || q.Get("peer_id") != string(sample.PeerID[:]) ||
					q.Get("port") != "65535" || q.Get("downloaded") != "9" || q.Get("left") != "8589934592" || q.Get("uploaded") != "7" {
					t.Error("incorrect announce")
				}
				fmt.Fprintf(c, "HTTP/1.1 %s\r\nLocation: http://other.invalid\r\nContent-Length: %d\r\n\r\n%s", tc.status, len(tc.body), tc.body)
			})
			got, err := Lookup(t.Context(), dial, "http://tracker.invalid"+tokenPath, sample)
			if tc.name == "compact" {
				want := []netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:6881"), netip.MustParseAddrPort("[2001:db8::1]:6881")}
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("got %v %v", got, err)
				}
			} else if err == nil || got != nil || strings.Contains(err.Error(), "secret") {
				t.Fatalf("got %v %v", got, err)
			}
		})
	}
}

func TestUDP(t *testing.T) {
	path := tokenPath + strings.Repeat("q", 250)
	for _, tc := range []struct{ name, network, remote, data, want string }{
		{"v4", "udp", "192.0.2.2", ip4, "192.0.2.1:6881"},
		{"v6", "udp", "2001:db8::2", ip6, "[2001:db8::1]:6881"},
		{"udp4", "udp4", "192.0.2.2", ip4, "192.0.2.1:6881"},
		{"udp6", "udp6", "2001:db8::2", ip6, "[2001:db8::1]:6881"},
		{"connect-id", "udp", "192.0.2.2", ip4, ""},
		{"announce-id", "udp", "192.0.2.2", ip4, ""},
		{"action", "udp", "192.0.2.2", ip4, ""},
		{"partial", "udp", "2001:db8::2", ip4, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dial := pipeDial(t, tc.network, "tracker.invalid:80", tc.remote, func(c net.Conn) {
				buf := make([]byte, 512)
				be := binary.BigEndian
				n, err := c.Read(buf)
				if err != nil || n != 16 || be.Uint64(buf) != 0x41727101980 || be.Uint32(buf[8:]) != 0 {
					t.Error("invalid connect")
					return
				}
				reply := append(buf[8:16:16], "abcdefgh"...)
				if tc.name == "connect-id" {
					reply[7] ^= 1
					c.Write(reply)
					return
				}
				c.Write(reply)
				n, err = c.Read(buf)
				options := append([]byte{2, 255}, path[:255]...)
				options = append(options, 2, byte(len(path)-255))
				options = append(options, path[255:]...)
				if err != nil || n < 98 || string(buf[:8]) != "abcdefgh" || be.Uint32(buf[8:]) != 1 ||
					!bytes.Equal(buf[16:36], sample.InfoHash[:]) || !bytes.Equal(buf[36:56], sample.PeerID[:]) ||
					be.Uint64(buf[56:]) != sample.Downloaded || be.Uint64(buf[64:]) != sample.Left ||
					be.Uint64(buf[72:]) != sample.Uploaded || be.Uint64(buf[80:]) != 0 ||
					be.Uint16(buf[96:]) != sample.Port || !bytes.Equal(buf[98:n], options) {
					t.Error("invalid announce")
					return
				}
				reply = make([]byte, 20)
				copy(reply, buf[8:16])
				if tc.name == "announce-id" {
					reply[7] ^= 1
				} else if tc.name == "action" {
					reply[3] = 3
				}
				c.Write(append(reply, tc.data...))
			})
			got, err := Lookup(t.Context(), dial, tc.network+"://tracker.invalid:80"+path, sample)
			if tc.want == "" {
				if err == nil || got != nil {
					t.Fatalf("got %v %v", got, err)
				}
			} else if err != nil || len(got) != 1 || got[0].String() != tc.want {
				t.Fatalf("got %v %v", got, err)
			}
		})
	}
}

func TestUDPFamilyMismatch(t *testing.T) {
	for network, remote := range map[string]string{"udp4": "2001:db8::2", "udp6": "192.0.2.2"} {
		t.Run(network, func(t *testing.T) {
			dial := pipeDial(t, network, "tracker.invalid:80", remote, func(c net.Conn) {
				if n, _ := c.Read(make([]byte, 16)); n != 0 {
					t.Error("sent packet on wrong address family")
				}
			})
			if _, err := Lookup(t.Context(), dial, network+"://tracker.invalid:80", sample); err == nil {
				t.Error("accepted wrong address family")
			}
		})
	}
}

func TestRouting(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://proxy.invalid:9000")
	blocked := errors.New("blocked")
	var calls atomic.Int32
	dial := func(ctx context.Context, n, addr string) (net.Conn, error) {
		calls.Add(1)
		if n != "tcp" || addr != "tracker.invalid:443" {
			t.Errorf("unexpected dial %s %s", n, addr)
		}
		return nil, blocked
	}
	const target = "https://tracker.invalid/secret"
	if _, err := Lookup(t.Context(), nil, target, sample); err == nil {
		t.Fatal("nil dialer")
	}
	for _, raw := range []string{"udp://tracker.invalid", "udp4://tracker.invalid", "udp6://tracker.invalid", "udp://tracker.invalid:0", "http://:80", "https://secret@tracker.invalid", "file:///secret"} {
		if _, err := Lookup(t.Context(), dial, raw, sample); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("invalid target returned %v", err)
		}
	}
	if _, err := Lookup(t.Context(), dial, target, sample); !errors.Is(err, blocked) || calls.Load() != 1 {
		t.Fatalf("got %v after %d dials", err, calls.Load())
	}
}

func TestHTTPWaitsForCanceledDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var finished atomic.Bool
		dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
			cancel()
			<-ctx.Done()
			time.Sleep(time.Second) // Simulate dialer cleanup on the test clock.
			finished.Store(true)
			return nil, ctx.Err()
		}
		_, err := Lookup(ctx, dial, "https://tracker.invalid", sample)
		if !errors.Is(err, context.Canceled) || !finished.Load() {
			t.Fatalf("lookup returned before dialer cleanup or with incorrect error: %v", err)
		}
	})
}

func TestRouteErrorsOmitSecrets(t *testing.T) {
	for _, scheme := range []string{"http", "https", "udp"} {
		t.Run(scheme, func(t *testing.T) {
			blocked := errors.New("sensitive dialer details")
			dial := func(context.Context, string, string) (net.Conn, error) { return nil, blocked }
			_, err := Lookup(t.Context(), dial, scheme+"://sensitive.invalid:80/sensitive", sample)
			if !errors.Is(err, blocked) {
				t.Fatal("lost wire error cause")
			}
			var buf bytes.Buffer
			fmt.Fprintf(&buf, "%v %+v %#v ", err, err, err)
			slog.New(slog.NewTextHandler(&buf, nil)).Info("lookup", "err", err)
			slog.New(slog.NewJSONHandler(&buf, nil)).Info("lookup", "err", err)
			if strings.Contains(buf.String(), "sensitive") {
				t.Fatal("route details in log")
			}
		})
	}
}

type slowClose struct {
	net.Conn
	finished atomic.Bool
}

func (c *slowClose) Close() error {
	time.Sleep(time.Second) // synctest clock
	err := c.Conn.Close()
	c.finished.Store(true)
	return err
}

func TestHTTPSWaitsForSocketClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		local, peer := net.Pipe()
		defer peer.Close()
		conn := &slowClose{Conn: local}
		dial := func(context.Context, string, string) (net.Conn, error) { return conn, nil }
		go func() {
			// Interrupt a TLS handshake in http.Transport's detached dial.
			peer.Read(make([]byte, 1))
			cancel()
		}()
		_, err := Lookup(ctx, dial, "https://tracker.invalid", sample)
		if !errors.Is(err, context.Canceled) || !conn.finished.Load() {
			t.Fatalf("lookup outlived its route, finished=%v err=%v", conn.finished.Load(), err)
		}
	})
}

func TestCancellation(t *testing.T) {
	for scheme, network := range map[string]string{"http": "tcp", "https": "tcp", "udp": "udp"} {
		t.Run(scheme, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			closed := make(chan struct{})
			dial := pipeDial(t, network, "tracker.invalid:80", "192.0.2.2", func(c net.Conn) {
				c.Read(make([]byte, 2048))
				cancel()
				io.Copy(io.Discard, c)
				close(closed)
			})
			if _, err := Lookup(ctx, dial, scheme+"://tracker.invalid:80", sample); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("socket remained open")
			}
		})
	}
}
