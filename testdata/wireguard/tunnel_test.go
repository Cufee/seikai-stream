//go:build seikai_native && cgo && unix

package tunnel_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"runtime"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream/native"
	"github.com/Cufee/seikai-stream/native/discovery"
	"github.com/Cufee/seikai-stream/native/tracker"
	"github.com/Cufee/seikai-stream/native/transport"
	utp "github.com/anacrolix/go-utp"
	"github.com/anacrolix/torrent/mse"
	"golang.zx2c4.com/wireguard/conn/bindtest"
	"golang.zx2c4.com/wireguard/device"
	"golang.zx2c4.com/wireguard/tun/netstack"
	gvsync "gvisor.dev/gvisor/pkg/sync"
)

// This test creates two ephemeral WireGuard devices with in-process packet
// transport. Neither the host routing table nor a VPN profile is involved.
func TestWireGuard(t *testing.T) {
	// Under -race the two gVisor TCP workers can occupy both Go
	// processors in Sleeper.nextWaker on arm64. Reserve scheduling
	// room for the socket relay and test driver in this fixture only.
	if prev := runtime.GOMAXPROCS(0); gvsync.RaceEnabled && prev < 4 {
		runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prev)
	}
	binds := bindtest.NewChannelBinds()
	var keys [2]*ecdh.PrivateKey
	for i := range keys {
		var err error
		keys[i], err = ecdh.X25519().GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
	}
	ips := [...]netip.Addr{netip.MustParseAddr("10.23.45.1"), netip.MustParseAddr("10.23.45.2")}
	var nets [2]*netstack.Net
	for i := range binds {
		// gVisor creates one TCP worker per logical processor. Keep the tiny
		// fixture to one per stack to avoid spinning idle workers on arm64
		// under -race, then restore full concurrency before any traffic.
		procs := runtime.GOMAXPROCS(1)
		tun, n, err := netstack.CreateNetTUN([]netip.Addr{ips[i]}, nil, 1420)
		runtime.GOMAXPROCS(procs)
		if err != nil {
			t.Fatal(err)
		}
		nets[i] = n
		dev := device.NewDevice(tun, binds[i], device.NewLogger(device.LogLevelSilent, ""))
		defer dev.Close()
		cfg := fmt.Sprintf("private_key=%x\npublic_key=%x\nallowed_ip=%s/32\nendpoint=127.0.0.1:%d\n", keys[i].Bytes(), keys[1-i].PublicKey().Bytes(), ips[1-i], i+1)
		if err := dev.IpcSet(cfg); err != nil {
			t.Fatal(err)
		}
		if err := dev.Up(); err != nil {
			t.Fatal(err)
		}
	}

	addr := netip.AddrPortFrom(ips[1], 6881)
	l, err := nets[1].ListenTCPAddrPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	endpoint := netip.AddrPortFrom(ips[1], 8080)
	web, err := nets[1].ListenTCPAddrPort(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer web.Close()
	udp, err := nets[1].ListenUDPAddrPort(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	// Both trackers advertise a disallowed endpoint first, then the seed.
	var peers []byte
	for _, p := range []netip.AddrPort{endpoint, addr} {
		peers = append(peers, p.Addr().AsSlice()...)
		peers = binary.BigEndian.AppendUint16(peers, p.Port())
	}
	data := make([]byte, 32768)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	meta := []byte("d4:infod6:lengthi32768e4:name5:t.mkv12:piece lengthi16384e6:pieces40:")
	for i := 0; i < 2; i++ {
		sum := sha1.Sum(data[i*16384 : (i+1)*16384])
		meta = append(meta, sum[:]...)
	}
	meta = append(meta, 'e', 'e')
	s, err := native.OpenTorrent(meta, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := s.AddPeer(addr); !errors.Is(err, native.ErrPolicy) {
		t.Fatal(err)
	}
	hash := sha1.Sum(meta[len("d4:info") : len(meta)-1])
	for i, scheme := range []string{"http", "udp4"} {
		announced := make(chan error, 1)
		go func() {
			if scheme == "http" {
				announced <- serveHTTP(web, hash, peers)
			} else {
				announced <- serveUDP(udp, hash, peers)
			}
		}()
		// On reconnect negotiate MSE over µTP on a WireGuard socket.
		// The tracker continues to use the netstack dialer directly.
		var incoming net.Listener = l
		var peerDial transport.DialFunc
		if i == 1 {
			listener := tunnelSocket(t, nets[1], addr)
			defer listener.Close()
			client := tunnelSocket(t, nets[0], netip.AddrPortFrom(ips[0], 6881))
			defer client.Close()
			incoming = listener
			peerDial = transport.MSE(transport.UTP(client), hash)
		}
		done := make(chan error, 1)
		go func() {
			c, err := incoming.Accept()
			if err != nil {
				done <- err
				return
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(5 * time.Second))
			var rw io.ReadWriter = c
			if peerDial != nil {
				rw, _, err = mse.ReceiveHandshake(ctx, c,
					func(f func([]byte) bool) { f(hash[:]) }, mse.DefaultCryptoSelector)
			}
			if err == nil {
				err = serve(rw, data)
			}
			done <- err
		}()
		offset := i * 16384
		src := discovery.Sources{
			Trackers: []string{scheme + "://" + endpoint.String()},
			Announce: tracker.Announce{Port: 6881, Downloaded: uint64(offset), Left: uint64(len(data) - offset)},
			Dial:     nets[0].DialContext,
			PeerDial: peerDial,
			Allow:    func(peer netip.AddrPort) bool { return peer == addr },
		}

		report, err := discovery.Connect(ctx, s, src)
		if err != nil || report != (discovery.Report{Rejected: 1, Attempted: 1, Attached: 1}) {
			t.Fatal(scheme, report, err)
		}
		select {
		case err := <-announced:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(scheme, "tracker did not finish")
		}
		r, err := s.Request(ctx, 0, int64(offset), 16384, native.Play, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil || !bytes.Equal(b, data[offset:offset+16384]) {
			select {
			case peerErr := <-done:
				t.Fatal(scheme, "payload", len(b), err, "peer", peerErr)
			default:
				t.Fatal(scheme, "payload", len(b), err)
			}
		}
		if err := s.Online(false); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("tunnel still connected")
		}
		if err := s.DialPeer(ctx, addr, nets[0].DialContext); !errors.Is(err, native.ErrOffline) {
			t.Fatal(err)
		}
		if _, err := discovery.Connect(ctx, s, src); !errors.Is(err, native.ErrOffline) {
			t.Fatal(err)
		}
		if err := s.Online(true); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := s.Stats()
	if err != nil || stats.VerifiedBytes != 32768 || stats.Peers != 0 {
		t.Fatal(stats, err)
	}
}

func serveHTTP(l net.Listener, hash [20]byte, peers []byte) error {
	c, err := l.Accept()
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	req, err := http.ReadRequest(bufio.NewReader(c))
	if err != nil {
		return err
	}
	defer req.Body.Close()
	q := req.URL.Query()
	if q.Get("info_hash") != string(hash[:]) || q.Get("compact") != "1" {
		return errors.New("unexpected HTTP announce")
	}
	body := fmt.Sprintf("d8:intervali60e5:peers%d:%se", len(peers), peers)
	_, err = fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	return err
}

// Respond to one BEP 15 connect and announce on the same virtual UDP socket.
func serveUDP(c net.PacketConn, hash [20]byte, peers []byte) error {
	c.SetDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 512)
	n, client, err := c.ReadFrom(buf)
	if err != nil {
		return err
	}
	be := binary.BigEndian
	if n != 16 || be.Uint64(buf) != 0x41727101980 || be.Uint32(buf[8:]) != 0 {
		return errors.New("unexpected UDP connect")
	}
	const id = 0x0123456789abcdef
	if _, err := c.WriteTo(be.AppendUint64(buf[8:16], id), client); err != nil {
		return err
	}
	n, from, err := c.ReadFrom(buf)
	if err != nil {
		return err
	}
	if from.String() != client.String() || n != 98 || be.Uint64(buf) != id ||
		be.Uint32(buf[8:]) != 1 || !bytes.Equal(buf[16:36], hash[:]) {
		return errors.New("unexpected UDP announce")
	}
	reply := make([]byte, 20)
	copy(reply, buf[8:16])
	be.PutUint32(reply[8:], 60)
	_, err = c.WriteTo(append(reply, peers...), from)
	return err
}

func tunnelSocket(t *testing.T, n *netstack.Net, addr netip.AddrPort) utp.Socket {
	t.Helper()
	pc, err := n.ListenUDPAddrPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	s, err := utp.PureGo.NewSocket(pc)
	if err != nil {
		pc.Close()
		t.Fatal(err)
	}
	return s
}

func serve(c io.ReadWriter, data []byte) error {
	var hs [68]byte
	if _, err := io.ReadFull(c, hs[:]); err != nil {
		return err
	}
	clear(hs[20:28])
	clear(hs[48:])
	if _, err := c.Write(append(hs[:], 0, 0, 0, 2, 5, 192, 0, 0, 0, 1, 1)); err != nil {
		return err
	}
	var req [22]byte
	if _, err := io.ReadFull(c, req[:]); err != nil {
		return err
	}
	if req[4] != 2 || req[9] != 6 || binary.BigEndian.Uint32(req[18:]) != 16384 {
		return errors.New("unexpected request")
	}
	i := binary.BigEndian.Uint32(req[10:14])
	if i > 1 {
		return errors.New("invalid piece")
	}
	out := make([]byte, 13+16384)
	binary.BigEndian.PutUint32(out, 9+16384)
	out[4] = 7
	binary.BigEndian.PutUint32(out[5:], i)
	copy(out[13:], data[i*16384:(i+1)*16384])
	if _, err := c.Write(out); err != nil {
		return err
	}
	_, err := io.Copy(io.Discard, c)
	return err
}
