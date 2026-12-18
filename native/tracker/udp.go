package tracker

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"net/url"

	"github.com/Cufee/seikai-stream/native/internal/routeerr"
)

// BEP 15 uses the same request layout for both IP families.
func lookupUDP(ctx context.Context, dial DialFunc, u *url.URL, a Announce) ([]netip.AddrPort, error) {
	conn, err := dial(ctx, u.Scheme, u.Host)
	if err != nil {
		return nil, routeerr.Wrap("tracker UDP dial", err)
	}
	if conn == nil {
		return nil, errResponse
	}
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		conn.Close()
		close(closed)
	})
	defer func() {
		if stop() {
			conn.Close()
		} else {
			<-closed
		}
	}()
	addr := conn.RemoteAddr()
	if addr == nil {
		return nil, errors.New("tracker: UDP socket is not connected")
	}
	remote, err := netip.ParseAddrPort(addr.String())
	if err != nil {
		return nil, errors.New("tracker: unknown UDP address family")
	}
	ip := remote.Addr().Unmap()
	if (u.Scheme == "udp4" && !ip.Is4()) || (u.Scheme == "udp6" && !ip.Is6()) {
		return nil, errors.New("tracker: unexpected UDP address family")
	}
	ipLen := ip.BitLen() / 8
	order := binary.BigEndian
	connect := make([]byte, 16)
	order.PutUint64(connect, 0x41727101980)
	reply, err := exchange(conn, connect, 16)
	if err != nil {
		return nil, err
	}

	req := make([]byte, 98)
	copy(req[:8], reply[8:16])
	order.PutUint32(req[8:], 1)
	copy(req[16:], a.InfoHash[:])
	copy(req[36:], a.PeerID[:])
	order.PutUint64(req[56:], a.Downloaded)
	order.PutUint64(req[64:], a.Left)
	order.PutUint64(req[72:], a.Uploaded)
	rand.Read(req[88:92]) // key
	order.PutUint32(req[92:], 50)
	order.PutUint16(req[96:], a.Port)

	// BEP 41 carries the escaped path and query in URLData options.
	path := u.EscapedPath()
	if u.ForceQuery || u.RawQuery != "" {
		path += "?" + u.RawQuery
	}
	for len(path) > 0 {
		n := min(len(path), 255)
		req = append(req, 2, byte(n))
		req = append(req, path[:n]...)
		path = path[n:]
	}
	reply, err = exchange(conn, req, 20)
	if err != nil {
		return nil, err
	}
	return compact(nil, reply[20:], ipLen)
}

func exchange(conn net.Conn, req []byte, minLen int) ([]byte, error) {
	rand.Read(req[12:16]) // transaction ID
	if n, err := conn.Write(req); err != nil {
		return nil, routeerr.Wrap("tracker UDP write", err)
	} else if n != len(req) {
		return nil, io.ErrShortWrite
	}
	buf := make([]byte, maxResponse)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, routeerr.Wrap("tracker UDP read", err)
	}
	if n < minLen || !bytes.Equal(buf[:8], req[8:16]) {
		return nil, errResponse
	}
	return buf[:n], nil
}
