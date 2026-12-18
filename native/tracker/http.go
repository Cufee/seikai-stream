package tracker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/Cufee/seikai-stream/native/internal/routeerr"
	"github.com/anacrolix/torrent/bencode"
)

// The transport and route cancellation can both close a connection during
// a detached TLS handshake. Join the same close on either path.
type httpConn struct {
	net.Conn
	close func() error
}

func (c *httpConn) Close() error { return c.close() }

func lookupHTTP(ctx context.Context, dial DialFunc, u *url.URL, a Announce) ([]netip.AddrPort, error) {
	params := url.Values{
		"info_hash":  {string(a.InfoHash[:])},
		"peer_id":    {string(a.PeerID[:])},
		"port":       {strconv.Itoa(int(a.Port))},
		"downloaded": {strconv.FormatUint(a.Downloaded, 10)},
		"left":       {strconv.FormatUint(a.Left, 10)},
		"uploaded":   {strconv.FormatUint(a.Uploaded, 10)},
		"compact":    {"1"},
	}
	// Preserve any signed query and escape binary spaces as %20.
	if u.RawQuery != "" {
		u.RawQuery += "&"
	}
	u.RawQuery += strings.ReplaceAll(params.Encode(), "+", "%20")
	// Transport may detach a dial from the request. Reclaim the single dial
	// permit on exit so even a late callback can't outlive this lookup.
	ctx, cancel := context.WithCancel(ctx)
	permit := make(chan struct{}, 1)
	permit <- struct{}{}
	var closing sync.WaitGroup
	defer func() {
		cancel()
		<-permit
		closing.Wait()
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("tracker: invalid request")
	}
	// RoundTrip does not follow redirects. A fresh transport has no proxy.
	tr := &http.Transport{
		DialContext: func(_ context.Context, network, address string) (net.Conn, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-permit:
				defer func() { permit <- struct{}{} }()
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			conn, err := dial(ctx, network, address)
			if err != nil {
				return nil, err
			}
			if conn == nil {
				return nil, errResponse
			}
			c := &httpConn{conn, sync.OnceValue(conn.Close)}
			closing.Add(1)
			context.AfterFunc(ctx, func() {
				defer closing.Done()
				c.Close()
			})
			return c, nil
		},
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 16 << 10,
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return nil, routeerr.Wrap("tracker HTTP request", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("tracker: unsuccessful HTTP status")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil || len(body) > maxResponse {
		return nil, errResponse
	}
	var result struct {
		Failure *string `bencode:"failure reason"`
		Peers   *string `bencode:"peers"`
		Peers6  *string `bencode:"peers6"`
	}
	d := bencode.NewDecoder(bytes.NewReader(body))
	d.MaxStrLen = maxResponse
	d.MaxDepth = 8
	if d.Decode(&result) != nil || d.ReadEOF() != nil {
		return nil, errResponse
	}
	if result.Failure != nil {
		return nil, errors.New("tracker: announce rejected")
	}
	if result.Peers == nil && result.Peers6 == nil {
		return nil, errResponse
	}
	var peers []netip.AddrPort
	if result.Peers != nil {
		peers, err = compact(nil, []byte(*result.Peers), 4)
		if err != nil {
			return nil, err
		}
	}
	if result.Peers6 != nil {
		return compact(peers, []byte(*result.Peers6), 16)
	}
	return peers, nil
}
