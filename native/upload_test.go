//go:build cgo && seikai_native

package native

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

const uploadBlock = 16 << 10

func uploadFrame(id byte, body []byte) []byte {
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(body)+1))
	return append(append(frame, id), body...)
}

func uploadRequest() []byte {
	// Piece zero, offset zero, one complete block.
	return uploadFrame(6, binary.BigEndian.AppendUint32(make([]byte, 8), uploadBlock))
}

func writeUploadPeer(t *testing.T, c net.Conn, frame []byte) {
	t.Helper()
	if _, err := c.Write(frame); err != nil {
		t.Fatal(err)
	}
}

func readUploadFrame(t *testing.T, c net.Conn) []byte {
	t.Helper()
	var n uint32
	if err := binary.Read(c, binary.BigEndian, &n); err != nil {
		t.Fatal(err)
	}
	if n == 0 || n > uploadBlock+9 {
		t.Fatalf("invalid frame size %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(c, body); err != nil {
		t.Fatal(err)
	}
	return body
}

// Both the seed and the downloader accept an outbound connection from the
// native worker. No extension bits are set in the remote handshake.
func uploadPeer(t *testing.T, s *Swarm, seed bool, first []byte) net.Conn {
	t.Helper()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	deadline := time.Now().Add(5 * time.Second)
	if err := l.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := s.AddPeer(l.Addr().(*net.TCPAddr).AddrPort()); err != nil {
		t.Fatal(err)
	}
	c, err := l.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	hello := make([]byte, 68)
	if _, err := io.ReadFull(c, hello); err != nil {
		t.Fatal(err)
	}
	if got := readUploadFrame(t, c); !bytes.Equal(got, first) {
		t.Fatalf("first message %x, want %x", got, first)
	}
	clear(hello[20:28])
	clear(hello[48:])
	if seed {
		hello[48] = 1
		hello = append(hello, uploadFrame(5, []byte{0x80})...)
		hello = append(hello, uploadFrame(1, nil)...)
	} else {
		hello[48] = 2
		hello = append(hello, uploadFrame(5, []byte{0})...)
	}
	writeUploadPeer(t, c, hello)
	return c
}

func cachedUploadSwarm(t *testing.T, data []byte, budget *UploadBudget) *Swarm {
	t.Helper()
	sum := sha1.Sum(data)
	torrent := fmt.Appendf(nil, "d4:infod6:lengthi%de4:name1:x12:piece lengthi%de6:pieces20:%see", len(data), uploadBlock, sum[:])
	s, err := OpenTorrent(torrent, Config{Policy: Direct, CacheBytes: 4 * uploadBlock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.SetPeerLimit(2); err != nil {
		t.Fatal(err)
	}
	if budget != nil {
		if err := s.SetUploadBudget(budget); err != nil {
			t.Fatal(err)
		}
	}
	r, err := s.Request(t.Context(), 0, 0, int64(len(data)), Play, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	seed := uploadPeer(t, s, true, []byte{2})
	if !bytes.Equal(readUploadFrame(t, seed), uploadRequest()[4:]) {
		t.Fatal("seed expected one block request")
	}
	writeUploadPeer(t, seed, uploadFrame(7, append(make([]byte, 8), data...)))
	got := make([]byte, len(data))
	if _, err := io.ReadFull(r, got); err != nil || !bytes.Equal(got, data) {
		t.Fatal("failed to cache verified piece", err)
	}
	return s
}

func readyUploadPeer(t *testing.T, s *Swarm) net.Conn {
	t.Helper()
	// The whole torrent is cached. The first message must be a bitfield.
	c := uploadPeer(t, s, false, []byte{5, 0x80})
	writeUploadPeer(t, c, uploadFrame(2, nil))
	if !bytes.Equal(readUploadFrame(t, c), []byte{1}) {
		t.Fatal("expected unchoke")
	}
	return c
}

func checkUploaded(t *testing.T, s *Swarm, want uint64) {
	t.Helper()
	// A TCP read may finish just before the worker publishes its counters.
	deadline := time.Now().Add(2 * time.Second)
	for {
		n, err := s.Uploaded()
		if err != nil || n > want || time.Now().After(deadline) {
			t.Fatalf("uploaded %d, want %d, err %v", n, want, err)
		}
		if n == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSharedUploadBudget(t *testing.T) {
	budget, err := NewUploadBudget(uploadBlock, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()
	var swarms [2]*Swarm
	var peers [2]net.Conn
	var data [2][]byte
	for i := range swarms {
		data[i] = bytes.Repeat([]byte{byte(i + 1)}, uploadBlock)
		swarms[i] = cachedUploadSwarm(t, data[i], budget)
		peers[i] = readyUploadPeer(t, swarms[i])
	}
	if n, err := budget.Used(); err != nil || n != 0 {
		t.Fatal("unchoking consumed the budget", n, err)
	}
	// Both independent workers can service this request, but only one
	// payload fits. The winner is intentionally unspecified.
	for _, c := range peers {
		writeUploadPeer(t, c, uploadRequest())
	}
	var total int
	for i, c := range peers {
		reply := readUploadFrame(t, c)
		switch {
		case bytes.Equal(reply, []byte{0}):
			checkUploaded(t, swarms[i], 0)
		case bytes.Equal(reply, uploadFrame(7, append(make([]byte, 8), data[i]...))[4:]):
			checkUploaded(t, swarms[i], uploadBlock)
			total += len(reply) - 9
		default:
			t.Fatalf("unexpected upload response %d (%d bytes)", reply[0], len(reply))
		}
	}
	if used, err := budget.Used(); err != nil || used != uploadBlock || total != uploadBlock {
		t.Fatalf("shared cap %d, committed %d, delivered %d, err %v", uploadBlock, used, total, err)
	}
}

func TestUploadCancellationRateAndPieceBounds(t *testing.T) {
	budget, err := NewUploadBudget(3*uploadBlock, 2*uploadBlock)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()
	data := bytes.Repeat([]byte{0x17}, uploadBlock)
	s := cachedUploadSwarm(t, data, budget)
	c := readyUploadPeer(t, s)
	payload := uploadFrame(7, append(make([]byte, 8), data...))[4:]
	start := time.Now()
	writeUploadPeer(t, c, uploadRequest())
	if !bytes.Equal(readUploadFrame(t, c), payload) {
		t.Fatal("missing initial block")
	}
	// An outstanding block can be canceled before the bucket refills.
	cancel := uploadRequest()
	cancel[4] = 8
	writeUploadPeer(t, c, append(uploadRequest(), cancel...))
	if err := c.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Read(make([]byte, 1)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("premature payload", n, err)
	}
	if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	writeUploadPeer(t, c, uploadRequest())
	if !bytes.Equal(readUploadFrame(t, c), payload) || time.Since(start) < 450*time.Millisecond {
		t.Fatal("shared rate limit bypassed or block missing")
	}
	// Begin=1 plus a full block overruns this one-piece file.
	bad := uploadRequest()
	bad[12] = 1
	writeUploadPeer(t, c, bad)
	if !bytes.Equal(readUploadFrame(t, c), []byte{0}) {
		t.Fatal("invalid range was not choked")
	}
	checkUploaded(t, s, 2*uploadBlock)
	if n, err := budget.Used(); err != nil || n != 2*uploadBlock {
		t.Fatal("canceled or invalid request consumed quota", n, err)
	}
}

func TestUploadRotatesBetweenInterestedPeers(t *testing.T) {
	// One initial burst and one refill. Both peers will be queued by
	// the time the second block is available.
	budget, err := NewUploadBudget(2*uploadBlock, 2*uploadBlock)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()
	data := bytes.Repeat([]byte{0x42}, uploadBlock)
	s := cachedUploadSwarm(t, data, budget)
	if err := s.SetPeerLimit(3); err != nil {
		t.Fatal(err)
	}
	first := readyUploadPeer(t, s)
	second := readyUploadPeer(t, s)
	payload := uploadFrame(7, append(make([]byte, 8), data...))[4:]
	writeUploadPeer(t, first, uploadRequest())
	if !bytes.Equal(readUploadFrame(t, first), payload) {
		t.Fatal("missing initial grant")
	}
	writeUploadPeer(t, first, uploadRequest())
	writeUploadPeer(t, second, uploadRequest())
	if !bytes.Equal(readUploadFrame(t, second), payload) {
		t.Fatal("first peer consumed both grants")
	}
	if !bytes.Equal(readUploadFrame(t, first), []byte{0}) {
		t.Fatal("did not choke the first peer on exhaustion")
	}
	checkUploaded(t, s, 2*uploadBlock)
}

func TestUploadOptInAndBudgetLifetime(t *testing.T) {
	data := bytes.Repeat([]byte{0xab}, uploadBlock)
	s := cachedUploadSwarm(t, data, nil)
	peer := uploadPeer(t, s, false, []byte{2})
	writeUploadPeer(t, peer, append(uploadFrame(2, nil), uploadRequest()...))
	if err := peer.SetReadDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, err := peer.Read(make([]byte, 1)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("default-off peer received a message or disconnected, %d bytes, err %v", n, err)
	}
	checkUploaded(t, s, 0)
	budget, err := NewUploadBudget(uploadBlock, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()
	if err := s.SetUploadBudget(budget); err == nil {
		t.Fatal("changed upload policy on a live route")
	}
	if err := s.Online(false); err != nil {
		t.Fatal(err)
	}
	if err := s.SetUploadBudget(budget); err != nil {
		t.Fatal(err)
	}
	if err := budget.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := budget.Used(); err == nil {
		t.Fatal("closed upload handle still accessible")
	}
	if err := s.Online(true); err != nil {
		t.Fatal(err)
	}
	peer = readyUploadPeer(t, s)
	writeUploadPeer(t, peer, uploadRequest())
	if !bytes.Equal(readUploadFrame(t, peer), uploadFrame(7, append(make([]byte, 8), data...))[4:]) {
		t.Fatal("swarm lost its budget or verified data when the budget handle closed")
	}
	checkUploaded(t, s, uploadBlock)
}
