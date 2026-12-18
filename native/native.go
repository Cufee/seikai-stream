//go:build cgo && seikai_native

// Package native provides verified torrent reads with a bounded memory cache.
// Build with cgo and the seikai_native tag. Use seikai_external as well
// when linking a separately installed libseikai_stream.
// The core only connects to caller-supplied peers and performs no DNS lookups.
package native

/*
#cgo CFLAGS: -I${SRCDIR}/include
#cgo !seikai_external,darwin,arm64 LDFLAGS: -L${SRCDIR}/target/go/darwin_arm64
#cgo !seikai_external,darwin,amd64 LDFLAGS: -L${SRCDIR}/target/go/darwin_amd64
#cgo !seikai_external,linux,arm64 LDFLAGS: -L${SRCDIR}/target/go/linux_arm64
#cgo !seikai_external,linux,amd64 LDFLAGS: -L${SRCDIR}/target/go/linux_amd64
#cgo LDFLAGS: -lseikai_stream
#cgo linux LDFLAGS: -ldl -lm -lpthread
#include <stdlib.h>
#include "seikai_stream.h"
*/
import "C"

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

type Policy int32

const (
	Direct       Policy = C.SK_DIRECT
	AttachedOnly Policy = C.SK_ATTACHED_ONLY
)

type Priority int32

const (
	Play Priority = C.SK_PLAY
	Warm Priority = C.SK_WARM
	Idle Priority = C.SK_IDLE
)

type Config struct {
	Policy     Policy
	CacheBytes int // includes incomplete media, zero for 48 MiB
}

var (
	ErrInvalid = errors.New("invalid torrent, file or range")
	ErrOffline = errors.New("network suspended")
	ErrPolicy  = errors.New("direct connections disabled")
	ErrBusy    = errors.New("swarm at capacity")
	ErrIO      = errors.New("native I/O error")
)

func check(n C.int32_t) error {
	switch n {
	case C.SK_INVALID:
		return ErrInvalid
	case C.SK_CLOSED:
		return io.ErrClosedPipe
	case C.SK_TIMEOUT:
		return context.DeadlineExceeded
	case C.SK_OFFLINE:
		return ErrOffline
	case C.SK_POLICY:
		return ErrPolicy
	case C.SK_BUSY:
		return ErrBusy
	}
	if n < 0 {
		return ErrIO
	}
	return nil
}

func ptr(b []byte) *C.uint8_t { return (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(b))) }

// MagnetHash extracts a v1 topic without accepting tracker, web seed or
// peer hints as permission to contact any endpoint.
func MagnetHash(magnet string) (out [20]byte, err error) {
	if len(magnet) > 64<<10 {
		return out, ErrInvalid
	}
	raw := []byte(magnet)
	err = check(C.sk_magnet_hash(ptr(raw), C.size_t(len(raw)), ptr(out[:])))
	return
}

// MagnetHybridHash reads the optional SHA-256 topic of a v1 magnet. An
// absent, malformed or conflicting btmh returns ok=false. Use a digest with
// OpenHybrid or OpenHybridHash only if the link came from a trusted source.
func MagnetHybridHash(magnet string) (out [32]byte, ok bool, err error) {
	if len(magnet) > 64<<10 {
		return out, false, ErrInvalid
	}
	raw := []byte(magnet)
	n := C.sk_magnet_hybrid_hash(ptr(raw), C.size_t(len(raw)), ptr(out[:]))
	return out, n == 1, check(n)
}

// TrackerTiers reads BEP 12 tiers from a .torrent, or ordered tr values
// from a UTF-8 magnet. It performs no discovery. Validate each hint using
// the host's policy before use. URLs may contain credentials.
func TrackerTiers(source []byte) ([][]string, error) {
	buf := make([]byte, 64<<10)
	n := C.sk_tracker_hints(ptr(source), C.size_t(len(source)), ptr(buf), C.size_t(len(buf)))
	if n <= 0 {
		return nil, check(n)
	}
	if int(n) > len(buf) {
		return nil, ErrIO
	}
	var tiers [][]string
	for tier := range strings.SplitSeq(string(buf[:n]), "\n\n") {
		tiers = append(tiers, strings.Split(tier, "\n"))
	}
	return tiers, nil
}

// Magnet preserves provider hints for the caller's own selection and
// discovery policies. A link can contain tracker credentials.
type Magnet struct {
	Hash  [20]byte
	hints url.Values
}

func (Magnet) String() string         { return "magnet:[redacted]" }
func (Magnet) GoString() string       { return "magnet:[redacted]" }
func (m Magnet) LogValue() slog.Value { return slog.StringValue(m.String()) }

// Hints returns untrusted query values in input order, including extension
// keys. Parsing tr or x.pe never opens a connection.
func (m Magnet) Hints(key string) []string {
	return append([]string(nil), m.hints[strings.ToLower(key)]...)
}

func ParseMagnet(raw string) (Magnet, error) {
	hash, err := MagnetHash(raw)
	if err != nil {
		return Magnet{}, err
	}
	m := Magnet{Hash: hash, hints: make(url.Values)}
	uri, _, _ := strings.Cut(raw, "#")
	_, query, _ := strings.Cut(uri, "?")
	// The core has already checked size, count, UTF-8 and percent escapes.
	for pair := range strings.SplitSeq(query, "&") {
		rawKey, rawValue, _ := strings.Cut(pair, "=")
		key, _ := url.QueryUnescape(rawKey)
		if key == "" || strings.EqualFold(key, "xt") {
			continue
		}
		value, _ := url.QueryUnescape(rawValue)
		m.hints.Add(strings.ToLower(key), value)
	}
	return m, nil
}

// Swarm owns a peer pool and cache. Close it when its last playback ends.
type Swarm struct {
	mu        sync.RWMutex
	p         *C.sk_swarm
	topic     [20]byte
	v2Topic   [20]byte
	lifecycle sync.Mutex
	routeMu   sync.Mutex
	route     *route
	pages     atomic.Pointer[pageSource]
}

// A debug dump would read live connection state and the raw infohash.
// Log a Stats snapshot or Event for diagnostics instead.
func (*Swarm) String() string         { return "native.Swarm[redacted]" }
func (s *Swarm) GoString() string     { return s.String() }
func (s *Swarm) LogValue() slog.Value { return slog.StringValue(s.String()) }

// A route owns outstanding host dials as well as any userspace relays.
// Retire the entire generation before allowing a new route to take over.
type route struct {
	ctx    context.Context
	cancel context.CancelFunc
	active sync.WaitGroup
}

func newRoute() *route {
	ctx, cancel := context.WithCancel(context.Background())
	return &route{ctx: ctx, cancel: cancel}
}

// Hold lifecycle through the returned join function. Cancel host operations
// immediately, then shut the native sockets before waiting for slow dials.
func (s *Swarm) retireRoute() func() {
	s.routeMu.Lock()
	defer s.routeMu.Unlock()
	if s.route != nil {
		s.route.cancel()
		wait := s.route.active.Wait
		s.route = nil
		return wait
	}
	return func() {}
}

// WithRoute binds host-owned discovery to the current network. Online(false)
// and Close cancel the context, then wait for run to finish. Run may call
// DialPeer but must honor cancellation and never call Online or Close.
func (s *Swarm) WithRoute(ctx context.Context, run func(context.Context) error) error {
	if run == nil {
		return ErrInvalid
	}
	return s.withRoute(ctx, func(ctx context.Context, _ *route) error { return run(ctx) })
}

func (s *Swarm) withRoute(ctx context.Context, run func(context.Context, *route) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := s.holdRoute()
	if r == nil {
		return ErrOffline
	}
	defer r.active.Done()
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(r.ctx, cancel)
	defer stop()
	if r.ctx.Err() != nil {
		return ErrOffline
	}
	return run(wait, r)
}

func (s *Swarm) holdRoute() *route {
	s.routeMu.Lock()
	defer s.routeMu.Unlock()
	if s.route != nil {
		s.route.active.Add(1)
	}
	return s.route
}

func OpenTorrent(torrent []byte, cfg Config) (*Swarm, error) {
	return open(torrent, nil, cfg)
}

// OpenHybrid opts in to v2 verification for a full hybrid .torrent with
// piece layers. The caller supplies the trusted SHA-256 of the exact info
// dictionary. Discovery defaults to the v1 hash. V2 peers can prove
// individual blocks. Other peers supply complete pieces verified against
// the same v2 tree. Allow at least one piece of cache for this fallback.
// Use OpenTorrent for ordinary v1 verification.
func OpenHybrid(data []byte, infoSHA256 [32]byte, cfg Config) (*Swarm, error) {
	var p *C.sk_swarm
	if err := check(C.sk_open_hybrid(ptr(data), C.size_t(len(data)), ptr(infoSHA256[:]), C.size_t(cfg.CacheBytes), C.int32_t(cfg.Policy), &p)); err != nil {
		return nil, err
	}
	return &Swarm{p: p, v2Topic: [20]byte(infoSHA256[:20]), route: newRoute()}, nil
}

// OpenHybridHash starts a hybrid magnet with both trusted topics. The
// caller can race BEP 9 against ProvideMetadata with cached info or a full
// .torrent. Multi-piece files require a v2 peer for piece-layer proofs
// until a full .torrent arrives. Every media read is verified with SHA-256.
func OpenHybridHash(hash [20]byte, infoSHA256 [32]byte, cfg Config) (*Swarm, error) {
	var p *C.sk_swarm
	if err := check(C.sk_open_hybrid_hash(ptr(hash[:]), ptr(infoSHA256[:]), C.size_t(cfg.CacheBytes), C.int32_t(cfg.Policy), &p)); err != nil {
		return nil, err
	}
	return &Swarm{p: p, topic: hash, v2Topic: [20]byte(infoSHA256[:20]), route: newRoute()}, nil
}

// V2Topic returns the 20-byte v2 identity for discovery and transport.MSE
// with a hybrid swarm. Keep the full trusted SHA-256 to open the swarm.
func (s *Swarm) V2Topic() ([20]byte, bool) {
	return s.v2Topic, s.v2Topic != [20]byte{}
}

// OpenHash optionally takes cached raw info bytes. A nil slice enables BEP 9.
func OpenHash(hash [20]byte, info []byte, cfg Config) (*Swarm, error) {
	return open(info, hash[:], cfg)
}

func open(data, hash []byte, cfg Config) (*Swarm, error) {
	var p *C.sk_swarm
	if err := check(C.sk_open(ptr(data), C.size_t(len(data)), ptr(hash), C.size_t(cfg.CacheBytes), C.int32_t(cfg.Policy), &p)); err != nil {
		return nil, err
	}
	s := &Swarm{p: p, route: newRoute()}
	copy(s.topic[:], hash)
	return s, nil
}

func (s *Swarm) use(f func(*C.sk_swarm) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.p == nil {
		return io.ErrClosedPipe
	}
	return f(s.p)
}

func (s *Swarm) Close() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	join := s.retireRoute()
	// Stop before waiting for outstanding metadata calls. Ranges retain
	// their own native ownership until their corresponding Close.
	_ = s.use(func(p *C.sk_swarm) error { C.sk_stop(p); return nil })
	join()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.p != nil {
		C.sk_free(s.p)
		s.p = nil
	}
	return nil
}

func (s *Swarm) AddPeer(addr netip.AddrPort) error {
	return s.addPeer(addr, false)
}

// SetPeerLimit caps queued and connected peers at 1..96. A full pool
// can free stalled slots while waiting for metadata or an uncached read.
// Reducing the cap below current occupancy returns ErrBusy.
func (s *Swarm) SetPeerLimit(limit int) error {
	if limit < 1 || limit > 96 {
		return ErrInvalid
	}
	return s.use(func(p *C.sk_swarm) error {
		return check(C.sk_set_peer_limit(p, C.uint32_t(limit)))
	})
}

// UploadBudget is one shared allowance across all swarms using it. Its
// ceiling covers media payload only, excluding metadata and wire framing.
// Close the handle when finished. Each swarm retains its own reference.
type UploadBudget struct {
	mu sync.RWMutex
	p  *C.sk_upload_budget
}

// NewUploadBudget requires a positive lifetime ceiling. A nonzero
// bytesPerSecond adds a shared rate limit with an initial 16 KiB burst.
func NewUploadBudget(maxBytes, bytesPerSecond uint64) (*UploadBudget, error) {
	var p *C.sk_upload_budget
	if err := check(C.sk_upload_budget_new(C.uint64_t(maxBytes), C.uint64_t(bytesPerSecond), &p)); err != nil {
		return nil, err
	}
	return &UploadBudget{p: p}, nil
}

func (b *UploadBudget) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.p != nil {
		C.sk_upload_budget_free(b.p)
		b.p = nil
	}
	return nil
}

// Used counts payload committed against the allowance, including a frame
// that could only be partially written before its connection failed.
func (b *UploadBudget) Used() (uint64, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.p == nil {
		return 0, io.ErrClosedPipe
	}
	var n C.uint64_t
	err := check(C.sk_upload_budget_used(b.p, &n))
	return uint64(n), err
}

// SetUploadBudget opts in to offering one fully verified classic v1 piece
// on existing outbound connections. Pass nil to disable. Call before adding
// peers or after Online(false). A multi-piece torrent needs room for the
// offer and a full playback piece within CacheBytes. No uploads by default.
func (s *Swarm) SetUploadBudget(b *UploadBudget) error {
	var handle *C.sk_upload_budget
	if b != nil {
		b.mu.RLock()
		defer b.mu.RUnlock()
		if b.p == nil {
			return io.ErrClosedPipe
		}
		handle = b.p
	}
	return s.use(func(p *C.sk_swarm) error {
		return check(C.sk_set_upload_budget(p, handle))
	})
}

// Uploaded counts media payload bytes written to this swarm's peer sockets.
func (s *Swarm) Uploaded() (uint64, error) {
	var n C.uint64_t
	err := s.use(func(p *C.sk_swarm) error { return check(C.sk_uploaded(p, &n)) })
	return uint64(n), err
}

// AddPeerV2 requires a known v2 endpoint on a hybrid swarm. For ordinary
// peers use AddPeer, which offers an upgrade when available.
func (s *Swarm) AddPeerV2(addr netip.AddrPort) error {
	return s.addPeer(addr, true)
}

func (s *Swarm) addPeer(addr netip.AddrPort, v2 bool) error {
	if !addr.IsValid() {
		return ErrInvalid
	}
	value := C.CString(addr.String())
	defer C.free(unsafe.Pointer(value))
	return s.use(func(p *C.sk_swarm) error {
		if v2 {
			return check(C.sk_add_peer_v2(p, value))
		}
		return check(C.sk_add_peer(p, value))
	})
}

// Attach duplicates a connected stream socket on Unix. The caller must close
// its original connection after handoff. Do not read or write the original.
func (s *Swarm) Attach(conn syscall.Conn) error {
	return s.attach(conn, false)
}

// AttachV2 is the descriptor path for a known v2 endpoint on a hybrid swarm.
func (s *Swarm) AttachV2(conn syscall.Conn) error {
	return s.attach(conn, true)
}

func (s *Swarm) attach(conn syscall.Conn, v2 bool) error {
	if conn == nil {
		return ErrInvalid
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	return s.use(func(p *C.sk_swarm) error {
		var result error
		if err := raw.Control(func(fd uintptr) {
			if v2 {
				result = check(C.sk_attach_v2(p, C.int32_t(fd)))
			} else {
				result = check(C.sk_attach(p, C.int32_t(fd)))
			}
		}); err != nil {
			return err
		}
		return result
	})
}

// Online(false) waits for disconnect. Online(true) requires fresh sockets.
func (s *Swarm) Online(online bool) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	var n C.int32_t
	if online {
		n = 1
	} else {
		join := s.retireRoute()
		defer join()
	}
	err := s.use(func(p *C.sk_swarm) error { return check(C.sk_online(p, n)) })
	if err == nil && online {
		s.routeMu.Lock()
		if s.route == nil {
			s.route = newRoute()
		}
		s.routeMu.Unlock()
	}
	return err
}

func (s *Swarm) PeerID() (id [20]byte, err error) {
	err = s.use(func(p *C.sk_swarm) error { return check(C.sk_peer_id(p, ptr(id[:]))) })
	return
}

type Metadata struct {
	Hash               [20]byte
	Name               string // display name only, never a filesystem path
	Total, PieceLength int64
	FileCount          int
	Private            bool
	MultiFile          bool
}

// Routine logs should not identify a release. The exported fields remain
// available to the host for file selection and persistent metadata caches.
func (Metadata) String() string         { return "native.Metadata[redacted]" }
func (m Metadata) GoString() string     { return m.String() }
func (m Metadata) LogValue() slog.Value { return slog.StringValue(m.String()) }

// Wait blocks only for authenticated metadata. No media demand is created.
func (s *Swarm) Wait(ctx context.Context) (Metadata, error) {
	return s.wait(ctx, 40)
}

// ProvideMetadata accepts a provider's .torrent or a cached raw info
// dictionary matching the opened hash. This can race a peer lookup and
// wakes Wait without restarting the swarm. It never follows tracker hints.
// Private seeds may withhold BEP 9, so prefer supplying their metainfo.
func (s *Swarm) ProvideMetadata(data []byte) error {
	return s.use(func(p *C.sk_swarm) error {
		return check(C.sk_provide_metadata(p, ptr(data), C.size_t(len(data))))
	})
}

// Poll returns the v1 hash immediately. Until metadata has been verified
// ready is false and all fields other than Hash are unknown.
func (s *Swarm) Poll() (m Metadata, ready bool, err error) {
	m, err = s.wait(context.Background(), 0)
	if err == context.DeadlineExceeded {
		return Metadata{Hash: s.topic}, false, nil
	}
	return m, err == nil, err
}

func (s *Swarm) wait(ctx context.Context, interval C.uint32_t) (m Metadata, err error) {
	err = s.use(func(p *C.sk_swarm) error {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			n := C.sk_wait(p, interval)
			if n == C.SK_TIMEOUT && interval != 0 {
				continue
			}
			if err := check(n); err != nil {
				return err
			}
			var total C.uint64_t
			var piece C.uint32_t
			var private, multi C.int32_t
			if err := check(C.sk_meta(p, ptr(m.Hash[:]), &total, &piece, &private, &multi)); err != nil {
				return err
			}
			size := C.sk_title(p, nil, 0)
			if err := check(size); err != nil {
				return err
			}
			name := make([]byte, size)
			if err := check(C.sk_title(p, ptr(name), C.size_t(size))); err != nil {
				return err
			}
			m.Name, m.MultiFile = string(name), multi != 0
			m.Total, m.PieceLength, m.FileCount, m.Private = int64(total), int64(piece), int(n), private != 0
			return ctx.Err()
		}
	})
	return
}

type File struct {
	Name           string
	Offset, Length int64
	Padding        bool
}

func (File) String() string         { return "native.File[redacted]" }
func (f File) GoString() string     { return f.String() }
func (f File) LogValue() slog.Value { return slog.StringValue(f.String()) }

func (s *Swarm) File(index int) (f File, err error) {
	if index < 0 || uint64(index) > math.MaxUint32 {
		return f, ErrInvalid
	}
	i := C.uint32_t(index)
	err = s.use(func(p *C.sk_swarm) error {
		var offset, length C.uint64_t
		var pad C.int32_t
		if err := check(C.sk_file(p, i, &offset, &length, &pad)); err != nil {
			return err
		}
		n := C.sk_name(p, i, nil, 0)
		if err := check(n); err != nil {
			return err
		}
		b := make([]byte, n)
		if err := check(C.sk_name(p, i, ptr(b), C.size_t(n))); err != nil {
			return err
		}
		f = File{string(b), int64(offset), int64(length), pad != 0}
		return nil
	})
	return
}

func (s *Swarm) InfoBytes() (b []byte, err error) {
	err = s.use(func(p *C.sk_swarm) error {
		n := C.sk_info(p, nil, 0)
		if err := check(n); err != nil {
			return err
		}
		b = make([]byte, n)
		return check(C.sk_info(p, ptr(b), C.size_t(n)))
	})
	return
}

// SetIndex installs SKI1 or the SKI2 root before the first range.
// Authenticate the pin independently.
func (s *Swarm) SetIndex(data []byte, pin [32]byte) error {
	return s.use(func(p *C.sk_swarm) error { return check(C.sk_index(p, ptr(data), C.size_t(len(data)), ptr(pin[:]))) })
}

// PageRange returns the byte range in the separate SKI2 pages object.
// Piece numbers are torrent-relative, including any padding.
func (m Metadata) PageRange(piece int) (offset, length int64, err error) {
	const block = 16384
	if piece < 0 || m.Total <= 0 || m.PieceLength <= 0 || m.PieceLength%block != 0 ||
		int64(piece) > (m.Total-1)/m.PieceLength {
		return 0, 0, ErrInvalid
	}
	start := int64(piece) * m.PieceLength
	size := min(m.Total-start, m.PieceLength)
	return start / block * 32, ((size-1)/block + 1) * 32, nil
}

// SetPage authenticates optional block hashes before or during playback.
// Missing pages and pages rejected for lack of space use v1 verification.
func (s *Swarm) SetPage(piece int, hashes []byte) error {
	if piece < 0 || uint64(piece) > math.MaxUint32 {
		return ErrInvalid
	}
	return s.use(func(p *C.sk_swarm) error {
		return check(C.sk_page(p, C.uint32_t(piece), ptr(hashes), C.size_t(len(hashes))))
	})
}

// Buffered counts contiguous verified bytes starting at the playhead.
func (s *Swarm) Buffered(index int, offset int64) (n int64, err error) {
	if index < 0 || uint64(index) > math.MaxUint32 || offset < 0 {
		return 0, ErrInvalid
	}
	err = s.use(func(p *C.sk_swarm) error {
		count := C.sk_buffered(p, C.uint32_t(index), C.uint64_t(offset))
		if count < 0 {
			return check(C.int32_t(count))
		}
		n = int64(count)
		return nil
	})
	return
}

// Cached counts verified bytes in all ranges of this file. This value may
// decrease on eviction. Use Buffered for playback readiness at a position.
func (s *Swarm) Cached(index int) (n int64, err error) {
	if index < 0 || uint64(index) > math.MaxUint32 {
		return 0, ErrInvalid
	}
	err = s.use(func(p *C.sk_swarm) error {
		count := C.sk_cached(p, C.uint32_t(index))
		if count < 0 {
			return check(C.int32_t(count))
		}
		n = int64(count)
		return nil
	})
	return
}

// Stats is a swarm snapshot. Byte counters are cumulative except CacheBytes
// and PendingBytes. ReadyPeers counts unchoked peers. CompletePeers counts
// peers advertising the complete torrent, whether unchoked or not.
type Stats struct {
	ReceivedBytes, VerifiedBytes, DiscardedBytes uint64
	Requests, Cancels, Hedges, BadHashes         uint64
	CacheBytes, PendingBytes, Peers, Ranges      uint64
	AcceptedBytes, ReadyPeers, PeerDrops         uint64
	CompletePeers                                uint64
}

func (s *Swarm) Stats() (v Stats, err error) {
	err = s.use(func(p *C.sk_swarm) error {
		var a C.sk_stats
		if err := check(C.sk_stats_get(p, &a)); err != nil {
			return err
		}
		v = Stats{uint64(a.received_bytes), uint64(a.verified_bytes), uint64(a.discarded_bytes),
			uint64(a.requests), uint64(a.cancels), uint64(a.hedges), uint64(a.bad_hashes),
			uint64(a.cache_bytes), uint64(a.pending_bytes), uint64(a.peers), uint64(a.ranges),
			uint64(a.accepted_bytes), uint64(a.ready_peers), uint64(a.peer_drops),
			uint64(a.complete_peers)}
		return nil
	})
	return
}

type EventKind uint64

const (
	EventMetadata    EventKind = C.SK_METADATA
	EventFirstByte   EventKind = C.SK_FIRST_BYTE
	EventAbandoned   EventKind = C.SK_ABANDONED
	EventOffline     EventKind = C.SK_SUSPENDED
	EventOnline      EventKind = C.SK_RESUMED
	EventBadHash     EventKind = C.SK_BAD_HASH
	EventHybridProof EventKind = C.SK_HYBRID_PROOF
	// A hybrid magnet has a ready v1 source but no v2 peer for the
	// required piece hashes. Add a v2 peer or ProvideMetadata with a
	// full .torrent. The current range stays active. Once per swarm.
	EventNeedPieceLayers EventKind = C.SK_NEED_PIECE_LAYERS
)

func (k EventKind) String() string {
	switch k {
	case EventMetadata:
		return "metadata"
	case EventFirstByte:
		return "first_byte"
	case EventAbandoned:
		return "abandoned"
	case EventOffline:
		return "offline"
	case EventOnline:
		return "online"
	case EventBadHash:
		return "bad_hash"
	case EventHybridProof:
		return "hybrid_proof"
	case EventNeedPieceLayers:
		return "need_piece_layers"
	default:
		return "unknown"
	}
}

type Event struct {
	Sequence uint64
	Kind     EventKind
	Elapsed  time.Duration
}

// LogValue lets the host use slog.Any without formatting numeric event
// codes or guessing the time unit. The core never calls the logger.
func (e Event) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("kind", e.Kind.String()),
		slog.Uint64("sequence", e.Sequence),
		slog.Int64("elapsed_us", e.Elapsed.Microseconds()),
	)
}

// NextEvent polls the last 64 anonymous milestones. Start with zero, then
// pass the last sequence seen. EventFirstByte is the first verified read
// from a play range, before any downstream HTTP write or frame decode.
// EventHybridProof is emitted once on accepting the first authenticated
// leaf page and measures elapsed time since opening the swarm.
func (s *Swarm) NextEvent(after uint64) (event Event, ok bool, err error) {
	err = s.use(func(p *C.sk_swarm) error {
		var e C.sk_event
		n := C.sk_next_event(p, C.uint64_t(after), &e)
		if n == 1 {
			event = Event{uint64(e.sequence), EventKind(e.kind), time.Duration(e.elapsed_us) * time.Microsecond}
			ok = true
		}
		return check(n)
	})
	return
}

// Range is a single-consumer cursor. Close cancels blocked reads and
// joins them before freeing the native handle. Always close, even at EOF.
type Range struct {
	mu   sync.RWMutex
	p    *C.sk_range
	ctx  context.Context
	stop func() bool
	ms   C.uint32_t
}

func (*Range) String() string         { return "native.Range[redacted]" }
func (r *Range) GoString() string     { return r.String() }
func (r *Range) LogValue() slog.Value { return slog.StringValue(r.String()) }

func (s *Swarm) Request(ctx context.Context, index int, offset, length int64, priority Priority, idle time.Duration) (*Range, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if index < 0 || uint64(index) > math.MaxUint32 || offset < 0 || length < 0 {
		return nil, ErrInvalid
	}
	if idle <= 0 {
		idle = 15 * time.Second
	}
	var handle *C.sk_range
	err := s.use(func(p *C.sk_swarm) error {
		return check(C.sk_request(p, C.uint32_t(index), C.uint64_t(offset), C.uint64_t(length), C.int32_t(priority), &handle))
	})
	if err != nil {
		return nil, err
	}
	r := &Range{p: handle, ctx: ctx, ms: C.uint32_t(min(max(idle.Milliseconds(), 1), math.MaxUint32))}
	r.stop = context.AfterFunc(ctx, r.cancel)
	if pages := s.pages.Load(); pages != nil && length > 0 && priority != Idle {
		pages.probe(s, index, offset, length, priority)
	}
	return r, nil
}

func (r *Range) cancel() {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.p != nil {
		C.sk_cancel(r.p)
	}
}

func (r *Range) Close() error {
	r.stop()
	r.cancel()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.p != nil {
		C.sk_range_free(r.p)
		r.p = nil
	}
	return nil
}

func (r *Range) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	return r.consume(b)
}

// Advance waits for verified bytes without copying them into Go memory.
func (r *Range) Advance() (int, error) { return r.consume(nil) }

func (r *Range) consume(b []byte) (int, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.p == nil {
		return 0, io.ErrClosedPipe
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	var n C.int32_t
	if b != nil {
		n = C.sk_read(r.p, ptr(b), C.size_t(len(b)), r.ms)
	} else {
		n = C.sk_advance(r.p, r.ms)
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, io.EOF
	}
	if n < 0 {
		return 0, check(n)
	}
	return int(n), nil
}
