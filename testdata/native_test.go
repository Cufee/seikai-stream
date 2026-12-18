//go:build seikai_native && cgo && seikai_compare

package playback

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/native"
	"github.com/Cufee/seikai-stream/testdata/peers"
	"github.com/anacrolix/torrent"
)

// Generate the publisher artifact outside the clock, from the original
// fixture only. Authenticating and installing it is included in startup.
func fixtureIndex(t *testing.T, path string, hash [20]byte) ([]byte, [32]byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	index := append([]byte("SKI1"), hash[:]...)
	for len(data) > 0 {
		n := min(16<<10, len(data))
		sum := sha256.Sum256(data[:n])
		index = append(index, sum[:]...)
		data = data[n:]
	}
	return index, sha256.Sum256(index)
}

// The SKI2 root is cached with the metainfo. Model one network round trip
// for each on-demand page. The publisher has its own route with no shared
// bandwidth cap. Report proof bytes separately from BitTorrent transfer.
func fixturePages(flat []byte, pieceKiB int, rtt time.Duration, served *atomic.Int64) ([]byte, native.PageFetcher) {
	root := append([]byte("SKI2"), flat[4:24]...)
	pages := flat[24:]
	for data := pages; len(data) > 0; {
		n := min(len(data), pieceKiB/16*32)
		sum := sha256.Sum256(data[:n])
		root = append(root, sum[:]...)
		data = data[n:]
	}
	return root, func(ctx context.Context, offset, length int64) ([]byte, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(rtt):
		}
		served.Add(length)
		return pages[offset : offset+length], nil
	}
}

// Each peer has its own rate limiter and TCP connection. In mixed mode
// the first peer to reply is slow, and the highest throughput peer has
// the largest RTT. Keep the total steady-state bandwidth unchanged.
func playbackSeeds(t *testing.T, file string, spec *torrent.TorrentSpec, rate int, rtt time.Duration, mixed bool) []string {
	t.Helper()
	add := func(path string, kb int, delay time.Duration) string {
		seed := peers.Seed(t, path, spec, kb<<10)
		if delay > 0 {
			return peers.Delay(t, seed, delay)
		}
		return seed
	}
	if !mixed {
		return []string{add(file, rate, rtt)}
	}
	var seeds []string
	for i, share := range []int{1, 2, 5, 8} {
		path := filepath.Join(t.TempDir(), filepath.Base(file))
		if err := os.Link(file, path); err != nil {
			t.Fatal(err)
		}
		seeds = append(seeds, add(path, rate*share/16, time.Duration(i+1)*rtt/2))
	}
	return seeds
}

// A six-run comparison exercises all possible orders of the three players.
var comparisonRuns atomic.Uint32

func TestNativePlayback(t *testing.T) {
	enterFixture(t)
	mixed := os.Getenv("PLAYBACK_SWARM") == "mixed"
	magnet := os.Getenv("PLAYBACK_MAGNET") == "1"
	python := os.Getenv("PLAYBACK_LIBTORRENT")
	var comparison []string
	if python != "" || os.Getenv("PLAYBACK_COMPARE") == "1" {
		if mixed || os.Getenv("RQBIT_BIN") != "" {
			t.Fatal("the three-way comparison requires a single peer and no rqbit helper")
		}
		if magnet && python == "" {
			t.Fatal("the magnet comparison requires PLAYBACK_LIBTORRENT")
		}
		third := "paged"
		if python != "" {
			third = "hybrid"
		}
		orders := [][]string{
			{"go", "native", third}, {"native", third, "go"}, {third, "go", "native"},
			{third, "native", "go"}, {"native", "go", third}, {"go", third, "native"},
		}
		comparison = orders[(comparisonRuns.Add(1)-1)%uint32(len(orders))]
		t.Log("comparison order", comparison)
	}
	if mixed || magnet {
		t.Logf("Mixed peers=%t, start from hash=%t", mixed, magnet)
		if os.Getenv("RQBIT_BIN") != "" {
			t.Fatal("rqbit helper needs a single peer and full metadata")
		}
	}
	var rtt time.Duration
	if raw := os.Getenv("PLAYBACK_RTT"); raw != "" {
		var err error
		rtt, err = time.ParseDuration(raw)
		if err != nil || rtt < 0 || rtt > time.Second {
			t.Fatal("invalid PLAYBACK_RTT")
		}
		t.Logf("Added peer round-trip delay %v", rtt)
	}
	for _, ext := range []string{"mp4", "mkv"} {
		file, err := filepath.Abs("clip." + ext)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := exec.Command("./player", file).Output()
		if err != nil {
			t.Fatal(err)
		}
		want := strings.Split(strings.TrimSpace(string(ref)), "\n")
		for _, params := range [][2]int{{128, 2048}, {128, 256}, {128, 144}, {2048, 2048}} {
			piece, rate := params[0], params[1]
			arms := []string{"prepare", "go", "go-plain", "go-ram", "go-warm", "native", "native-warm"}
			if !magnet {
				arms = append(arms, "indexed", "paged")
			}
			if os.Getenv("RQBIT_BIN") != "" {
				arms = append(arms, "rqbit", "rqbit-warm")
			}
			if ext == "mp4" && piece == 128 && rate == 256 {
				arms = append(arms, "scrub-go", "scrub-native")
				if !magnet {
					arms = append(arms, "scrub-indexed", "scrub-paged")
				}
			}
			if comparison != nil {
				arms = comparison
			}
			for _, name := range arms {
				t.Run(fmt.Sprintf("%s/%d/%d/%s", ext, piece, rate, name), func(t *testing.T) {
					arm, scrubbing := strings.CutPrefix(name, "scrub-")
					timeout := 2 * time.Minute
					if os.Getenv("PLAYBACK_MINUTE") != "" {
						timeout = 5 * time.Minute
					}
					ctx, cancel := context.WithTimeout(t.Context(), timeout)
					defer cancel()
					var spec *torrent.TorrentSpec
					var seeds []string
					var hybrid []byte
					var identity [32]byte
					if python != "" {
						var seed string
						seed, spec, hybrid, identity = peers.HybridSeed(t, python, file, piece, rate, rtt)
						seeds = []string{seed}
					} else {
						spec = peers.PrivateSpec(t, file, int64(piece)<<10)
						seeds = playbackSeeds(t, file, spec, rate, rtt, mixed)
					}
					if magnet {
						// Do not leak piece layers or a second topic into the v1
						// comparator. Only the hybrid arm starts with a v2 pin.
						hash := spec.InfoHash
						spec = new(torrent.TorrentSpec)
						spec.InfoHash = hash
					}
					var s *stream.Session
					var start time.Time
					var err error
					var received func() uint64
					var demand demandState
					switch arm {
					case "rqbit", "rqbit-warm":
						decodeRQBit(ctx, t, spec.InfoBytes, seeds[0], want, arm == "rqbit-warm")
						return
					case "prepare", "go", "go-plain", "go-ram", "go-warm":
						spec.PeerAddrs = seeds
						var client *torrent.Client
						switch arm {
						case "go-ram":
							client = peers.MemoryClient(t, t.TempDir())
						case "go-plain":
							client = peers.PlainClient(t, t.TempDir())
						default:
							client = peers.Client(t, t.TempDir(), false, 0)
						}
						engine := stream.New(client, 0)
						src := stream.Source{Spec: spec}
						start = time.Now()
						if arm == "prepare" {
							s, err = engine.Prepare(ctx, []stream.Source{src})
						} else {
							s, err = engine.Open(ctx, src)
						}
						received = func() uint64 { stats := client.Stats(); return uint64(stats.BytesReadData.Int64()) }
						if err == nil && scrubbing {
							demand = torrentDemand(client.Torrents()[0])
						}
					case "native", "native-warm", "indexed", "paged", "hybrid":
						var index []byte
						var pin [32]byte
						var fetch native.PageFetcher
						var proofBytes atomic.Int64
						if arm == "indexed" || arm == "paged" {
							index, pin = fixtureIndex(t, file, spec.InfoHash)
							if arm == "paged" {
								index, fetch = fixturePages(index, piece, rtt, &proofBytes)
								pin = sha256.Sum256(index)
							}
							defer func() {
								t.Logf("%s index_bytes=%d proof_bytes=%d", t.Name(), len(index), proofBytes.Load())
							}()
						}
						start = time.Now()
						var swarm *native.Swarm
						switch {
						case arm == "hybrid" && magnet:
							swarm, err = native.OpenHybridHash(spec.InfoHash, identity, native.Config{})
						case arm == "hybrid":
							swarm, err = native.OpenHybrid(hybrid, identity, native.Config{})
						case hybrid != nil && !magnet:
							swarm, err = native.OpenTorrent(hybrid, native.Config{})
						default:
							swarm, err = native.OpenHash(spec.InfoHash, spec.InfoBytes, native.Config{})
						}
						if err != nil {
							t.Fatal(err)
						}
						defer swarm.Close()
						if fetch != nil {
							err = swarm.SetPagedIndex(index, pin, fetch)
						} else if index != nil {
							err = swarm.SetIndex(index, pin)
						}
						if err != nil {
							t.Fatal(err)
						}
						for _, seed := range seeds {
							if err := swarm.AddPeer(netip.MustParseAddrPort(seed)); err != nil {
								t.Fatal(err)
							}
						}
						defer func() {
							v, err := swarm.Stats()
							if err != nil || v.BadHashes != 0 {
								t.Errorf("verification failures=%d, stats error=%v", v.BadHashes, err)
							}
							if arm == "hybrid" {
								for cursor := uint64(0); ; {
									event, found, err := swarm.NextEvent(cursor)
									if err != nil || !found {
										t.Errorf("libtorrent supplied no authenticated proof: %v", err)
										break
									}
									if event.Kind == native.EventHybridProof {
										t.Logf("%s first_proof_ms=%d", t.Name(), event.Elapsed.Milliseconds())
										break
									}
									cursor = event.Sequence
								}
							}
							if t.Failed() || os.Getenv("TRACE_PLAYBACK") != "" {
								t.Logf("native totals %+v", v)
							}
						}()
						s, err = stream.NewNativeSession(ctx, swarm, 0, 0)
						received = func() uint64 { stats, _ := swarm.Stats(); return stats.ReceivedBytes }
						demand = func(int) (bool, bool) {
							stats, err := swarm.Stats()
							if err != nil {
								t.Fatal(err)
							}
							return stats.Ranges > 0, stats.Ranges == 0 && stats.PendingBytes == 0
						}
					}
					if err != nil {
						t.Fatal(err)
					}
					defer s.Close()
					if arm == "go-warm" || arm == "native-warm" {
						// Overlap warmup with the first playback request.
						warming, stop := context.WithCancel(ctx)
						done := make(chan error, 1)
						go func() { done <- s.Warm(warming, 0) }()
						defer func() {
							stop()
							if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
								t.Error(err)
							}
						}()
					}
					var first atomic.Int64
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if os.Getenv("TRACE_PLAYBACK") != "" {
							t.Log(time.Since(start).Round(time.Millisecond), r.Header.Get("Range"), received())
						}
						s.ServeHTTP(measured{w, start, &first}, r)
					}))
					defer srv.Close()
					if scrubbing {
						scrub(ctx, t, srv, demand)
					}
					decode(ctx, t, srv.URL, want, start, &first, scrubbing)
					t.Logf("%s received_bytes=%d", t.Name(), received())
				})
			}
		}
	}
}
