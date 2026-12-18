// Package peers makes isolated TCP swarms for tests and the decoder comparison.
package peers

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	"golang.org/x/time/rate"
)

func Client(t *testing.T, dir string, seed bool, bytesPerSecond int) *torrent.Client {
	t.Helper()
	return client(t, dir, seed, bytesPerSecond, defaultClient)
}

// PlainClient controls for the Go client's default MSE handshake preference.
func PlainClient(t *testing.T, dir string) *torrent.Client {
	t.Helper()
	return client(t, dir, false, 0, plainClient)
}

// MemoryClient matches PlainClient except for its in-memory piece storage.
func MemoryClient(t *testing.T, dir string) *torrent.Client {
	t.Helper()
	return client(t, dir, false, 0, memoryClient)
}

type variant int

const (
	defaultClient variant = iota
	plainClient
	memoryClient
)

func client(t *testing.T, dir string, seed bool, bytesPerSecond int, mode variant) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig().SetListenAddr("127.0.0.1:0")
	if mode != defaultClient {
		cfg.HeaderObfuscationPolicy = torrent.HeaderObfuscationPolicy{RequirePreferred: true}
	}
	cfg.DisableTrackers, cfg.NoDHT, cfg.DisablePEX = true, true, true
	cfg.DisableWebtorrent, cfg.DisableWebseeds, cfg.NoDefaultPortForwarding = true, true, true
	cfg.DisableIPv6, cfg.DisableUTP = true, true
	cfg.DataDir, cfg.Seed = dir, seed
	if mode == memoryClient {
		cfg.DefaultStorage = ramStore{}
	} else if !seed {
		store := storage.NewFileByInfoHash(dir)
		t.Cleanup(func() { store.Close() })
		cfg.DefaultStorage = store
	}
	if bytesPerSecond > 0 {
		cfg.UploadRateLimiter = rate.NewLimiter(rate.Limit(bytesPerSecond), 32<<10)
	}
	c, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func Spec(t *testing.T, file string, pieceSize int64) *torrent.TorrentSpec {
	t.Helper()
	return makeSpec(t, file, pieceSize, false)
}

// PrivateSpec also disables peer exchange for clients that derive the
// discovery policy from the authenticated private flag.
func PrivateSpec(t *testing.T, file string, pieceSize int64) *torrent.TorrentSpec {
	t.Helper()
	return makeSpec(t, file, pieceSize, true)
}

func makeSpec(t *testing.T, file string, pieceSize int64, private bool) *torrent.TorrentSpec {
	t.Helper()
	info := metainfo.Info{PieceLength: pieceSize}
	if private {
		info.Private = &private
	}
	if err := info.BuildFromFilePath(file); err != nil {
		t.Fatal(err)
	}
	b, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	return torrent.TorrentSpecFromMetaInfo(&metainfo.MetaInfo{InfoBytes: b})
}

func Seed(t *testing.T, file string, spec *torrent.TorrentSpec, bytesPerSecond int) string {
	t.Helper()
	c := Client(t, filepath.Dir(file), true, bytesPerSecond)
	checked := *spec
	checked.IgnoreUnverifiedPieceCompletion = true
	swarm, _, err := c.AddTorrentSpec(&checked)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-swarm.Complete().On():
	case <-time.After(5 * time.Second):
		t.Fatal("seeder did not verify its file")
	}
	return c.ListenAddrs()[0].String()
}
