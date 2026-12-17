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

func Client(t *testing.T, dir string, seed, cancelUnwanted bool, bytesPerSecond int) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig().SetListenAddr("127.0.0.1:0")
	cfg.DisableTrackers, cfg.NoDHT, cfg.DisablePEX = true, true, true
	cfg.DisableWebtorrent, cfg.DisableWebseeds, cfg.NoDefaultPortForwarding = true, true, true
	cfg.DisableIPv6, cfg.DisableUTP = true, true
	cfg.DataDir, cfg.Seed, cfg.CancelUnwantedRequests = dir, seed, cancelUnwanted
	if !seed {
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
	info := metainfo.Info{PieceLength: pieceSize}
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
	c := Client(t, filepath.Dir(file), true, false, bytesPerSecond)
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
