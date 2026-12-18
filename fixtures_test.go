package stream_test

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/testdata/peers"
	"github.com/anacrolix/torrent"
)

const batchFileIndex = 1 // b.MKV

func batchSpec(t *testing.T) (string, *torrent.TorrentSpec, []byte) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "batch")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, (1<<20)+391)
	for i := range data {
		data[i] = byte(i*37 + i/523)
	}
	for name, b := range map[string][]byte{"a": bytes.Repeat([]byte{71}, 713), "b.MKV": data, "c": bytes.Repeat([]byte{21}, 4096)} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return dir, peers.Spec(t, dir, 64<<10), data
}

func request(ctx context.Context, s *stream.Session, method, span string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(ctx, method, "/media", nil)
	if span != "" {
		r.Header.Set("Range", span)
	}
	s.ServeHTTP(w, r)
	return w
}
