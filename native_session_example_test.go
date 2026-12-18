//go:build cgo && seikai_native

package stream_test

import (
	"context"
	"crypto/sha1"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/native"
)

func ExampleNewNativeSession() {
	// Cached metadata lets HEAD return before any peer connects.
	info := []byte("d6:lengthi3e4:name8:clip.mp412:piece lengthi16384e6:pieces20:")
	digest := sha1.Sum([]byte("abc"))
	info = append(append(info, digest[:]...), 'e')
	topic := sha1.Sum(info)
	pool, err := native.OpenHash(topic, info, native.Config{Policy: native.AttachedOnly})
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	session, err := stream.NewNativeSession(context.Background(), pool, 0, 15*time.Second)
	if err != nil {
		panic(err)
	}
	defer session.Close()
	response := httptest.NewRecorder()
	session.ServeHTTP(response, httptest.NewRequest(http.MethodHead, "/media", nil))
	fmt.Println(response.Code, response.Header().Get("Content-Type"))

	// Each event consumer maintains an independent cursor.
	var cursor uint64
	for {
		event, ok, err := pool.NextEvent(cursor)
		if err != nil {
			panic(err)
		}
		if !ok {
			break
		}
		fmt.Println(event.Kind)
		cursor = event.Sequence
	}
	// Output:
	// 200 video/mp4
	// metadata
}
