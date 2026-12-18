package peers

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// Delay adds half the selected round-trip delay to each direction of an
// isolated peer connection. Timestamp writes independently so serialization
// bandwidth is still determined by the real seeder, not a sleep per read.
func Delay(t *testing.T, seed string, rtt time.Duration) string {
	t.Helper()
	return shape(t, seed, rtt, 0)
}

func shape(t *testing.T, seed string, rtt time.Duration, bytesPerSecond int) string {
	t.Helper()
	dst, err := net.ResolveTCPAddr("tcp4", seed)
	if err != nil || !dst.IP.IsLoopback() {
		t.Fatalf("expected a loopback seed, got %q", seed)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer in.Close()
				out, err := new(net.Dialer).DialContext(ctx, "tcp4", dst.String())
				if err != nil {
					return
				}
				defer out.Close()
				link, closeLink := context.WithCancel(ctx)
				defer closeLink()
				interrupt := context.AfterFunc(link, func() { in.Close(); out.Close() })
				defer interrupt()
				var streams sync.WaitGroup
				streams.Go(func() { defer closeLink(); pipe(link, in, out, rtt/2, 0) })
				streams.Go(func() { defer closeLink(); pipe(link, out, in, rtt/2, bytesPerSecond) })
				streams.Wait()
			})
		}
	})
	t.Cleanup(func() { stop(); listener.Close(); wg.Wait() })
	return listener.Addr().String()
}

func pipe(ctx context.Context, src io.Reader, dst io.Writer, delay time.Duration, bytesPerSecond int) {
	type packet struct {
		at   time.Time
		data []byte
	}
	// At 16 MiB/s and 160 ms RTT the delay alone holds 1.28 MiB in
	// each direction. Leave room for fragmented 16 KiB block replies.
	window, chunk := 256, 32<<10
	if bytesPerSecond > 0 {
		// A full-speed external seed needs a short queue to model the
		// outstanding data on the link when a seek sends CANCEL.
		window, chunk = 20, 16<<10
	}
	queue := make(chan packet, window)
	done := make(chan struct{})
	defer close(done)
	go func() {
		defer close(queue)
		buf := make([]byte, chunk)
		var finish time.Time
		for {
			n, err := src.Read(buf[:])
			if n > 0 {
				at := time.Now()
				if bytesPerSecond > 0 {
					if finish.After(at) {
						at = finish
					}
					finish = at.Add(time.Second * time.Duration(n) / time.Duration(bytesPerSecond))
					at = finish
				}
				p := packet{at.Add(delay), append([]byte(nil), buf[:n]...)}
				select {
				case queue <- p:
				case <-done:
					return
				case <-ctx.Done():
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	for p := range queue {
		if wait := time.Until(p.at); wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return
			}
		}
		if _, err := dst.Write(p.data); err != nil {
			return
		}
	}
}
