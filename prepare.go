package stream

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Prepare races ranked alternatives until one supplies actual startup pieces.
// Pass just one candidate for a pinned release. Set a total deadline on ctx.
func (e *Engine) Prepare(ctx context.Context, ranked []Source) (*Session, error) {
	if len(ranked) == 0 || len(ranked) > 3 {
		return nil, errors.New("expected one to three candidates")
	}
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	type result struct {
		s   *Session
		err error
	}
	results := make(chan result)
	start := func(src Source) {
		s, err := e.Open(ctx, src)
		if err == nil {
			err = s.Warm(ctx, 0)
		}
		select {
		case results <- result{s, err}:
			if err == nil {
				return
			}
		case <-ctx.Done():
		}
		if s != nil {
			s.Close()
		}
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	var failures []error
	var launched int
	for len(failures) < len(ranked) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			src := ranked[launched]
			workers.Go(func() { start(src) })
			launched++
			if launched < len(ranked) {
				timer.Reset(3 * time.Second)
			}
		case r := <-results:
			if r.err == nil {
				if ctx.Err() != nil {
					r.s.Close()
					return nil, ctx.Err()
				}
				return r.s, nil
			}
			failures = append(failures, r.err)
			if launched == len(failures) && launched < len(ranked) {
				timer.Reset(0)
			}
		}
	}
	return nil, errors.Join(failures...)
}
