package stream

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Keep the launch order, cancellation and warmup policy identical across
// backends. The caller may use the winning rank to release other sources.
func prepare(ctx context.Context, count int, open func(context.Context, int) (*Session, error)) (*Session, int, error) {
	if count == 0 || count > 3 {
		return nil, -1, errors.New("expected one to three candidates")
	}
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	type result struct {
		s    *Session
		rank int
		err  error
	}
	results := make(chan result)
	start := func(rank int) {
		s, err := open(ctx, rank)
		if err == nil {
			err = s.Warm(ctx, 0)
		}
		select {
		case results <- result{s, rank, err}:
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
	for len(failures) < count {
		select {
		case <-ctx.Done():
			return nil, -1, ctx.Err()
		case <-timer.C:
			rank := launched
			workers.Go(func() { start(rank) })
			launched++
			if launched < count {
				timer.Reset(3 * time.Second)
			}
		case r := <-results:
			if r.err == nil {
				if ctx.Err() != nil {
					r.s.Close()
					return nil, -1, ctx.Err()
				}
				return r.s, r.rank, nil
			}
			failures = append(failures, r.err)
			if launched == len(failures) && launched < count {
				timer.Reset(0)
			}
		}
	}
	return nil, -1, errors.Join(failures...)
}
