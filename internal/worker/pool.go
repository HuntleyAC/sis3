package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

var (
	ErrQueueFull   = errors.New("task queue is full")
	ErrPoolStopped = errors.New("worker pool is stopped")
	ErrInvalidSize = errors.New("invalid worker pool size")
	ErrNilHandler  = errors.New("worker pool: nil handler")
)

type Pool[T any] struct {
	handle func(T)
	queue  chan T

	mu      sync.RWMutex
	closing atomic.Bool
	quit    chan struct{}

	wg   sync.WaitGroup
	done chan struct{}
}

func Start[T any](workers, capacity int, handle func(T)) (*Pool[T], error) {
	if workers < 1 || capacity < 1 {
		return nil, fmt.Errorf("%w: workers=%d, capacity=%d (both must be at least 1)", ErrInvalidSize, workers, capacity)
	}
	if handle == nil {
		return nil, ErrNilHandler
	}
	p := &Pool[T]{
		handle: handle,
		queue:  make(chan T, capacity),
		quit:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	for range workers {
		p.wg.Add(1)
		go p.run()
	}
	go func() {
		p.wg.Wait()
		close(p.done)
	}()
	return p, nil
}

func (p *Pool[T]) run() {
	defer p.wg.Done()
	for item := range p.queue {
		p.handle(item)
	}
}

func (p *Pool[T]) Submit(item T) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.isClosing() {
		return ErrPoolStopped
	}
	select {
	case p.queue <- item:
		return nil
	default:
		return ErrQueueFull
	}
}

func (p *Pool[T]) SubmitWait(ctx context.Context, item T) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.isClosing() {
		return ErrPoolStopped
	}
	select {
	case p.queue <- item:
		return nil
	case <-p.quit:
		return ErrPoolStopped
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", ErrQueueFull, ctx.Err())
	}
}

func (p *Pool[T]) Close() {
	if !p.closing.CompareAndSwap(false, true) {
		return
	}
	close(p.quit)
	p.mu.Lock()
	close(p.queue)
	p.mu.Unlock()
}

func (p *Pool[T]) Wait(ctx context.Context) error {
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pool[T]) Stop() {
	p.Close()
	<-p.done
}

func (p *Pool[T]) Closing() <-chan struct{} {
	return p.quit
}

func (p *Pool[T]) Done() <-chan struct{} {
	return p.done
}

func (p *Pool[T]) Capacity() int {
	return cap(p.queue)
}

func (p *Pool[T]) isClosing() bool {
	select {
	case <-p.quit:
		return true
	default:
		return false
	}
}
