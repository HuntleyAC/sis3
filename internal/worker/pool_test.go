package worker

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTimeout = 2 * time.Second

type gate struct {
	started chan int
	release chan struct{}
}

func newGate(buf int) *gate {
	return &gate{started: make(chan int, buf), release: make(chan struct{})}
}

func (g *gate) handle(item int) {
	g.started <- item
	<-g.release
}

func (g *gate) waitStarted(t *testing.T, n int) []int {
	t.Helper()
	got := make([]int, 0, n)
	for range n {
		select {
		case item := <-g.started:
			got = append(got, item)
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d items started processing", len(got), n)
		}
	}
	return got
}

type recorder struct {
	mu    sync.Mutex
	items []int
}

func (r *recorder) add(item int) {
	r.mu.Lock()
	r.items = append(r.items, item)
	r.mu.Unlock()
}

func (r *recorder) sorted() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := slices.Clone(r.items)
	slices.Sort(out)
	return out
}

func TestStart_InvalidArguments(t *testing.T) {
	noop := func(int) {}
	tests := []struct {
		name     string
		workers  int
		capacity int
		handle   func(int)
		wantErr  error
	}{
		{"zero workers", 0, 1, noop, ErrInvalidSize},
		{"negative capacity", 1, -1, noop, ErrInvalidSize},
		{"zero capacity", 2, 0, noop, ErrInvalidSize},
		{"nil handler", 2, 1, nil, ErrNilHandler},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Start(tc.workers, tc.capacity, tc.handle)
			if !errors.Is(err, tc.wantErr) || p != nil {
				t.Fatalf("Start = (%v, %v), want (nil, %v)", p, err, tc.wantErr)
			}
		})
	}
}

func TestPool_ProcessesEveryItemOnce(t *testing.T) {
	var rec recorder
	p, err := Start(3, 100, rec.add)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if p.Capacity() != 100 {
		t.Fatalf("Capacity = %d, want 100", p.Capacity())
	}

	want := make([]int, 100)
	for i := range want {
		want[i] = i
		if err := p.Submit(i); err != nil {
			t.Fatalf("Submit(%d): %v", i, err)
		}
	}
	p.Stop()

	if got := rec.sorted(); !slices.Equal(got, want) {
		t.Fatalf("handled %d items %v, want each of 0..99 exactly once", len(got), got)
	}
}

func TestPool_ProcessesItemsConcurrently(t *testing.T) {
	g := newGate(2)
	p, err := Start(2, 2, g.handle)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Stop()
	defer close(g.release)

	_ = p.Submit(1)
	_ = p.Submit(2)

	got := g.waitStarted(t, 2)
	slices.Sort(got)
	if !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("started %v, want [1 2]", got)
	}
}

func TestPool_NeverExceedsWorkerCount(t *testing.T) {
	const workers, items = 3, 20
	var running, peak atomic.Int64
	started := make(chan struct{}, items)
	release := make(chan struct{})

	p, err := Start(workers, items, func(int) {
		n := running.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		started <- struct{}{}
		<-release
		running.Add(-1)
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range items {
		if err := p.Submit(i); err != nil {
			t.Fatalf("Submit(%d): %v", i, err)
		}
	}

	for range workers {
		select {
		case <-started:
		case <-time.After(testTimeout):
			t.Fatal("workers did not start")
		}
	}
	close(release)
	p.Stop()

	if got := peak.Load(); got != workers {
		t.Fatalf("peak concurrency = %d, want exactly %d", got, workers)
	}
}

func TestPool_QueueFullIsRejected(t *testing.T) {
	g := newGate(4)
	var rec recorder
	p, err := Start(1, 2, func(item int) {
		g.handle(item)
		rec.add(item)
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := p.Submit(1); err != nil {
		t.Fatal(err)
	}
	g.waitStarted(t, 1)

	if err := p.Submit(2); err != nil {
		t.Fatalf("Submit(2): %v", err)
	}
	if err := p.Submit(3); err != nil {
		t.Fatalf("Submit(3): %v", err)
	}
	if err := p.Submit(4); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Submit(4) error = %v, want ErrQueueFull", err)
	}

	close(g.release)
	p.Stop()

	if got := rec.sorted(); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("handled %v, want [1 2 3]", got)
	}
}

func TestPool_StopFinishesAcceptedItems(t *testing.T) {
	g := newGate(5)
	var rec recorder
	p, err := Start(1, 4, func(item int) {
		g.handle(item)
		rec.add(item)
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if err := p.Submit(i); err != nil {
			t.Fatalf("Submit(%d): %v", i, err)
		}
		if i == 1 {
			g.waitStarted(t, 1)
		}
	}

	stopped := make(chan struct{})
	go func() {
		p.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		t.Fatal("Stop returned while a worker was still processing")
	case <-time.After(50 * time.Millisecond):
	}

	close(g.release)
	select {
	case <-stopped:
	case <-time.After(testTimeout):
		t.Fatal("Stop did not return after workers finished")
	}

	if got := rec.sorted(); !slices.Equal(got, []int{1, 2, 3, 4, 5}) {
		t.Fatalf("handled %v, want all 5 accepted items", got)
	}
}

func TestPool_SubmitAfterStopIsRejected(t *testing.T) {
	var rec recorder
	p, err := Start(2, 1, rec.add)
	if err != nil {
		t.Fatal(err)
	}
	p.Stop()

	if err := p.Submit(1); !errors.Is(err, ErrPoolStopped) {
		t.Fatalf("Submit after Stop: error = %v, want ErrPoolStopped", err)
	}
	if got := rec.sorted(); len(got) != 0 {
		t.Fatalf("handled %v after stop, want nothing", got)
	}
}

func TestPool_StopIsIdempotent(t *testing.T) {
	p, err := Start(2, 1, func(int) {})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Stop()
		}()
	}
	wg.Wait()
	p.Stop()
}

func TestPool_WorkersExitAfterStop(t *testing.T) {
	before := runtime.NumGoroutine()
	p, err := Start(8, 4, func(int) {})
	if err != nil {
		t.Fatal(err)
	}
	if n := runtime.NumGoroutine(); n < before+8 {
		t.Fatalf("NumGoroutine = %d after Start, want at least %d", n, before+8)
	}
	p.Stop()

	deadline := time.Now().Add(testTimeout)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			t.Fatalf("NumGoroutine = %d after Stop, want %d (workers leaked)", runtime.NumGoroutine(), before)
		}
		runtime.Gosched()
	}
}

func TestPool_ConcurrentSubmitAndStop(t *testing.T) {
	for range 20 {
		var handled atomic.Int64
		p, err := Start(3, 5, func(int) { handled.Add(1) })
		if err != nil {
			t.Fatal(err)
		}

		var accepted atomic.Int64
		var wg sync.WaitGroup
		for s := range 10 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range 50 {
					err := p.Submit(s*100 + i)
					switch {
					case err == nil:
						accepted.Add(1)
					case errors.Is(err, ErrQueueFull), errors.Is(err, ErrPoolStopped):
					default:
						t.Errorf("unexpected Submit error: %v", err)
					}
				}
			}()
		}
		p.Stop()
		wg.Wait()

		if a, h := accepted.Load(), handled.Load(); a != h {
			t.Fatalf("accepted %d items but handled %d: accepted items were lost", a, h)
		}
	}
}

func TestPool_SubmitWaitGetsSlotWhenQueueFrees(t *testing.T) {
	g := newGate(2)
	p, err := Start(1, 1, g.handle)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Stop()

	_ = p.Submit(1)
	g.waitStarted(t, 1)
	_ = p.Submit(2)

	result := make(chan error, 1)
	go func() { result <- p.SubmitWait(context.Background(), 3) }()

	select {
	case err := <-result:
		t.Fatalf("SubmitWait returned %v while the queue was full, want it to wait", err)
	default:
	}
	g.release <- struct{}{}

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("SubmitWait: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("SubmitWait did not get the free slot")
	}
	close(g.release)
	p.Stop()
	if got := g.waitStarted(t, 2); !slices.Equal(got, []int{2, 3}) {
		t.Fatalf("handled %v after the first item, want [2 3]", got)
	}
}

func TestPool_SubmitWaitTimeout(t *testing.T) {
	g := newGate(1)
	p, err := Start(1, 1, g.handle)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Stop()
	defer close(g.release)

	_ = p.Submit(1)
	g.waitStarted(t, 1)
	_ = p.Submit(2)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = p.SubmitWait(ctx, 3)
	if !errors.Is(err, ErrQueueFull) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want ErrQueueFull and context.DeadlineExceeded", err)
	}
}

func TestPool_SubmitWaitCanceled(t *testing.T) {
	g := newGate(1)
	p, err := Start(1, 1, g.handle)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Stop()
	defer close(g.release)

	_ = p.Submit(1)
	g.waitStarted(t, 1)
	_ = p.Submit(2)

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- p.SubmitWait(ctx, 3) }()
	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("SubmitWait did not return after cancel")
	}
}

func TestPool_CloseWakesWaitingSubmitters(t *testing.T) {
	g := newGate(1)
	p, err := Start(1, 1, g.handle)
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Submit(1)
	g.waitStarted(t, 1)
	_ = p.Submit(2)

	const waiters = 5
	results := make(chan error, waiters)
	for i := range waiters {
		go func() { results <- p.SubmitWait(context.Background(), 10+i) }()
	}

	p.Close()
	for range waiters {
		select {
		case err := <-results:
			if !errors.Is(err, ErrPoolStopped) {
				t.Fatalf("waiting submitter got %v, want ErrPoolStopped", err)
			}
		case <-time.After(testTimeout):
			t.Fatal("Close did not wake a waiting submitter")
		}
	}
	select {
	case <-p.Closing():
	default:
		t.Fatal("Closing() channel is not closed after Close")
	}

	close(g.release)
	p.Stop()
	if got := g.waitStarted(t, 1); !slices.Equal(got, []int{2}) {
		t.Fatalf("handled %v after close, want the accepted item [2]", got)
	}
}

func TestPool_WaitTimeout(t *testing.T) {
	g := newGate(1)
	p, err := Start(1, 1, g.handle)
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Submit(1)
	g.waitStarted(t, 1)
	p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := p.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait with a busy worker: error = %v, want context.DeadlineExceeded", err)
	}

	close(g.release)
	if err := p.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after the worker finished: %v", err)
	}
	select {
	case <-p.Done():
	default:
		t.Fatal("Done() channel is not closed after all workers exited")
	}
}
