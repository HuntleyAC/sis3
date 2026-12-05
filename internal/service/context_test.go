package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/task"
	"sis-textanalyzer/internal/worker"
)

const shortTimeout = 20 * time.Millisecond

type ctxProcessor struct {
	*gatedProcessor
}

func newCtxProcessor() ctxProcessor {
	return ctxProcessor{newGatedProcessor()}
}

func (p ctxProcessor) ProcessContext(ctx context.Context, input string) (analyzer.Result, error) {
	p.started <- input
	select {
	case <-p.release:
		return analyzer.New().ProcessContext(ctx, input)
	case <-ctx.Done():
		return analyzer.Result{}, ctx.Err()
	}
}

type ignoringProcessor struct {
	*gatedProcessor
}

func (p ignoringProcessor) ProcessContext(ctx context.Context, input string) (analyzer.Result, error) {
	p.started <- input
	<-ctx.Done()
	return analyzer.New().Process(input)
}

func startService(t *testing.T, proc Processor, cfg Config) *Service {
	t.Helper()
	svc := newServiceWith(t, proc)
	if err := svc.Start(cfg); err != nil {
		t.Fatalf("Start(%+v): %v", cfg, err)
	}
	return svc
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testTimeout):
		t.Fatalf("%s did not happen", what)
	}
}

func mustFailWith(t *testing.T, svc *Service, id task.ID, want error) {
	t.Helper()
	got := mustState(t, svc, id, task.StateFailed)
	if got.Result != nil {
		t.Fatalf("%s failed but has a result: %+v", id, got.Result)
	}
	if !strings.Contains(got.Err, want.Error()) {
		t.Fatalf("%s error = %q, want it to contain %q", id, got.Err, want)
	}
}

func TestStart_NegativeTaskTimeout(t *testing.T) {
	svc := newTestService(t)
	if err := svc.Start(Config{Workers: 1, QueueCapacity: 1, TaskTimeout: -time.Second}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("error = %v, want ErrInvalidConfig", err)
	}
}

func TestTaskTimeout_MarksTaskFailed(t *testing.T) {
	proc := newCtxProcessor()
	svc := startService(t, proc, Config{Workers: 1, QueueCapacity: 1, TaskTimeout: shortTimeout})
	tk := mustCreate(t, svc, "this task never gets released")

	if err := svc.Submit(tk.ID); err != nil {
		t.Fatal(err)
	}
	proc.waitStarted(t, 1)
	svc.StopWorkers()

	mustFailWith(t, svc, tk.ID, ErrTaskTimeout)
}

func TestTaskTimeout_ProcessorIgnoringContextIsNotCompleted(t *testing.T) {
	proc := ignoringProcessor{newGatedProcessor()}
	svc := startService(t, proc, Config{Workers: 1, QueueCapacity: 1, TaskTimeout: shortTimeout})
	tk := mustCreate(t, svc, "late result")

	if err := svc.Submit(tk.ID); err != nil {
		t.Fatal(err)
	}
	proc.waitStarted(t, 1)
	svc.StopWorkers()

	mustFailWith(t, svc, tk.ID, ErrTaskTimeout)
}

func TestTaskTimeout_FastTaskCompletes(t *testing.T) {
	svc := startService(t, analyzer.New(), Config{Workers: 2, QueueCapacity: 2, TaskTimeout: time.Minute})
	const input = "Hello world. Hello Go!"
	tk := mustCreate(t, svc, input)
	if err := svc.Submit(tk.ID); err != nil {
		t.Fatal(err)
	}
	svc.StopWorkers()

	got := mustState(t, svc, tk.ID, task.StateCompleted)
	if want := expectedResult(t, input); !got.Result.Equal(want) {
		t.Fatalf("Result = %+v, want %+v", *got.Result, want)
	}
}

func TestSubmitContext_QueueFullTimeout(t *testing.T) {
	proc := newGatedProcessor()
	svc := startService(t, proc, Config{Workers: 1, QueueCapacity: 1})
	defer svc.StopWorkers()
	defer close(proc.release)

	a := mustCreate(t, svc, "running")
	b := mustCreate(t, svc, "waiting in the queue")
	c := mustCreate(t, svc, "no room")
	_ = svc.Submit(a.ID)
	proc.waitStarted(t, 1)
	_ = svc.Submit(b.ID)

	ctx, cancel := context.WithTimeout(context.Background(), shortTimeout)
	defer cancel()
	err := svc.SubmitContext(ctx, c.ID)
	if !errors.Is(err, worker.ErrQueueFull) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want ErrQueueFull and context.DeadlineExceeded", err)
	}
	mustState(t, svc, c.ID, task.StatePending)
}

func TestCreateAndSubmit_Success(t *testing.T) {
	svc := startService(t, analyzer.New(), Config{Workers: 2, QueueCapacity: 4})
	const input = "Async. Very async!"

	tk, err := svc.CreateAndSubmit(context.Background(), input)
	if err != nil {
		t.Fatalf("CreateAndSubmit: %v", err)
	}
	if tk.ID == "" || tk.State != task.StateQueued || tk.Result != nil {
		t.Fatalf("returned task = %+v, want a queued task with an ID and no result", tk)
	}
	svc.StopWorkers()

	got := mustState(t, svc, tk.ID, task.StateCompleted)
	if want := expectedResult(t, input); !got.Result.Equal(want) {
		t.Fatalf("Result = %+v, want %+v", *got.Result, want)
	}
}

func TestCreateAndSubmit_NotStartedAndInvalid(t *testing.T) {
	svc := newTestService(t)
	if _, err := svc.CreateAndSubmit(context.Background(), "text"); !errors.Is(err, ErrWorkersNotStarted) {
		t.Fatalf("not started: error = %v, want ErrWorkersNotStarted", err)
	}

	svc = startService(t, analyzer.New(), Config{Workers: 1, QueueCapacity: 1})
	defer svc.StopWorkers()
	if _, err := svc.CreateAndSubmit(context.Background(), "   "); !errors.Is(err, analyzer.ErrEmptyInput) {
		t.Fatalf("invalid input: error = %v, want analyzer.ErrEmptyInput", err)
	}
	if n := len(svc.List()); n != 0 {
		t.Fatalf("store has %d tasks after invalid input, want 0", n)
	}
}

func TestCreateAndSubmit_CanceledCallerCreatesNothing(t *testing.T) {
	proc := newGatedProcessor()
	svc := startService(t, proc, Config{Workers: 1, QueueCapacity: 1})
	defer svc.StopWorkers()
	defer close(proc.release)

	if _, err := svc.CreateAndSubmit(context.Background(), "running"); err != nil {
		t.Fatal(err)
	}
	proc.waitStarted(t, 1)
	if _, err := svc.CreateAndSubmit(context.Background(), "queued"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.CreateAndSubmit(ctx, "caller went away"); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if n := len(svc.List()); n != 2 {
		t.Fatalf("store has %d tasks, want 2: the rejected task must be removed", n)
	}
}

func TestCreateAndSubmit_CallerCancelDoesNotCancelAcceptedTask(t *testing.T) {
	proc := newCtxProcessor()
	svc := startService(t, proc, Config{Workers: 1, QueueCapacity: 1})

	reqCtx, cancelReq := context.WithCancel(context.Background())
	tk, err := svc.CreateAndSubmit(reqCtx, "accepted before the client left")
	if err != nil {
		t.Fatal(err)
	}
	proc.waitStarted(t, 1)
	cancelReq()

	close(proc.release)
	svc.StopWorkers()
	mustState(t, svc, tk.ID, task.StateCompleted)
}

func TestShutdown_FinishesAcceptedTasksAndRejectsNewOnes(t *testing.T) {
	proc := newCtxProcessor()
	svc := startService(t, proc, Config{Workers: 2, QueueCapacity: 4})

	var ids []task.ID
	for _, in := range []string{"one", "two", "three", "four"} {
		tk, err := svc.CreateAndSubmit(context.Background(), in)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, tk.ID)
	}
	proc.waitStarted(t, 2)
	late := mustCreate(t, svc, "created before shutdown, submitted after")

	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		result <- svc.Shutdown(ctx)
	}()
	waitClosed(t, svc.Stopping(), "shutdown start")

	if _, err := svc.CreateAndSubmit(context.Background(), "too late"); !errors.Is(err, worker.ErrPoolStopped) {
		t.Fatalf("CreateAndSubmit during shutdown: error = %v, want worker.ErrPoolStopped", err)
	}
	if err := svc.Submit(late.ID); !errors.Is(err, worker.ErrPoolStopped) {
		t.Fatalf("Submit during shutdown: error = %v, want worker.ErrPoolStopped", err)
	}
	if n := len(svc.List()); n != 5 {
		t.Fatalf("store has %d tasks, want 5: no task may be created during shutdown", n)
	}

	close(proc.release)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Shutdown did not return")
	}
	waitClosed(t, svc.WorkersDone(), "worker exit")

	for _, id := range ids {
		mustState(t, svc, id, task.StateCompleted)
	}
	mustState(t, svc, late.ID, task.StatePending)
}

func TestShutdown_TimeoutCancelsRemainingTasks(t *testing.T) {
	proc := newCtxProcessor()
	svc := startService(t, proc, Config{Workers: 1, QueueCapacity: 4})

	var ids []task.ID
	for _, in := range []string{"running", "queued one", "queued two"} {
		tk, err := svc.CreateAndSubmit(context.Background(), in)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, tk.ID)
	}
	proc.waitStarted(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), shortTimeout)
	defer cancel()
	err := svc.Shutdown(ctx)
	if !errors.Is(err, ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown error = %v, want ErrShutdownTimeout and context.DeadlineExceeded", err)
	}
	waitClosed(t, svc.WorkersDone(), "worker exit after cancel")

	for _, id := range ids {
		mustFailWith(t, svc, id, ErrTaskCanceled)
	}
	if n := len(proc.started); n != 0 {
		t.Fatalf("processor started %d queued tasks after cancel, want 0", n)
	}
}

func TestShutdown_IsIdempotentAndSafeWithoutStart(t *testing.T) {
	if err := newTestService(t).Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown without Start: %v", err)
	}
	svc := startService(t, analyzer.New(), Config{Workers: 2, QueueCapacity: 2})
	for range 3 {
		if err := svc.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}
	svc.StopWorkers()
}
