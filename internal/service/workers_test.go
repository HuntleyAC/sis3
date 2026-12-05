package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/store"
	"sis-textanalyzer/internal/task"
	"sis-textanalyzer/internal/worker"
)

const testTimeout = 2 * time.Second

type gatedProcessor struct {
	started chan string
	release chan struct{}
}

func newGatedProcessor() *gatedProcessor {
	return &gatedProcessor{started: make(chan string, 100), release: make(chan struct{})}
}

func (p *gatedProcessor) Validate(input string) error { return analyzer.New().Validate(input) }

func (p *gatedProcessor) ProcessContext(_ context.Context, input string) (analyzer.Result, error) {
	p.started <- input
	<-p.release
	return analyzer.New().Process(input)
}

func (p *gatedProcessor) waitStarted(t *testing.T, n int) []string {
	t.Helper()
	got := make([]string, 0, n)
	for range n {
		select {
		case in := <-p.started:
			got = append(got, in)
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d tasks started processing", len(got), n)
		}
	}
	return got
}

type panickingProcessor struct{}

func (panickingProcessor) Validate(string) error { return nil }

func (panickingProcessor) ProcessContext(_ context.Context, input string) (analyzer.Result, error) {
	if input == "panic" {
		panic("unexpected input")
	}
	return analyzer.New().Process(input)
}

func newServiceWith(t *testing.T, proc Processor) *Service {
	t.Helper()
	svc, err := New(store.NewMemoryStore(), proc)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return svc
}

func mustCreate(t *testing.T, svc *Service, input string) task.Task {
	t.Helper()
	tk, err := svc.Create(input)
	if err != nil {
		t.Fatalf("Create(%q): %v", input, err)
	}
	return tk
}

func mustState(t *testing.T, svc *Service, id task.ID, want task.State) task.Task {
	t.Helper()
	tk, err := svc.Get(id)
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	if tk.State != want {
		t.Fatalf("%s state = %s, want %s", id, tk.State, want)
	}
	return tk
}

func expectedResult(t *testing.T, input string) analyzer.Result {
	t.Helper()
	r, err := analyzer.New().Process(input)
	if err != nil {
		t.Fatalf("analyzer.Process(%q): %v", input, err)
	}
	return r
}

func TestStartWorkers(t *testing.T) {
	svc := newTestService(t)
	if err := svc.StartWorkers(2, 4); err != nil {
		t.Fatalf("StartWorkers: %v", err)
	}
	defer svc.StopWorkers()

	if err := svc.StartWorkers(2, 4); !errors.Is(err, ErrWorkersAlreadyStarted) {
		t.Fatalf("second StartWorkers: error = %v, want ErrWorkersAlreadyStarted", err)
	}
}

func TestStartWorkers_InvalidSize(t *testing.T) {
	svc := newTestService(t)
	if err := svc.StartWorkers(0, 4); !errors.Is(err, worker.ErrInvalidSize) {
		t.Fatalf("error = %v, want worker.ErrInvalidSize", err)
	}
	if err := svc.StartWorkers(2, 4); err != nil {
		t.Fatalf("StartWorkers after invalid attempt: %v", err)
	}
	svc.StopWorkers()
}

func TestSubmit_BeforeStart(t *testing.T) {
	svc := newTestService(t)
	tk := mustCreate(t, svc, "Hello world.")

	if err := svc.Submit(tk.ID); !errors.Is(err, ErrWorkersNotStarted) {
		t.Fatalf("error = %v, want ErrWorkersNotStarted", err)
	}
	mustState(t, svc, tk.ID, task.StatePending)
}

func TestSubmit_IsAsynchronous(t *testing.T) {
	proc := newGatedProcessor()
	svc := newServiceWith(t, proc)
	if err := svc.StartWorkers(2, 4); err != nil {
		t.Fatal(err)
	}
	const input = "Hello world. Hello Go!"
	tk := mustCreate(t, svc, input)

	if err := svc.Submit(tk.ID); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	proc.waitStarted(t, 1)
	running := mustState(t, svc, tk.ID, task.StateProcessing)
	if running.Result != nil {
		t.Fatalf("Result = %+v while processing, want nil", running.Result)
	}

	close(proc.release)
	svc.StopWorkers()

	done := mustState(t, svc, tk.ID, task.StateCompleted)
	if want := expectedResult(t, input); done.Result == nil || !done.Result.Equal(want) {
		t.Fatalf("Result = %+v, want %+v", done.Result, want)
	}
}

func TestWorkers_ProcessTasksConcurrently(t *testing.T) {
	proc := newGatedProcessor()
	svc := newServiceWith(t, proc)
	if err := svc.StartWorkers(2, 4); err != nil {
		t.Fatal(err)
	}
	a := mustCreate(t, svc, "first task text")
	b := mustCreate(t, svc, "second task. more text")
	c := mustCreate(t, svc, "third task")

	for _, id := range []task.ID{a.ID, b.ID, c.ID} {
		if err := svc.Submit(id); err != nil {
			t.Fatalf("Submit(%s): %v", id, err)
		}
	}

	started := proc.waitStarted(t, 2)
	slices.Sort(started)
	if !slices.Equal(started, []string{a.Input, b.Input}) {
		t.Fatalf("started %q, want the first two tasks", started)
	}
	mustState(t, svc, a.ID, task.StateProcessing)
	mustState(t, svc, b.ID, task.StateProcessing)
	mustState(t, svc, c.ID, task.StateQueued)

	close(proc.release)
	svc.StopWorkers()

	for _, tk := range []task.Task{a, b, c} {
		got := mustState(t, svc, tk.ID, task.StateCompleted)
		if want := expectedResult(t, tk.Input); !got.Result.Equal(want) {
			t.Errorf("%s result = %+v, want %+v", tk.ID, *got.Result, want)
		}
	}
}

func TestWorkers_ManyTasksGetCorrectResults(t *testing.T) {
	svc := newTestService(t)
	if err := svc.StartWorkers(4, 50); err != nil {
		t.Fatal(err)
	}

	tasks := make([]task.Task, 50)
	for i := range tasks {
		input := fmt.Sprintf("Task %d. %s", i, strings.Repeat("word ", i+1))
		tasks[i] = mustCreate(t, svc, input)
		if err := svc.Submit(tasks[i].ID); err != nil {
			t.Fatalf("Submit(%s): %v", tasks[i].ID, err)
		}
	}
	svc.StopWorkers()

	for _, tk := range tasks {
		got := mustState(t, svc, tk.ID, task.StateCompleted)
		if want := expectedResult(t, tk.Input); !got.Result.Equal(want) {
			t.Errorf("%s result = %+v, want %+v", tk.ID, *got.Result, want)
		}
	}
}

func TestSubmit_InvalidAndDuplicate(t *testing.T) {
	proc := newGatedProcessor()
	svc := newServiceWith(t, proc)
	if err := svc.StartWorkers(1, 4); err != nil {
		t.Fatal(err)
	}
	running := mustCreate(t, svc, "running task")
	queued := mustCreate(t, svc, "queued task")

	if err := svc.Submit("task-404"); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("unknown task: error = %v, want task.ErrNotFound", err)
	}

	if err := svc.Submit(running.ID); err != nil {
		t.Fatal(err)
	}
	proc.waitStarted(t, 1)
	if err := svc.Submit(queued.ID); err != nil {
		t.Fatal(err)
	}

	if err := svc.Submit(running.ID); !errors.Is(err, task.ErrInvalidTransition) {
		t.Fatalf("submit processing task: error = %v, want ErrInvalidTransition", err)
	}
	if err := svc.Submit(queued.ID); !errors.Is(err, task.ErrInvalidTransition) {
		t.Fatalf("submit queued task twice: error = %v, want ErrInvalidTransition", err)
	}
	if _, err := svc.Process(queued.ID); !errors.Is(err, ErrTaskQueued) {
		t.Fatalf("synchronous Process of queued task: error = %v, want ErrTaskQueued", err)
	}
	mustState(t, svc, running.ID, task.StateProcessing)
	mustState(t, svc, queued.ID, task.StateQueued)

	close(proc.release)
	svc.StopWorkers()
	mustState(t, svc, running.ID, task.StateCompleted)
	mustState(t, svc, queued.ID, task.StateCompleted)

	if n := len(proc.started); n != 1 {
		t.Fatalf("processor ran %d extra times, want 1 (the queued task only)", n)
	}
}

func TestSubmit_CompletedTaskIsRejected(t *testing.T) {
	svc := newTestService(t)
	if err := svc.StartWorkers(2, 2); err != nil {
		t.Fatal(err)
	}
	defer svc.StopWorkers()

	tk := mustCreate(t, svc, "process me once")
	if _, err := svc.Process(tk.ID); err != nil {
		t.Fatal(err)
	}
	err := svc.Submit(tk.ID)
	var te *task.TransitionError
	if !errors.As(err, &te) || te.From != task.StateCompleted || te.To != task.StateQueued {
		t.Fatalf("error = %v, want completed -> queued transition error", err)
	}
}

func TestSubmit_QueueFull(t *testing.T) {
	proc := newGatedProcessor()
	svc := newServiceWith(t, proc)
	if err := svc.StartWorkers(1, 1); err != nil {
		t.Fatal(err)
	}
	a := mustCreate(t, svc, "task a")
	b := mustCreate(t, svc, "task b")
	c := mustCreate(t, svc, "task c")

	if err := svc.Submit(a.ID); err != nil {
		t.Fatal(err)
	}
	proc.waitStarted(t, 1)
	if err := svc.Submit(b.ID); err != nil {
		t.Fatalf("Submit(b): %v", err)
	}

	if err := svc.Submit(c.ID); !errors.Is(err, worker.ErrQueueFull) {
		t.Fatalf("Submit(c) error = %v, want worker.ErrQueueFull", err)
	}
	rejected := mustState(t, svc, c.ID, task.StatePending)
	if rejected.Result != nil {
		t.Fatalf("rejected task has a result: %+v", rejected.Result)
	}

	close(proc.release)
	proc.waitStarted(t, 1)
	if err := svc.Submit(c.ID); err != nil {
		t.Fatalf("Submit(c) after the queue freed up: %v", err)
	}
	svc.StopWorkers()

	for _, id := range []task.ID{a.ID, b.ID, c.ID} {
		mustState(t, svc, id, task.StateCompleted)
	}
}

func TestWorkers_ProcessorErrorAndPanicMarkFailed(t *testing.T) {
	svc := newServiceWith(t, panickingProcessor{})
	if err := svc.StartWorkers(1, 4); err != nil {
		t.Fatal(err)
	}
	bad := mustCreate(t, svc, "panic")
	good := mustCreate(t, svc, "still works")

	_ = svc.Submit(bad.ID)
	_ = svc.Submit(good.ID)
	svc.StopWorkers()

	failed := mustState(t, svc, bad.ID, task.StateFailed)
	if failed.Result != nil || !strings.Contains(failed.Err, ErrProcessorPanic.Error()) {
		t.Fatalf("failed task = %+v, want no result and a panic error", failed)
	}
	mustState(t, svc, good.ID, task.StateCompleted)

	errSvc := newServiceWith(t, failingProcessor{err: errors.New("engine down")})
	if err := errSvc.StartWorkers(2, 2); err != nil {
		t.Fatal(err)
	}
	tk := mustCreate(t, errSvc, "text")
	_ = errSvc.Submit(tk.ID)
	errSvc.StopWorkers()
	got := mustState(t, errSvc, tk.ID, task.StateFailed)
	if got.Err != "engine down" || got.Result != nil {
		t.Fatalf("got %+v, want failed task with error \"engine down\"", got)
	}
}

func TestStopWorkers_FinishesQueuedTasks(t *testing.T) {
	proc := newGatedProcessor()
	svc := newServiceWith(t, proc)
	if err := svc.StartWorkers(2, 10); err != nil {
		t.Fatal(err)
	}
	var ids []task.ID
	for i := range 8 {
		tk := mustCreate(t, svc, fmt.Sprintf("task number %d", i))
		if err := svc.Submit(tk.ID); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, tk.ID)
	}
	proc.waitStarted(t, 2)

	stopped := make(chan struct{})
	go func() {
		svc.StopWorkers()
		close(stopped)
	}()
	close(proc.release)

	select {
	case <-stopped:
	case <-time.After(testTimeout):
		t.Fatal("StopWorkers did not return")
	}
	for _, id := range ids {
		mustState(t, svc, id, task.StateCompleted)
	}
}

func TestSubmit_AfterStopIsRejected(t *testing.T) {
	svc := newTestService(t)
	if err := svc.StartWorkers(2, 2); err != nil {
		t.Fatal(err)
	}
	svc.StopWorkers()
	svc.StopWorkers()

	tk := mustCreate(t, svc, "too late")
	if err := svc.Submit(tk.ID); !errors.Is(err, worker.ErrPoolStopped) {
		t.Fatalf("error = %v, want worker.ErrPoolStopped", err)
	}
	mustState(t, svc, tk.ID, task.StatePending)

	if err := svc.StartWorkers(2, 2); !errors.Is(err, ErrWorkersAlreadyStarted) {
		t.Fatalf("restart: error = %v, want ErrWorkersAlreadyStarted", err)
	}
}

func TestStopWorkers_WithoutStartIsNoop(t *testing.T) {
	svc := newTestService(t)
	svc.StopWorkers()
}

func TestService_ConcurrentAccess(t *testing.T) {
	svc := newTestService(t)
	if err := svc.StartWorkers(4, 200); err != nil {
		t.Fatal(err)
	}

	const producers, perProducer = 8, 20
	var wg sync.WaitGroup
	created := make(chan task.Task, producers*perProducer)
	for p := range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perProducer {
				tk, err := svc.Create(fmt.Sprintf("Producer %d writes text %d.", p, i))
				if err != nil {
					t.Errorf("Create: %v", err)
					return
				}
				if err := svc.Submit(tk.ID); err != nil {
					t.Errorf("Submit(%s): %v", tk.ID, err)
				}
				created <- tk
			}
		}()
	}

	stopReaders := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				for _, tk := range svc.List() {
					got, err := svc.Get(tk.ID)
					if err != nil {
						t.Errorf("Get(%s): %v", tk.ID, err)
						return
					}
					if got.State == task.StateCompleted && got.Result == nil {
						t.Errorf("%s is completed but has no result", got.ID)
						return
					}
				}
			}
		}()
	}

	wg.Wait()
	svc.StopWorkers()
	close(stopReaders)
	readers.Wait()
	close(created)

	seen := make(map[task.ID]bool)
	for tk := range created {
		if seen[tk.ID] {
			t.Fatalf("duplicate task ID %s", tk.ID)
		}
		seen[tk.ID] = true
		got := mustState(t, svc, tk.ID, task.StateCompleted)
		if want := expectedResult(t, tk.Input); !got.Result.Equal(want) {
			t.Errorf("%s result = %+v, want %+v", tk.ID, *got.Result, want)
		}
	}
	if len(seen) != producers*perProducer {
		t.Fatalf("created %d tasks, want %d", len(seen), producers*perProducer)
	}
}
