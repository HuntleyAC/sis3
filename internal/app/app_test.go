package app

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/api"
	"sis-textanalyzer/internal/service"
	"sis-textanalyzer/internal/store"
	"sis-textanalyzer/internal/task"
)

const testTimeout = 2 * time.Second

type gatedProcessor struct {
	started chan string
	release chan struct{}
}

func (p *gatedProcessor) Validate(input string) error { return analyzer.New().Validate(input) }

func (p *gatedProcessor) ProcessContext(ctx context.Context, input string) (analyzer.Result, error) {
	p.started <- input
	select {
	case <-p.release:
		return analyzer.New().ProcessContext(ctx, input)
	case <-ctx.Done():
		return analyzer.Result{}, ctx.Err()
	}
}

type running struct {
	app     *App
	svc     *service.Service
	proc    *gatedProcessor
	url     string
	served  chan error
	release func()
}

func startApp(t *testing.T, workers, queue int) *running {
	t.Helper()
	proc := &gatedProcessor{started: make(chan string, 100), release: make(chan struct{})}
	svc, err := service.New(store.NewMemoryStore(), proc)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(service.Config{Workers: workers, QueueCapacity: queue}); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := New(svc, time.Second)
	r := &running{app: a, svc: svc, proc: proc, url: "http://" + l.Addr().String(), served: make(chan error, 1)}
	released := false
	r.release = func() {
		if !released {
			released = true
			close(proc.release)
		}
	}
	t.Cleanup(func() {
		r.release()
		svc.StopWorkers()
	})
	go func() { r.served <- a.Serve(l) }()
	return r
}

func (r *running) post(t *testing.T, text string) (int, api.TaskResponse) {
	t.Helper()
	body, _ := json.Marshal(api.CreateRequest{Text: text})
	resp, err := http.Post(r.url+"/tasks", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("POST /tasks: %v", err)
	}
	defer resp.Body.Close()
	var tr api.TaskResponse
	_ = json.NewDecoder(resp.Body).Decode(&tr)
	return resp.StatusCode, tr
}

func (r *running) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := range n {
		select {
		case <-r.proc.started:
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d tasks started", i, n)
		}
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testTimeout):
		t.Fatalf("%s did not happen", what)
	}
}

func TestShutdown_Graceful(t *testing.T) {
	r := startApp(t, 1, 4)

	var ids []task.ID
	for _, text := range []string{"first", "second", "third"} {
		code, tr := r.post(t, text)
		if code != http.StatusAccepted {
			t.Fatalf("POST status = %d, want 202", code)
		}
		ids = append(ids, task.ID(tr.ID))
	}
	r.waitStarted(t, 1)

	shutdownErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		shutdownErr <- r.app.Shutdown(ctx)
	}()
	waitClosed(t, r.svc.Stopping(), "shutdown start")

	rec := httptest.NewRecorder()
	r.app.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text": "too late"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST during shutdown: status = %d, want 503", rec.Code)
	}

	select {
	case err := <-r.served:
		if err != nil {
			t.Fatalf("Serve returned %v, want nil after Shutdown", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Serve did not return after Shutdown")
	}
	if _, err := http.Get(r.url + "/tasks/" + string(ids[0])); err == nil {
		t.Fatal("server still accepts connections after shutdown started")
	}
	select {
	case err := <-shutdownErr:
		t.Fatalf("Shutdown returned %v before accepted tasks finished", err)
	default:
	}

	r.release()
	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Shutdown did not return")
	}
	waitClosed(t, r.svc.WorkersDone(), "worker exit")

	for _, id := range ids {
		got, err := r.svc.Get(id)
		if err != nil || got.State != task.StateCompleted {
			t.Fatalf("%s = %+v, %v; want completed: accepted tasks must finish during shutdown", id, got, err)
		}
	}
	if n := len(r.svc.List()); n != 3 {
		t.Fatalf("store has %d tasks, want 3", n)
	}
}

func TestShutdown_Timeout(t *testing.T) {
	r := startApp(t, 1, 4)
	var ids []task.ID
	for _, text := range []string{"stuck", "queued"} {
		code, tr := r.post(t, text)
		if code != http.StatusAccepted {
			t.Fatalf("POST status = %d, want 202", code)
		}
		ids = append(ids, task.ID(tr.ID))
	}
	r.waitStarted(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := r.app.Shutdown(ctx)
	if !errors.Is(err, service.ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown error = %v, want ErrShutdownTimeout and context.DeadlineExceeded", err)
	}
	waitClosed(t, r.svc.WorkersDone(), "worker exit after timeout")

	for _, id := range ids {
		got, err := r.svc.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != task.StateFailed || got.Result != nil || !strings.Contains(got.Err, service.ErrTaskCanceled.Error()) {
			t.Fatalf("%s = %+v, want failed with %q and no result", id, got, service.ErrTaskCanceled)
		}
	}
}
