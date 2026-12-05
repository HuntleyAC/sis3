package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/service"
	"sis-textanalyzer/internal/store"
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

func (p *gatedProcessor) ProcessContext(ctx context.Context, input string) (analyzer.Result, error) {
	p.started <- input
	select {
	case <-p.release:
		return analyzer.New().ProcessContext(ctx, input)
	case <-ctx.Done():
		return analyzer.Result{}, ctx.Err()
	}
}

func (p *gatedProcessor) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := range n {
		select {
		case <-p.started:
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d tasks started processing", i, n)
		}
	}
}

func newTestHandler(t *testing.T, proc service.Processor, cfg service.Config, submitTimeout time.Duration) (*service.Service, *Handler) {
	t.Helper()
	svc, err := service.New(store.NewMemoryStore(), proc)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.StopWorkers)
	return svc, NewHandler(svc, submitTimeout)
}

func do(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return doRequest(t, h, httptest.NewRequest(method, path, strings.NewReader(body)))
}

func doRequest(t *testing.T, h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	if req.Method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	var v T
	if err := json.NewDecoder(rec.Body).Decode(&v); err != nil {
		t.Fatalf("decode response body: %v", err)
	}
	return v
}

func mustStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, want, rec.Body.String())
	}
}

func createTask(t *testing.T, h http.Handler, text string) TaskResponse {
	t.Helper()
	body, err := json.Marshal(CreateRequest{Text: text})
	if err != nil {
		t.Fatal(err)
	}
	rec := do(t, h, http.MethodPost, "/tasks", string(body))
	mustStatus(t, rec, http.StatusAccepted)
	return decode[TaskResponse](t, rec)
}

func getTask(t *testing.T, h http.Handler, id string) TaskResponse {
	t.Helper()
	rec := do(t, h, http.MethodGet, "/tasks/"+id, "")
	mustStatus(t, rec, http.StatusOK)
	return decode[TaskResponse](t, rec)
}

func expectedResult(t *testing.T, input string) analyzer.Result {
	t.Helper()
	r, err := analyzer.New().Process(input)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func checkResult(t *testing.T, got *ResultResponse, want analyzer.Result) {
	t.Helper()
	if got == nil {
		t.Fatal("result is missing")
	}
	if got.Characters != want.Characters || got.Words != want.Words || got.UniqueWords != want.UniqueWords ||
		got.Sentences != want.Sentences || got.AvgWordLength != want.AvgWordLength || len(got.TopWords) != len(want.TopWords) {
		t.Fatalf("result = %+v, want %+v", *got, want)
	}
	for i, w := range want.TopWords {
		if got.TopWords[i] != (WordResponse{Word: w.Word, Count: w.Count}) {
			t.Fatalf("top_words[%d] = %+v, want %+v", i, got.TopWords[i], w)
		}
	}
}

func TestCreateTask_Accepted(t *testing.T) {
	_, h := newTestHandler(t, analyzer.New(), service.Config{Workers: 1, QueueCapacity: 4}, time.Second)

	rec := do(t, h, http.MethodPost, "/tasks", `{"text": "Hello world. Hello Go!"}`)
	mustStatus(t, rec, http.StatusAccepted)
	resp := decode[TaskResponse](t, rec)

	if resp.ID == "" {
		t.Fatal("response has no task id")
	}
	if resp.Status != "queued" {
		t.Fatalf("status = %q, want queued", resp.Status)
	}
	if resp.Result != nil || resp.Error != "" {
		t.Fatalf("new task has result/error: %+v", resp)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/"+resp.ID {
		t.Fatalf("Location = %q, want /tasks/%s", loc, resp.ID)
	}
}

func TestCreateTask_InvalidRequests(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus int
		wantErr    string
	}{
		{"empty body", "", http.StatusBadRequest, "malformed JSON"},
		{"broken JSON", `{"text": "abc"`, http.StatusBadRequest, "malformed JSON"},
		{"not an object", `["text"]`, http.StatusBadRequest, "malformed JSON"},
		{"wrong field type", `{"text": 42}`, http.StatusBadRequest, "malformed JSON"},
		{"unknown field", `{"text": "a", "lang": "en"}`, http.StatusBadRequest, "malformed JSON"},
		{"two objects", `{"text": "a"} {"text": "b"}`, http.StatusBadRequest, "single JSON object"},
		{"missing text", `{}`, http.StatusUnprocessableEntity, analyzer.ErrEmptyInput.Error()},
		{"whitespace text", `{"text": "   "}`, http.StatusUnprocessableEntity, analyzer.ErrEmptyInput.Error()},
		{"no words", `{"text": "?!... ---"}`, http.StatusUnprocessableEntity, analyzer.ErrNoWords.Error()},
		{"too long", `{"text": "` + strings.Repeat("a", analyzer.DefaultMaxLen+1) + `"}`, http.StatusUnprocessableEntity, analyzer.ErrInputTooLong.Error()},
		{"body too large", `{"text": "` + strings.Repeat("a", MaxBodyBytes) + `"}`, http.StatusRequestEntityTooLarge, "too large"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc, h := newTestHandler(t, analyzer.New(), service.Config{Workers: 1, QueueCapacity: 1}, time.Second)

			rec := do(t, h, http.MethodPost, "/tasks", tc.body)
			mustStatus(t, rec, tc.wantStatus)
			resp := decode[ErrorResponse](t, rec)
			if !strings.Contains(resp.Error, tc.wantErr) {
				t.Fatalf("error = %q, want it to contain %q", resp.Error, tc.wantErr)
			}
			if n := len(svc.List()); n != 0 {
				t.Fatalf("store has %d tasks after a rejected request, want 0", n)
			}
		})
	}
}

func TestGetTask_Completed(t *testing.T) {
	svc, h := newTestHandler(t, analyzer.New(), service.Config{Workers: 2, QueueCapacity: 4}, time.Second)
	const input = "Привет, мир! Привет."

	created := createTask(t, h, input)
	svc.StopWorkers()

	got := getTask(t, h, created.ID)
	if got.ID != created.ID || got.Status != "completed" || got.Error != "" {
		t.Fatalf("task = %+v, want completed task %s without error", got, created.ID)
	}
	checkResult(t, got.Result, expectedResult(t, input))
}

func TestGetTask_NotFound(t *testing.T) {
	_, h := newTestHandler(t, analyzer.New(), service.Config{Workers: 1, QueueCapacity: 1}, time.Second)

	rec := do(t, h, http.MethodGet, "/tasks/task-404", "")
	mustStatus(t, rec, http.StatusNotFound)
	if resp := decode[ErrorResponse](t, rec); !strings.Contains(resp.Error, "task not found") {
		t.Fatalf("error = %q, want it to mention task not found", resp.Error)
	}
}

func TestRoutes_WrongMethodAndPath(t *testing.T) {
	_, h := newTestHandler(t, analyzer.New(), service.Config{Workers: 1, QueueCapacity: 1}, time.Second)

	tests := []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/tasks", http.StatusMethodNotAllowed},
		{http.MethodDelete, "/tasks/task-1", http.StatusMethodNotAllowed},
		{http.MethodGet, "/unknown", http.StatusNotFound},
	}
	for _, tc := range tests {
		if rec := do(t, h, tc.method, tc.path, ""); rec.Code != tc.want {
			t.Errorf("%s %s: status = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}
}

func TestHTTP_ProcessingIsAsynchronous(t *testing.T) {
	proc := newGatedProcessor()
	svc, h := newTestHandler(t, proc, service.Config{Workers: 1, QueueCapacity: 4}, time.Second)
	const input = "Processed by a worker, not by the handler."

	created := createTask(t, h, input)
	proc.waitStarted(t, 1)

	running := getTask(t, h, created.ID)
	if running.Status != "processing" || running.Result != nil {
		t.Fatalf("task while the worker is busy = %+v, want processing without result", running)
	}

	close(proc.release)
	svc.StopWorkers()
	done := getTask(t, h, created.ID)
	if done.Status != "completed" {
		t.Fatalf("status = %q, want completed", done.Status)
	}
	checkResult(t, done.Result, expectedResult(t, input))
}

func TestHTTP_ConcurrentRequests(t *testing.T) {
	svc, h := newTestHandler(t, analyzer.New(), service.Config{Workers: 4, QueueCapacity: 200}, time.Second)
	srv := httptest.NewServer(h)
	defer srv.Close()

	const clients, perClient = 10, 10
	type created struct{ id, input string }
	results := make(chan created, clients*perClient)
	var wg sync.WaitGroup
	for c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perClient {
				input := fmt.Sprintf("Client %d sends text %d.", c, i)
				body, _ := json.Marshal(CreateRequest{Text: input})
				resp, err := srv.Client().Post(srv.URL+"/tasks", "application/json", strings.NewReader(string(body)))
				if err != nil {
					t.Errorf("POST: %v", err)
					return
				}
				var tr TaskResponse
				err = json.NewDecoder(resp.Body).Decode(&tr)
				resp.Body.Close()
				if resp.StatusCode != http.StatusAccepted || err != nil {
					t.Errorf("POST status = %d, decode error = %v", resp.StatusCode, err)
					return
				}
				results <- created{tr.ID, input}

				get, err := srv.Client().Get(srv.URL + "/tasks/" + tr.ID)
				if err != nil {
					t.Errorf("GET: %v", err)
					return
				}
				get.Body.Close()
				if get.StatusCode != http.StatusOK {
					t.Errorf("GET %s status = %d, want 200", tr.ID, get.StatusCode)
				}
			}
		}()
	}
	wg.Wait()
	close(results)
	svc.StopWorkers()

	seen := make(map[string]bool)
	for c := range results {
		if seen[c.id] {
			t.Fatalf("duplicate task id %s", c.id)
		}
		seen[c.id] = true
		got := getTask(t, h, c.id)
		if got.Status != "completed" {
			t.Fatalf("%s status = %q, want completed", c.id, got.Status)
		}
		checkResult(t, got.Result, expectedResult(t, c.input))
	}
	if len(seen) != clients*perClient {
		t.Fatalf("created %d tasks, want %d", len(seen), clients*perClient)
	}
}

func fillQueue(t *testing.T, h http.Handler, proc *gatedProcessor) {
	t.Helper()
	createTask(t, h, "running task")
	proc.waitStarted(t, 1)
	createTask(t, h, "waiting task")
}

func TestCreateTask_QueueFull(t *testing.T) {
	proc := newGatedProcessor()
	svc, h := newTestHandler(t, proc, service.Config{Workers: 1, QueueCapacity: 1}, 20*time.Millisecond)
	defer close(proc.release)
	fillQueue(t, h, proc)

	rec := do(t, h, http.MethodPost, "/tasks", `{"text": "no room for me"}`)
	mustStatus(t, rec, http.StatusServiceUnavailable)
	if ra := rec.Header().Get("Retry-After"); ra == "" {
		t.Fatal("503 response has no Retry-After header")
	}
	if resp := decode[ErrorResponse](t, rec); !strings.Contains(resp.Error, "queue is full") {
		t.Fatalf("error = %q, want it to mention a full queue", resp.Error)
	}
	if n := len(svc.List()); n != 2 {
		t.Fatalf("store has %d tasks, want 2: a rejected task must not be stored", n)
	}
}

func TestCreateTask_WaitsForFreeSlot(t *testing.T) {
	proc := newGatedProcessor()
	_, h := newTestHandler(t, proc, service.Config{Workers: 1, QueueCapacity: 1}, testTimeout)
	fillQueue(t, h, proc)

	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- do(t, h, http.MethodPost, "/tasks", `{"text": "wait for a slot"}`) }()

	proc.release <- struct{}{}
	select {
	case rec := <-result:
		mustStatus(t, rec, http.StatusAccepted)
	case <-time.After(testTimeout):
		t.Fatal("POST did not finish after a queue slot became free")
	}
	close(proc.release)
}

func TestCreateTask_CanceledRequestCreatesNothing(t *testing.T) {
	proc := newGatedProcessor()
	svc, h := newTestHandler(t, proc, service.Config{Workers: 1, QueueCapacity: 1}, 0)
	defer close(proc.release)
	fillQueue(t, h, proc)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/tasks", strings.NewReader(`{"text": "client left"}`))
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- doRequest(t, h, req) }()
	cancel()

	select {
	case rec := <-result:
		mustStatus(t, rec, http.StatusServiceUnavailable)
	case <-time.After(testTimeout):
		t.Fatal("handler did not return after the request was canceled")
	}
	if n := len(svc.List()); n != 2 {
		t.Fatalf("store has %d tasks, want 2", n)
	}
}

func TestCreateTask_RequestContextDoesNotCancelProcessing(t *testing.T) {
	proc := newGatedProcessor()
	svc, h := newTestHandler(t, proc, service.Config{Workers: 1, QueueCapacity: 1}, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/tasks", strings.NewReader(`{"text": "keep going"}`))
	rec := doRequest(t, h, req)
	mustStatus(t, rec, http.StatusAccepted)
	created := decode[TaskResponse](t, rec)

	proc.waitStarted(t, 1)
	cancel()
	close(proc.release)
	svc.StopWorkers()

	if got := getTask(t, h, created.ID); got.Status != "completed" {
		t.Fatalf("status = %q, want completed: the request context must not cancel an accepted task", got.Status)
	}
}

func TestHTTP_TaskTimeoutIsReported(t *testing.T) {
	proc := newGatedProcessor()
	svc, h := newTestHandler(t, proc, service.Config{Workers: 1, QueueCapacity: 1, TaskTimeout: 20 * time.Millisecond}, time.Second)

	created := createTask(t, h, "this one is too slow")
	proc.waitStarted(t, 1)
	svc.StopWorkers()

	got := getTask(t, h, created.ID)
	if got.Status != "failed" || got.Result != nil {
		t.Fatalf("task = %+v, want failed without result", got)
	}
	if !strings.Contains(got.Error, service.ErrTaskTimeout.Error()) {
		t.Fatalf("error = %q, want it to contain %q", got.Error, service.ErrTaskTimeout)
	}
}

func TestCreateTask_AfterShutdownStarted(t *testing.T) {
	svc, h := newTestHandler(t, analyzer.New(), service.Config{Workers: 1, QueueCapacity: 1}, time.Second)
	svc.StopAccepting()

	rec := do(t, h, http.MethodPost, "/tasks", `{"text": "too late"}`)
	mustStatus(t, rec, http.StatusServiceUnavailable)
	if resp := decode[ErrorResponse](t, rec); !strings.Contains(resp.Error, "shutting down") {
		t.Fatalf("error = %q, want it to mention shutdown", resp.Error)
	}
	if n := len(svc.List()); n != 0 {
		t.Fatalf("store has %d tasks, want 0", n)
	}
}
