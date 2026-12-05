# SIS — Text Analyzer (Checkpoints 1–3)

A small, in-memory Go application. You give it a piece of text and it computes statistics about it: word count, unique words, sentences, average word length and the most frequent words.

The work is modeled as **tasks**. Each task has a unique ID, an input text, a lifecycle state and, once processed, a result. Tasks are validated when created, stored in memory and protected by a state machine that rejects invalid operations.

Checkpoint 2 adds **concurrent processing**: tasks are submitted to a bounded queue and analyzed by a fixed pool of worker goroutines. `Submit` returns immediately; a worker processes the task later. The synchronous `Process` from Checkpoint 1 still works.

Checkpoint 3 adds an **HTTP API** (`net/http`), **context-based cancellation and timeouts**, and **graceful shutdown** of the HTTP server and the worker pool.

Built for the KBTU *Golang Fall 2026* SIS project: Checkpoint 1 (Core Go), Checkpoint 2 (Concurrent Processing), Checkpoint 3 (Application Integration).

## Requirements

- Go **1.27** or newer
- No external dependencies, databases or services. Only the standard library is used.

## HTTP server (Checkpoint 3)

### Build and run

```sh
go build -o textanalyzer-server ./cmd/server
./textanalyzer-server -addr :8080

# or without building
go run ./cmd/server -addr :8080 -workers 3 -queue 16
```

Stop the server with `Ctrl+C` (SIGINT) or `kill <pid>` (SIGTERM). This starts the graceful shutdown described below.

| Flag                | Default | Meaning                                                        |
|---------------------|---------|----------------------------------------------------------------|
| `-addr`             | `:8080` | HTTP listen address                                            |
| `-workers N`        | 3       | number of worker goroutines (≥ 1)                              |
| `-queue N`          | 16      | capacity of the task queue (≥ 1)                               |
| `-top N`            | 5       | how many most frequent words a result contains (≥ 1)           |
| `-task-timeout`     | `5s`    | time limit for processing one task (`0` = no limit)            |
| `-submit-timeout`   | `200ms` | how long `POST /tasks` waits for a free queue slot (`0` = wait until the client gives up) |
| `-shutdown-timeout` | `10s`   | time limit for the whole graceful shutdown                     |

Exit code: `0` after a clean shutdown, `1` if the server failed or the shutdown deadline expired, `2` for invalid flags.

### Endpoints

#### `POST /tasks` — create a task

Request body: one JSON object with a single field `text`. Unknown fields are rejected.

```sh
curl -i -X POST localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"text": "Hello world. Hello Go!"}'
```

```http
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/task-1

{"id":"task-1","status":"queued"}
```

The handler validates the text, creates the task, puts it into the worker queue and answers **without waiting for the analysis**.

#### `GET /tasks/{id}` — get a task

```sh
curl localhost:8080/tasks/task-1
```

```json
{
  "id": "task-1",
  "status": "completed",
  "result": {
    "characters": 22,
    "words": 4,
    "unique_words": 3,
    "sentences": 2,
    "avg_word_length": 4.25,
    "top_words": [
      {"word": "hello", "count": 2},
      {"word": "go", "count": 1},
      {"word": "world", "count": 1}
    ]
  }
}
```

`status` is one of `queued`, `processing`, `completed`, `failed`. `result` is present only for `completed` tasks. A `failed` task has an `error` field instead, for example:

```json
{"id":"task-7","status":"failed","error":"task processing timed out: context deadline exceeded"}
```

#### Status codes

| Situation                                                          | Status | Body |
|--------------------------------------------------------------------|--------|------|
| task accepted                                                      | `202 Accepted` + `Location` | `{"id","status"}` |
| task found                                                         | `200 OK` | task JSON |
| malformed JSON, wrong field type, unknown field, more than one object | `400 Bad Request` | `{"error":"malformed JSON: ..."}` |
| body larger than 64 KB                                             | `413 Request Entity Too Large` | `{"error": ...}` |
| text fails validation (empty, no words, longer than 10 000 characters) | `422 Unprocessable Entity` | `{"error":"create task: input is empty"}` |
| task does not exist                                                | `404 Not Found` | `{"error":"get task: task not found: \"task-99\""}` |
| queue full, server shutting down, or request canceled before the task was accepted | `503 Service Unavailable` + `Retry-After: 1` | `{"error": ...}` |
| wrong method (`GET /tasks`, `DELETE /tasks/x`)                     | `405 Method Not Allowed` (from `http.ServeMux`) | |

All JSON responses have `Content-Type: application/json`. A task that got `400`, `413`, `422` or `503` is **not stored**: there is nothing to `GET` afterwards.

### How the HTTP API uses the worker pool

```text
POST /tasks ──► decode + validate JSON (handler)
                 │
                 ▼
     Service.CreateAndSubmit(ctx, text)
        1. pool closing?  → 503, nothing created
        2. Create         → store: pending
        3. SubmitContext  → store: pending → queued, then
                            Pool.SubmitWait(ctx, id)   waits for a free slot,
                                                       at most -submit-timeout
           failed?        → rollback to pending and Delete the task → 503
                 │
                 ▼  202 Accepted {"id","status":"queued"}
     queue: chan task.ID ──► worker ──► store: queued → processing → completed / failed

GET /tasks/{id} ──► Service.Get(id) ──► copy of the stored task ──► 200 / 404
```

- Handlers never run the analyzer. They only put the task ID into the existing bounded queue and return; the worker pool from Checkpoint 2 does the work.
- Every request runs in its own goroutine (`net/http` does this). They share only the `Service`, which is already safe for concurrent use: the store has a `sync.RWMutex`, state changes go through the atomic `Update`, the ID counter is an `atomic.Int64`, and the queue is a channel.
- **Full queue.** The CLI (Checkpoint 2) still uses the non-blocking `Submit`. HTTP uses `SubmitContext`, which implements *"wait, but not forever"* (Week 9, backpressure): it waits for a free slot with `select { case queue <- id: … case <-ctx.Done(): … }`. If no slot frees up within `-submit-timeout`, the client gets `503` with `Retry-After`. The queue can never grow above its capacity.
- JSON types (`api.TaskResponse`, `api.ResultResponse`, …) are separate from the domain types, so `task.Task` and `analyzer.Result` have no `json` tags and the API format can change without touching the domain.

### Cancellation and timeouts

There are three contexts, and each one has a clear owner:

| Context | Created in | Used for | What happens when it is done |
|---|---|---|---|
| **request context** `r.Context()` + `context.WithTimeout(-submit-timeout)` | `api.createTask` | waiting for a free queue slot (`Pool.SubmitWait`) | the task was **not** accepted: it is removed from the store, the client gets `503` (or nothing, if it already disconnected) |
| **worker base context** `context.WithCancel(context.Background())` | `Service.Start` | parent of all task contexts | cancelled by `Shutdown` when its deadline expires, and after the workers stop |
| **task context** `context.WithTimeout(base, -task-timeout)` | `Service.processQueued`, one per task | passed to `Processor.ProcessContext` | the task becomes `failed` with `ErrTaskTimeout` / `ErrTaskCanceled` |

Rules that keep the states consistent:

- **The request context never reaches the worker.** The base context is made from `context.Background()`, not from a request. Once a task is accepted (`202`), the client can disconnect and the task still finishes. Test: `TestCreateTask_RequestContextDoesNotCancelProcessing`.
- **A canceled or timed-out task is never `completed`.** After the processor returns, `execute` checks `ctx.Err()`. If the context is done, the task is marked `failed` even if the processor ignored the context and returned a result. Test: `TestTaskTimeout_ProcessorIgnoringContextIsNotCompleted`.
- **Tasks don't start on a dead context.** `runProcessor` checks `ctx.Err()` before calling the processor, so queued tasks are failed quickly after a cancel.
- **The analyzer stops early.** `TextAnalyzer.ProcessContext` checks `ctx.Err()` between its steps (validation, tokenizing, counting). `Process(input)` from Checkpoint 1 is still there and just calls `ProcessContext(context.Background(), input)`.
- **No goroutine leaks.** Processing runs inside the worker goroutine; no extra goroutine is started per task or per request, so there is nothing left behind when a context expires. Every `WithTimeout` / `WithCancel` has its `cancel` called (`defer cancel()`), as `go vet` checks.
- **A rejected submission leaves no trace.** If `SubmitContext` fails, the task goes back `queued → pending` and `CreateAndSubmit` deletes it, so no task is stuck in `queued` without being in the channel.

### Graceful shutdown

`cmd/server` uses `signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)`. When a signal arrives, `run` creates one deadline, `context.WithTimeout(context.Background(), -shutdown-timeout)`, and calls `App.Shutdown(ctx)`:

1. **Stop accepting new tasks:** `Service.StopAccepting()` → `Pool.Close()` closes the `quit` channel. From now on `CreateAndSubmit` returns `worker.ErrPoolStopped` (`503`) without creating a task, and handlers that were waiting for a queue slot wake up immediately.
2. **Stop the HTTP server:** `http.Server.Shutdown(ctx)` closes the listener and waits for running requests. If the deadline expires, `Close()` drops the remaining connections.
3. **Let accepted tasks finish:** `Pool.Close()` closed the queue channel under the pool's write lock. Workers run `for id := range queue`, so they still take every ID that is already in the buffer.
4. **Workers terminate:** when the closed channel is empty, `range` ends and each worker returns (`wg.Done()`). A closer goroutine (`wg.Wait(); close(done)`) closes `Pool.Done()`.
5. **Wait, with a timeout:** `Service.Shutdown(ctx)` waits with `select { case <-pool.done: case <-ctx.Done(): }`, so it can never wait forever.
6. **Deadline expired:** `Shutdown` cancels the worker base context and returns `ErrShutdownTimeout` (wrapping `context.DeadlineExceeded`). The running task sees `ctx.Done()` and becomes `failed` (`ErrTaskCanceled`). The rest of the queue is marked `failed` without running. The program logs the timeout and exits with code `1`. Completing all accepted tasks is not guaranteed in this case, as the spec says.

Why there is no `send on closed channel` panic: senders hold the pool's **read** lock while sending and first check `quit`; `Close` closes `quit` first (so waiting senders leave), then takes the **write** lock (so no sender is inside) and only then closes the queue. `Close` runs once thanks to `atomic.Bool.CompareAndSwap`, so calling it again or at the same time is safe.

## CLI (Checkpoints 1–2)

The command-line tool from the previous checkpoints still works and uses the same service and worker pool.

```sh
# Analyze one or more texts; each argument becomes a separate task processed by the worker pool
go run ./cmd/textanalyzer "Hello world. Hello Go!" "Привет, мир! Привет."

# One worker and a queue of one: shows what happens when the queue is full
go run ./cmd/textanalyzer -workers 1 -queue 1 a b c d e

# Analyze standard input as a single task
echo "Go is simple. Go is fast! Is it fun? Yes." | go run ./cmd/textanalyzer -top 3

# Also try to process each completed task a second time (shows lifecycle enforcement)
go run ./cmd/textanalyzer -reprocess "Process me once."
```

Flags:

| Flag         | Default | Meaning                                                     |
|--------------|---------|-------------------------------------------------------------|
| `-top N`     | 5       | how many most frequent words to show (must be ≥ 1)          |
| `-reprocess` | false   | try to process completed tasks again and print the rejection |
| `-workers N` | 3       | number of worker goroutines (must be ≥ 1)                   |
| `-queue N`   | 16      | capacity of the task queue (must be ≥ 1)                    |

Example output:

```text
$ go run ./cmd/textanalyzer -reprocess "Hello world. Hello Go!" "   "
input #2 rejected: create task: input is empty
task-1 [completed]
  input:        "Hello world. Hello Go!"
  characters:   22
  words:        4 (unique: 3)
  sentences:    2
  avg word len: 4.25
  top words:    hello (2), go (1), world (1)
  reprocess:    rejected (process task task-1: invalid state transition: completed -> processing)
```

The CLI creates every task, submits it to the worker pool, then stops the pool (which waits until all accepted tasks are finished) and prints all tasks. A task rejected because the queue is full stays `pending` and is printed as such.

The exit code is `0` if every input was analyzed, `1` if any input was rejected, could not be submitted or failed, and `2` for invalid flags.

## How to test

```sh
gofmt -l .        # prints nothing when all files are formatted
go vet ./...
go test ./...
go test -race ./...  # the same tests with the race detector
go test -v ./...     # verbose, lists every test case

go test -v -run 'TestShutdown' ./internal/app/      # only the graceful-shutdown tests
go test -race -count=10 ./...                       # repeat to catch flaky concurrency
```

The HTTP tests use `net/http/httptest` (`NewRecorder` for single requests, `NewServer` for the concurrent test), and the shutdown tests use a real TCP listener on `127.0.0.1:0`.

## The task

| Field    | Type               | Description                                             |
|----------|--------------------|---------------------------------------------------------|
| `ID`     | `task.ID`          | unique, sequential ID: `task-1`, `task-2`, …            |
| `Input`  | `string`           | the text to analyze                                     |
| `State`  | `task.State`       | current lifecycle state                                 |
| `Result` | `*analyzer.Result` | analysis result; `nil` until the task is completed      |
| `Err`    | `string`           | failure reason; set only when the task is `failed`      |

### Result

| Field           | Meaning                                                                       |
|-----------------|-------------------------------------------------------------------------------|
| `Characters`    | number of Unicode characters (runes), including spaces and punctuation         |
| `Words`         | number of words                                                               |
| `UniqueWords`   | number of distinct words (case-insensitive)                                   |
| `Sentences`     | number of sentences                                                           |
| `AvgWordLength` | average word length in characters, rounded to 2 decimal places                |
| `TopWords`      | the N most frequent words, sorted by count (desc), then alphabetically (asc)  |

Text processing rules:

- A **word** is a run of Unicode letters and digits, so Cyrillic and Kazakh text works. Apostrophes inside a word (`don't`, `don’t`) and decimal separators inside a number (`3.14`, `1,000`) stay part of the word. Words are compared case-insensitively.
- A **sentence** is a run of text that contains at least one word and ends with `.`, `!`, `?`, `…` or the end of the text. Repeated terminators (`?!`, `...`) end only one sentence, and the dot in `3.14` does not end a sentence.
- Ties in `TopWords` are broken alphabetically, so the result is fully **deterministic**.

### Validation rules

A task is created only if its input passes all of these checks. Otherwise `Create` returns an error and nothing is stored.

| Rule                                   | Error                      | Why                                    |
|----------------------------------------|----------------------------|----------------------------------------|
| Input must be valid UTF-8              | `analyzer.ErrInvalidUTF8`  | the analyzer works with Unicode text   |
| Input must not be empty or only spaces | `analyzer.ErrEmptyInput`   | there is nothing to analyze            |
| At most 10 000 characters              | `analyzer.ErrInputTooLong` | keeps processing of one task bounded   |
| Must contain at least one word         | `analyzer.ErrNoWords`      | `"!!! ..."` has no words, so word statistics are meaningless |

## Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: Create (input valid)
    pending --> queued: Submit (accepted by the queue)
    queued --> pending: Submit rolled back (queue full / pool stopped)
    queued --> processing: a worker takes the task
    pending --> processing: Process (synchronous, Checkpoint 1)
    processing --> completed: analysis succeeded
    processing --> failed: analysis returned an error or panicked
    completed --> [*]
    failed --> [*]
```

| State        | Meaning                                         | Allowed next states        |
|--------------|-------------------------------------------------|----------------------------|
| `pending`    | created and validated, not submitted            | `queued`, `processing`     |
| `queued`     | accepted for processing, waiting in the queue   | `processing`, `pending`    |
| `processing` | a worker (or `Process`) is analyzing it         | `completed`, `failed`      |
| `completed`  | analyzed successfully, `Result` is set          | none (terminal)            |
| `failed`     | analysis failed, `Err` is set                   | none (terminal)            |

`queued → pending` is used only inside `Submit`, to undo the `queued` mark when the queue rejects the task. Who may do which transition:

- `Submit` moves `pending → queued`. Submitting a task that is `queued`, `processing`, `completed` or `failed` returns a `*task.TransitionError` (duplicate submission).
- A worker moves `queued → processing`.
- The synchronous `Process` moves `pending → processing` only. On a `queued` task it returns `service.ErrTaskQueued`, so it can't steal a task that a worker is about to take.

Any other transition is rejected with a `*task.TransitionError`, which wraps `task.ErrInvalidTransition`, and the task stays unchanged. In particular, **processing a completed task again is invalid**. Analysis is deterministic, so reprocessing could never produce a different result. The transition table is in [internal/task/task.go](internal/task/task.go).

With the real analyzer, input that passed validation never fails, so `failed` is reached only when a `Processor` returns an error or panics. The tests demonstrate both with fake processors. A panic inside the processor is recovered, turned into `service.ErrProcessorPanic` and stored as a `failed` task, so one bad task doesn't kill the worker or the program.

## Concurrency design

```text
 Create ──► store: pending
                │
 Submit ──► store: pending → queued      (atomic, under the store lock)
                │
                ▼
     ┌─────────────────────────┐
     │ queue: chan task.ID     │  buffered, capacity = -queue (default 16)
     └─────────────────────────┘
          │        │        │
          ▼        ▼        ▼
      worker 1  worker 2  worker 3       fixed number = -workers (default 3)
          │        │        │
          ├─ store: queued → processing  (atomic)
          ├─ analyzer.Process(input)     (no lock held)
          └─ store: processing → completed / failed  (atomic)
```

### Worker pool ([internal/worker/pool.go](internal/worker/pool.go))

`worker.Pool[T]` is a small generic pool: a buffered channel `queue chan T` and a fixed number of goroutines started by `worker.Start(workers, capacity, handle)`. Every worker runs `for item := range queue { handle(item) }`, so it stays alive and keeps taking tasks until the channel is closed and empty. The service uses `Pool[task.ID]`: only the ID travels through the channel, the task itself stays in the store.

### Submitting and a full queue

`Service.Submit(id)`:

1. marks the task `pending → queued` with one atomic `store.Update`. If the task is not `pending`, the call fails here and nothing is sent to the queue;
2. calls `Pool.Submit(id)`, which sends the ID with a **non-blocking** `select { case queue <- id: … default: … }`;
3. if the pool rejects the ID, rolls the task back `queued → pending` and returns the error.

**When the queue is full, `Submit` rejects the task** (option A of the spec) and returns `worker.ErrQueueFull`. It never blocks and never starts extra goroutines. The task is back in `pending`, never marked `processing`, and can be submitted again later. The queue can never grow above its capacity because it is a buffered channel of fixed size.

### What is shared and how it is protected

| Shared data | Who uses it | Protection |
|---|---|---|
| `MemoryStore.tasks` (map) and `order` (slice) | `Create`, `Get`, `List`, `Submit`, all workers | `sync.RWMutex`: `Get`/`List` take the read lock, `Save`/`Update` the write lock |
| Fields of a stored `Task` (`State`, `Result`, `Err`) | same | tasks are stored as values and every read returns a deep copy (`Clone`), so nobody outside the store holds a pointer into it |
| Read-check-write of a task's state | `Submit`, workers, `Process` | `MemoryStore.Update(id, fn)` runs `fn` on a copy **under the write lock** and saves it only if `fn` returns `nil`. "Check state, then change it" is therefore one atomic step |
| Task ID counter | concurrent `Create` | `atomic.Int64` |
| sends on `queue` vs. closing it | `Submit`, `SubmitWait`, `Close` / `Stop` | `Pool.mu` (`sync.RWMutex`): senders take the read lock, `Close` takes the write lock before `close(queue)`; the `quit` channel tells everyone that closing has started; `atomic.Bool` makes `Close` run once |
| `Service.cancel` (worker base context) | `Start`, `Shutdown`, `StopWorkers` | `Service.mu` (`sync.Mutex`) |
| `Service.pool` pointer | `StartWorkers`, `Submit`, `StopWorkers` | `Service.mu` (`sync.Mutex`) |

**Why one task is never processed by two workers at the same time:** a task gets into the channel only after a successful `pending → queued` transition, and that transition is possible only once. A worker starts only after a successful `queued → processing` transition. Both are done inside `Update`, so two goroutines can't both see `pending` and both move on. `TestUpdate_IsAtomic` starts 50 goroutines that race for the same transition and checks that exactly one wins.

**No lock is held while a task is analyzed.** A worker takes the store lock for a short moment to move the task to `processing`, releases it, runs the analyzer, and takes the lock again to save the result. That's why `Get` and `List` keep working while tasks are being processed. Each worker writes only to the task whose ID it received, so results can't end up in the wrong task.

**No deadlocks:** each lock protects one small piece of data and is never held while waiting for another lock or for a channel operation that can block. Sends happen under the pool's **read** lock: `Submit` never blocks (`select` with `default`), and `SubmitWait` can block, but it always also listens on `quit` and `ctx.Done()`, so `Close` (which closes `quit` before it takes the write lock) can never wait for it forever.

### Stopping the workers

`Service.StopWorkers()` calls `Pool.Stop()`:

1. `Pool.Close()` closes the `quit` channel, then takes `Pool.mu` for writing and **closes the queue**. The pool owns the channel: it creates it, only `Submit` / `SubmitWait` send to it (under the read lock, after checking `quit`), and only `Close` closes it. So a send on a closed channel can't happen, even when `Submit` and `Stop` run at the same time;
2. it waits until every worker has returned: a closer goroutine started in `worker.Start` does `wg.Wait(); close(done)`, and `Stop` waits on `<-done` (Checkpoint 3 adds `Wait(ctx)`, which waits on the same channel with a deadline).

Closing the channel doesn't drop anything: `range` over a closed channel first delivers every value still in the buffer. So all tasks accepted before the stop are processed, and `StopWorkers` returns only after they are `completed` or `failed`. After the stop, `Submit` returns `worker.ErrPoolStopped` and the task stays `pending`. Calling `StopWorkers` again (or from several goroutines) is safe: the channel is closed only once and every caller just waits for the workers. A stopped pool can't be restarted (`ErrWorkersAlreadyStarted`). Checkpoint 3 adds `Service.Shutdown(ctx)`, which does the same but with a deadline, and cancels running tasks through their context when the deadline expires (see *Graceful shutdown* above).

## Project structure

```text
.
├── cmd/
│   ├── server/              HTTP server entry point (flags, signals, graceful shutdown)  — CP3
│   └── textanalyzer/        CLI entry point (flags, stdin, printing)                     — CP1/CP2
├── internal/
│   ├── analyzer/            domain logic: validation + text statistics (Process / ProcessContext)
│   ├── task/                Task model, State, lifecycle transitions, domain errors
│   ├── store/               in-memory repository (map + insertion order), safe for concurrent use
│   ├── worker/              generic worker pool: bounded channel queue, SubmitWait(ctx), Close / Wait(ctx)
│   ├── service/             use cases: Create / Get / Process / Submit / CreateAndSubmit; Start / StopAccepting / Shutdown
│   ├── api/                 net/http handlers, JSON request/response types, error → status mapping  — CP3
│   └── app/                 http.Server + service, ordered graceful shutdown                        — CP3
├── go.mod
└── README.md
```

Dependencies point inward: `cmd → app → api → service → (task, analyzer, worker)`, and `store → task`. `worker` knows nothing about tasks. The `service` package depends on interfaces, not on `store` directly, and `api` depends on a small `TaskService` interface (`CreateAndSubmit`, `Get`) rather than on `*service.Service`.

## Design decisions

- **Interfaces at the consumer side.** `service` defines the two interfaces it needs:
  - `Processor` (`Validate`, `Process`) is implemented by `analyzer.TextAnalyzer`. Tests swap in a failing processor to reach the `failed` state.
  - `Repository` (`Save`, `Get`, `List`, `Update`) is implemented by `store.MemoryStore`. A database-backed or concurrency-safe store can replace it without changing `service`.
  - Compile-time checks in [main.go](cmd/textanalyzer/main.go) (`var _ service.Processor = analyzer.TextAnalyzer{}`) make the build fail if an implementation stops matching its interface.
- **Value semantics for stored data.** The store keeps `task.Task` **values** in a `map[task.ID]task.Task` and returns **deep copies** (`Task.Clone`, `Result.Clone`). Copying a struct copies only the slice header, so `Result.TopWords` would still share its backing array; `Clone` copies the slice too. Code outside the store therefore can't change a stored task, or bypass the state machine, without calling `Save`.
- **Comparing results.** `Result` can't be compared with `==` because it contains a slice. `Result.Equal` compares the fields and uses `slices.Equal` for `TopWords` (`WordFreq` itself is comparable). `Task` *is* comparable, but `==` compares the `Result` pointers, not the results.
- **One receiver kind per type** (Go FAQ consistency rule).
  - Pointer receivers for types with state that changes: all `Task` methods (`TransitionTo`, `Complete`, `Fail`, `Clone`), `*MemoryStore`, `*Service` and `*TransitionError`.
  - Value receivers for small, read-only types: `State` (an `int`), `Result`, and `TextAnalyzer` (configuration only).
  - Because `Clone` has a pointer receiver and map elements are not addressable, `MemoryStore.List` copies `s.tasks[id]` into a variable before calling `Clone`.
- **The state machine is data.** Allowed transitions are a `map[State][]State`, and every state change goes through `TransitionTo`. `Complete` and `Fail` cannot skip the `processing` step.
- **Errors, not panics.** All expected problems are returned as errors: sentinel errors (`ErrEmptyInput`, `task.ErrNotFound`, `task.ErrInvalidTransition`, …) and one typed error (`*task.TransitionError`). Errors are wrapped with context using `fmt.Errorf("...: %w", err)`, so callers can check them with `errors.Is` / `errors.As`. The code never calls `panic`.
- **Deterministic processing.** No randomness, time or map-iteration order affects the result.

## Requirement → implementation / test mapping

| Spec requirement                    | Where                                                                                     |
|-------------------------------------|-------------------------------------------------------------------------------------------|
| Successful creation                 | `TestCreate_Success` ([service_test.go](internal/service/service_test.go))                  |
| Invalid input (table-driven)        | `TestCreate_InvalidInput`; also `TestValidate` ([analyzer_test.go](internal/analyzer/analyzer_test.go)) |
| Successful retrieval                | `TestGet_Success`                                                                         |
| Nonexistent task                    | `TestGet_NotFound`, `TestProcess_NotFound`                                                |
| Successful processing               | `TestProcess_Success`                                                                     |
| Result correctness                  | `TestProcess_Success`, table-driven `TestProcess` in analyzer                             |
| Correct state after processing      | `TestProcess_Success`                                                                     |
| Invalid operation / transition      | `TestProcess_AlreadyCompleted`, `TestProcess_ProcessorError_SetsFailed`, `TestTransitionTo` (all 16 state pairs) |
| Multiple independent tasks          | `TestMultipleTasks_Independent`, `TestStore_ReturnsCopies`                                |
| Structs, methods, interfaces        | `task.Task`, `analyzer.TextAnalyzer`, `store.MemoryStore`, `service.Processor` / `Repository` |
| Slices and maps                     | `[]WordFreq`, word-frequency `map[string]int`, `map[task.ID]task.Task`, transition map     |

### Checkpoint 2

| Spec requirement | Tests |
|---|---|
| Worker pool startup | `TestStartWorkers`, `TestStartWorkers_InvalidSize`, `TestStart_InvalidArguments` (worker) |
| Asynchronous submission | `TestSubmit_IsAsynchronous`, `TestSubmit_BeforeStart` |
| Processing many tasks, correct results and states | `TestWorkers_ManyTasksGetCorrectResults`, `TestPool_ProcessesEveryItemOnce` |
| At least two tasks really overlap | `TestWorkers_ProcessTasksConcurrently`, `TestPool_ProcessesItemsConcurrently` (both tasks are blocked inside the processor at the same time) |
| Concurrency stays within the worker limit | `TestPool_NeverExceedsWorkerCount` |
| Invalid / duplicate submission | `TestSubmit_InvalidAndDuplicate`, `TestSubmit_CompletedTaskIsRejected` |
| Full queue | `TestSubmit_QueueFull`, `TestPool_QueueFullIsRejected` |
| Processing failure | `TestWorkers_ProcessorErrorAndPanicMarkFailed` |
| Safe concurrent access to shared data | `TestService_ConcurrentAccess`, `TestStore_ConcurrentAccess`, `TestUpdate_IsAtomic` |
| Workers terminate, accepted tasks are not lost | `TestStopWorkers_FinishesQueuedTasks`, `TestPool_StopFinishesAcceptedItems`, `TestPool_WorkersExitAfterStop`, `TestPool_ConcurrentSubmitAndStop` |
| Submissions rejected after shutdown, double stop | `TestSubmit_AfterStopIsRejected`, `TestPool_SubmitAfterStopIsRejected`, `TestPool_StopIsIdempotent` |

### Checkpoint 3

| Spec requirement | Tests |
|---|---|
| 1. Successful task creation through HTTP | `TestCreateTask_Accepted` ([api_test.go](internal/api/api_test.go)) |
| 2. Invalid input and malformed JSON (table-driven) | `TestCreateTask_InvalidRequests` (11 cases: broken JSON, wrong type, unknown field, two objects, empty / no words / too long text, body too large) |
| 3. Retrieval of an existing task | `TestGetTask_Completed` |
| 4. Retrieval of a nonexistent task | `TestGetTask_NotFound` |
| 5. Status codes and response data | all API tests check status, `Content-Type`, body; `TestRoutes_WrongMethodAndPath` |
| 6. HTTP + asynchronous processing | `TestHTTP_ProcessingIsAsynchronous` (`202` while the worker is still busy, `GET` shows `processing`, then `completed`) |
| 7. Concurrent HTTP requests | `TestHTTP_ConcurrentRequests` (10 clients × 10 POST+GET over a real `httptest.Server`, unique IDs, correct results) |
| 8. Full task queue | `TestCreateTask_QueueFull` (`503` + `Retry-After`, nothing stored), `TestCreateTask_WaitsForFreeSlot`, `TestSubmitContext_QueueFullTimeout`, `TestPool_SubmitWaitTimeout` |
| 9. Context cancellation | `TestCreateTask_CanceledRequestCreatesNothing`, `TestCreateTask_RequestContextDoesNotCancelProcessing`, `TestCreateAndSubmit_CanceledCallerCreatesNothing`, `TestPool_SubmitWaitCanceled`, `TestProcessContext_Canceled` |
| 10. Timeout behavior | `TestTaskTimeout_MarksTaskFailed`, `TestTaskTimeout_ProcessorIgnoringContextIsNotCompleted`, `TestTaskTimeout_FastTaskCompletes`, `TestHTTP_TaskTimeoutIsReported` |
| 11. Graceful shutdown and worker termination | `TestShutdown_Graceful` ([app_test.go](internal/app/app_test.go)): `Serve` returns, new connections are refused, accepted tasks finish, `WorkersDone` is closed; `TestShutdown_Timeout`, `TestShutdown_TimeoutCancelsRemainingTasks`, `TestPool_WaitTimeout`, `TestPool_CloseWakesWaitingSubmitters` |
| 12. Rejection after shutdown begins | `TestShutdown_Graceful` (POST during shutdown → `503`), `TestShutdown_FinishesAcceptedTasksAndRejectsNewOnes`, `TestCreateTask_AfterShutdownStarted` |

Concurrency tests coordinate with channels and `sync.WaitGroup`. A "gated" processor reports that it has started and then waits for the test to release it. That way the test knows exactly which tasks are running, without depending on timing or the order in which tasks finish. The only timeouts are safety nets that fail the test instead of hanging, plus short (20 ms) `context.WithTimeout` deadlines in the tests whose whole point is a timeout. No test uses `time.Sleep`. To know that shutdown has *started*, tests wait on `Service.Stopping()` (the pool's `quit` channel) instead of sleeping.

## Out of scope

Following the spec, there is no database, external queue, persistent storage or HTTP framework: tasks live in memory and are lost when the process exits. There is no endpoint to list or delete tasks, and a task can't be canceled by a client after it was accepted. Only shutdown and the per-task timeout cancel running work.
# sis2go
# sis3
