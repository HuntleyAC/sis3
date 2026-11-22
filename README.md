# SIS Checkpoint 2 — Concurrent Text Analyzer

A small, in-memory Go application. You give it a piece of text and it computes statistics about it: word count, unique words, sentences, average word length and the most frequent words.

The work is modeled as **tasks**. Each task has a unique ID, an input text, a lifecycle state and, once processed, a result. Tasks are validated when created, stored in memory and protected by a state machine that rejects invalid operations.

Checkpoint 2 adds **concurrent processing**: tasks are submitted to a bounded queue and analyzed by a fixed pool of worker goroutines. `Submit` returns immediately; a worker processes the task later. The synchronous `Process` from Checkpoint 1 still works.

Built for the KBTU *Golang Fall 2026* SIS project, Checkpoint 1 (Core Go) and Checkpoint 2 (Concurrent Processing).

## Requirements

- Go **1.27** or newer
- No external dependencies, databases or services. Only the standard library is used.

## How to run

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
```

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
| `Pool.stopped` flag and sends on `queue` | `Submit`, `Stop` | `Pool.mu` (`sync.Mutex`) |
| `Service.pool` pointer | `StartWorkers`, `Submit`, `StopWorkers` | `Service.mu` (`sync.Mutex`) |

**Why one task is never processed by two workers at the same time:** a task gets into the channel only after a successful `pending → queued` transition, and that transition is possible only once. A worker starts only after a successful `queued → processing` transition. Both are done inside `Update`, so two goroutines can't both see `pending` and both move on. `TestUpdate_IsAtomic` starts 50 goroutines that race for the same transition and checks that exactly one wins.

**No lock is held while a task is analyzed.** A worker takes the store lock for a short moment to move the task to `processing`, releases it, runs the analyzer, and takes the lock again to save the result. That's why `Get` and `List` keep working while tasks are being processed. Each worker writes only to the task whose ID it received, so results can't end up in the wrong task.

**No deadlocks:** each lock protects one small piece of data and is never held while waiting for another lock or for a channel operation that can block. The only send happens under `Pool.mu`, but it's non-blocking (`select` with `default`).

### Stopping the workers

`Service.StopWorkers()` calls `Pool.Stop()`:

1. under `Pool.mu` it sets `stopped = true` and **closes the queue**. The pool owns the channel: it creates it, only `Pool.Submit` sends to it, and only `Stop` closes it. `Submit` checks `stopped` under the same mutex before sending, so a send on a closed channel can't happen, even when `Submit` and `Stop` run at the same time;
2. it waits on a `sync.WaitGroup` until every worker has returned.

Closing the channel doesn't drop anything: `range` over a closed channel first delivers every value still in the buffer. So all tasks accepted before the stop are processed, and `StopWorkers` returns only after they are `completed` or `failed`. After the stop, `Submit` returns `worker.ErrPoolStopped` and the task stays `pending`. Calling `StopWorkers` again (or from several goroutines) is safe: the channel is closed only once and every caller just waits for the workers. A stopped pool can't be restarted (`ErrWorkersAlreadyStarted`). Cancelling a task that is already running is not supported; that's Checkpoint 3 (context).

## Project structure

```text
.
├── cmd/textanalyzer/        CLI entry point (flags, stdin, printing)
│   └── main.go
├── internal/
│   ├── analyzer/            domain logic: validation + text statistics (pure functions)
│   ├── task/                Task model, State, lifecycle transitions, domain errors
│   ├── store/               in-memory repository (map + insertion order), safe for concurrent use
│   ├── worker/              generic worker pool: bounded channel queue + fixed number of goroutines
│   └── service/             use cases: Create / Get / List / Process / Submit; StartWorkers / StopWorkers
├── go.mod
└── README.md
```

Dependencies point inward: `cmd → service → (task, analyzer, worker)`, and `store → task`. `worker` knows nothing about tasks. The `service` package depends on interfaces, not on `store` directly.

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

Concurrency tests coordinate with channels and `sync.WaitGroup`. A "gated" processor reports that it has started and then waits for the test to release it. That way the test knows exactly which tasks are running, without depending on timing or the order in which tasks finish. The only timeouts are safety nets that fail the test instead of hanging.

## Out of scope for Checkpoint 2

Following the spec, there is no HTTP API, database, external queue or context-based cancellation. A task that is already running can't be interrupted; `StopWorkers` waits for it. These belong to Checkpoint 3.
# sis2go
