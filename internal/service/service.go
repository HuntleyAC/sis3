package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/task"
	"sis-textanalyzer/internal/worker"
)

var (
	ErrNilDependency         = errors.New("service: nil dependency")
	ErrTaskQueued            = errors.New("task is already queued for a worker")
	ErrWorkersNotStarted     = errors.New("workers are not started")
	ErrWorkersAlreadyStarted = errors.New("workers were already started")
	ErrProcessorPanic        = errors.New("processor panicked")
	ErrInvalidConfig         = errors.New("invalid service config")
	ErrTaskCanceled          = errors.New("task processing canceled")
	ErrTaskTimeout           = errors.New("task processing timed out")
	ErrShutdownTimeout       = errors.New("shutdown deadline exceeded")
)

type Processor interface {
	Validate(input string) error
	ProcessContext(ctx context.Context, input string) (analyzer.Result, error)
}

type Repository interface {
	Save(t task.Task) error
	Get(id task.ID) (task.Task, error)
	List() []task.Task
	Update(id task.ID, fn func(t *task.Task) error) (task.Task, error)
	Delete(id task.ID) error
}

type Config struct {
	Workers       int
	QueueCapacity int
	TaskTimeout   time.Duration
}

type Service struct {
	repo   Repository
	proc   Processor
	nextID atomic.Int64

	mu     sync.Mutex
	pool   *worker.Pool[task.ID]
	cancel context.CancelFunc
}

func New(repo Repository, proc Processor) (*Service, error) {
	if repo == nil || proc == nil {
		return nil, ErrNilDependency
	}
	return &Service{repo: repo, proc: proc}, nil
}

func (s *Service) Create(input string) (task.Task, error) {
	if err := s.proc.Validate(input); err != nil {
		return task.Task{}, fmt.Errorf("create task: %w", err)
	}
	id := task.ID(fmt.Sprintf("task-%d", s.nextID.Add(1)))
	t := task.New(id, input)
	if err := s.repo.Save(t); err != nil {
		return task.Task{}, fmt.Errorf("create task: %w", err)
	}
	return t, nil
}

func (s *Service) Get(id task.ID) (task.Task, error) {
	t, err := s.repo.Get(id)
	if err != nil {
		return task.Task{}, fmt.Errorf("get task: %w", err)
	}
	return t, nil
}

func (s *Service) List() []task.Task {
	return s.repo.List()
}

func (s *Service) Process(id task.ID) (task.Task, error) {
	t, err := s.startProcessing(id, task.StatePending)
	if err != nil {
		return task.Task{}, fmt.Errorf("process task %s: %w", id, err)
	}
	t, err = s.execute(context.Background(), t)
	if err != nil {
		return t, fmt.Errorf("process task %s: %w", id, err)
	}
	return t, nil
}

func (s *Service) StartWorkers(workers, queueCapacity int) error {
	return s.Start(Config{Workers: workers, QueueCapacity: queueCapacity})
}

func (s *Service) Start(cfg Config) error {
	if cfg.TaskTimeout < 0 {
		return fmt.Errorf("start workers: %w: negative task timeout %v", ErrInvalidConfig, cfg.TaskTimeout)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pool != nil {
		return ErrWorkersAlreadyStarted
	}

	ctx, cancel := context.WithCancel(context.Background())
	timeout := cfg.TaskTimeout
	p, err := worker.Start(cfg.Workers, cfg.QueueCapacity, func(id task.ID) {
		s.processQueued(ctx, timeout, id)
	})
	if err != nil {
		cancel()
		return fmt.Errorf("start workers: %w", err)
	}
	s.pool = p
	s.cancel = cancel
	return nil
}

func (s *Service) Submit(id task.ID) error {
	return s.submit(id, func(p *worker.Pool[task.ID]) error {
		return p.Submit(id)
	})
}

func (s *Service) SubmitContext(ctx context.Context, id task.ID) error {
	return s.submit(id, func(p *worker.Pool[task.ID]) error {
		return p.SubmitWait(ctx, id)
	})
}

func (s *Service) CreateAndSubmit(ctx context.Context, input string) (task.Task, error) {
	p, _ := s.workers()
	if p == nil {
		return task.Task{}, fmt.Errorf("create task: %w", ErrWorkersNotStarted)
	}
	select {
	case <-p.Closing():
		return task.Task{}, fmt.Errorf("create task: %w", worker.ErrPoolStopped)
	default:
	}

	t, err := s.Create(input)
	if err != nil {
		return task.Task{}, err
	}
	if err := s.SubmitContext(ctx, t.ID); err != nil {
		if delErr := s.repo.Delete(t.ID); delErr != nil {
			return task.Task{}, errors.Join(err, delErr)
		}
		return task.Task{}, err
	}
	t.State = task.StateQueued
	return t, nil
}

func (s *Service) submit(id task.ID, send func(p *worker.Pool[task.ID]) error) error {
	p, _ := s.workers()
	if p == nil {
		return fmt.Errorf("submit task %s: %w", id, ErrWorkersNotStarted)
	}

	if _, err := s.repo.Update(id, func(t *task.Task) error {
		return t.TransitionTo(task.StateQueued)
	}); err != nil {
		return fmt.Errorf("submit task %s: %w", id, err)
	}

	if err := send(p); err != nil {
		if _, rbErr := s.repo.Update(id, func(t *task.Task) error {
			return t.TransitionTo(task.StatePending)
		}); rbErr != nil {
			return fmt.Errorf("submit task %s: %w", id, errors.Join(err, rbErr))
		}
		return fmt.Errorf("submit task %s: %w", id, err)
	}
	return nil
}

func (s *Service) StopAccepting() {
	if p, _ := s.workers(); p != nil {
		p.Close()
	}
}

func (s *Service) Shutdown(ctx context.Context) error {
	p, cancel := s.workers()
	if p == nil {
		return nil
	}
	p.Close()
	err := p.Wait(ctx)
	cancel()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, err)
	}
	return nil
}

func (s *Service) StopWorkers() {
	p, cancel := s.workers()
	if p == nil {
		return
	}
	p.Stop()
	cancel()
}

func (s *Service) Stopping() <-chan struct{} {
	p, _ := s.workers()
	if p == nil {
		return nil
	}
	return p.Closing()
}

func (s *Service) WorkersDone() <-chan struct{} {
	p, _ := s.workers()
	if p == nil {
		return nil
	}
	return p.Done()
}

func (s *Service) workers() (*worker.Pool[task.ID], context.CancelFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pool, s.cancel
}

func (s *Service) processQueued(ctx context.Context, timeout time.Duration, id task.ID) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	t, err := s.startProcessing(id, task.StateQueued)
	if err != nil {
		return
	}
	_, _ = s.execute(ctx, t)
}

func (s *Service) startProcessing(id task.ID, from task.State) (task.Task, error) {
	return s.repo.Update(id, func(t *task.Task) error {
		if t.State != from {
			if t.State == task.StateQueued {
				return ErrTaskQueued
			}
			return &task.TransitionError{From: t.State, To: task.StateProcessing}
		}
		return t.TransitionTo(task.StateProcessing)
	})
}

func (s *Service) execute(ctx context.Context, t task.Task) (task.Task, error) {
	result, procErr := s.runProcessor(ctx, t.Input)
	if ctxErr := ctx.Err(); ctxErr != nil {
		procErr = contextError(ctxErr)
	}
	updated, err := s.repo.Update(t.ID, func(t *task.Task) error {
		if procErr != nil {
			return t.Fail(procErr)
		}
		return t.Complete(result)
	})
	if err != nil {
		return task.Task{}, err
	}
	return updated, procErr
}

func (s *Service) runProcessor(ctx context.Context, input string) (r analyzer.Result, err error) {
	if err := ctx.Err(); err != nil {
		return analyzer.Result{}, err
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w: %v", ErrProcessorPanic, p)
		}
	}()
	return s.proc.ProcessContext(ctx, input)
}

func contextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ErrTaskTimeout, err)
	}
	return fmt.Errorf("%w: %w", ErrTaskCanceled, err)
}
