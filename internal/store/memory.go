package store

import (
	"errors"
	"fmt"
	"slices"
	"sync"

	"sis-textanalyzer/internal/task"
)

var ErrEmptyID = errors.New("task ID is empty")

type MemoryStore struct {
	mu    sync.RWMutex
	tasks map[task.ID]task.Task
	order []task.ID
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{tasks: make(map[task.ID]task.Task)}
}

func (s *MemoryStore) Save(t task.Task) error {
	if t.ID == "" {
		return ErrEmptyID
	}
	c := t.Clone()

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tasks[t.ID]; !exists {
		s.order = append(s.order, t.ID)
	}
	s.tasks[t.ID] = c
	return nil
}

func (s *MemoryStore) Get(id task.ID) (task.Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	if !ok {
		return task.Task{}, fmt.Errorf("%w: %q", task.ErrNotFound, id)
	}
	return t.Clone(), nil
}

func (s *MemoryStore) List() []task.Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]task.Task, 0, len(s.order))
	for _, id := range s.order {
		t := s.tasks[id]
		out = append(out, t.Clone())
	}
	return out
}

func (s *MemoryStore) Update(id task.ID, fn func(t *task.Task) error) (task.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.tasks[id]
	if !ok {
		return task.Task{}, fmt.Errorf("%w: %q", task.ErrNotFound, id)
	}
	t := cur.Clone()
	if err := fn(&t); err != nil {
		return task.Task{}, err
	}
	t.ID = id
	s.tasks[id] = t.Clone()
	return t, nil
}

func (s *MemoryStore) Delete(id task.ID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[id]; !ok {
		return fmt.Errorf("%w: %q", task.ErrNotFound, id)
	}
	delete(s.tasks, id)
	s.order = slices.DeleteFunc(s.order, func(x task.ID) bool { return x == id })
	return nil
}
