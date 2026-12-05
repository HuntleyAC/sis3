package store

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/task"
)

func TestSaveAndGet(t *testing.T) {
	s := NewMemoryStore()
	want := task.New("task-1", "hello")
	if err := s.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := s.Get("task-1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.ID != want.ID || got.Input != want.Input || got.State != want.State {
		t.Fatalf("Get = %+v, want %+v", got, want)
	}
}

func TestGet_NotFound(t *testing.T) {
	s := NewMemoryStore()
	_, err := s.Get("missing")
	if !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("error = %v, want task.ErrNotFound", err)
	}
}

func TestSave_EmptyID(t *testing.T) {
	s := NewMemoryStore()
	if err := s.Save(task.Task{Input: "x"}); !errors.Is(err, ErrEmptyID) {
		t.Fatalf("error = %v, want ErrEmptyID", err)
	}
}

func TestSave_ReplacesExisting(t *testing.T) {
	s := NewMemoryStore()
	tk := task.New("task-1", "hello")
	_ = s.Save(tk)
	tk.State = task.StateProcessing
	_ = s.Save(tk)

	got, _ := s.Get("task-1")
	if got.State != task.StateProcessing {
		t.Fatalf("State = %s, want processing", got.State)
	}
	if n := len(s.List()); n != 1 {
		t.Fatalf("List has %d tasks, want 1", n)
	}
}

func TestStore_ReturnsCopies(t *testing.T) {
	s := NewMemoryStore()
	tk := task.Task{ID: "task-1", State: task.StateCompleted, Result: &analyzer.Result{
		TopWords: []analyzer.WordFreq{{Word: "go", Count: 1}},
	}}
	_ = s.Save(tk)

	tk.Result.TopWords[0].Word = "changed-after-save"

	got, _ := s.Get("task-1")
	got.State = task.StatePending
	got.Result.TopWords[0].Word = "changed-after-get"

	again, _ := s.Get("task-1")
	if again.State != task.StateCompleted {
		t.Fatalf("State = %s, want completed", again.State)
	}
	if w := again.Result.TopWords[0].Word; w != "go" {
		t.Fatalf("TopWords[0].Word = %q, want %q", w, "go")
	}
}

func TestList_PreservesInsertionOrder(t *testing.T) {
	s := NewMemoryStore()
	ids := []task.ID{"task-1", "task-2", "task-10", "task-3"}
	for _, id := range ids {
		_ = s.Save(task.New(id, "text"))
	}
	list := s.List()
	if len(list) != len(ids) {
		t.Fatalf("List has %d tasks, want %d", len(list), len(ids))
	}
	for i, tk := range list {
		if tk.ID != ids[i] {
			t.Fatalf("List[%d].ID = %s, want %s", i, tk.ID, ids[i])
		}
	}
}

func TestUpdate_AppliesChange(t *testing.T) {
	s := NewMemoryStore()
	_ = s.Save(task.New("task-1", "hello"))

	got, err := s.Update("task-1", func(t *task.Task) error {
		return t.TransitionTo(task.StateQueued)
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if got.State != task.StateQueued {
		t.Fatalf("returned State = %s, want queued", got.State)
	}
	stored, _ := s.Get("task-1")
	if stored.State != task.StateQueued {
		t.Fatalf("stored State = %s, want queued", stored.State)
	}
}

func TestUpdate_ErrorLeavesTaskUnchanged(t *testing.T) {
	s := NewMemoryStore()
	_ = s.Save(task.New("task-1", "hello"))
	boom := errors.New("boom")

	_, err := s.Update("task-1", func(t *task.Task) error {
		t.State = task.StateCompleted
		t.Input = "changed"
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want %v", err, boom)
	}
	got, _ := s.Get("task-1")
	if got.State != task.StatePending || got.Input != "hello" {
		t.Fatalf("task changed after failed update: %+v", got)
	}
}

func TestUpdate_NotFound(t *testing.T) {
	s := NewMemoryStore()
	_, err := s.Update("missing", func(*task.Task) error { return nil })
	if !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("error = %v, want task.ErrNotFound", err)
	}
}

func TestUpdate_IsAtomic(t *testing.T) {
	s := NewMemoryStore()
	_ = s.Save(task.New("task-1", "hello"))

	const goroutines = 50
	var wg sync.WaitGroup
	var won atomic.Int64
	start := make(chan struct{})
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := s.Update("task-1", func(t *task.Task) error {
				return t.TransitionTo(task.StateProcessing)
			})
			if err == nil {
				won.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if n := won.Load(); n != 1 {
		t.Fatalf("%d goroutines moved the task to processing, want exactly 1", n)
	}
}

func TestStore_ConcurrentAccess(t *testing.T) {
	s := NewMemoryStore()
	const writers, perWriter = 8, 50

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				id := task.ID(fmt.Sprintf("w%d-%d", w, i))
				if err := s.Save(task.New(id, "text")); err != nil {
					t.Errorf("Save: %v", err)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for range perWriter {
				for _, tk := range s.List() {
					if _, err := s.Get(tk.ID); err != nil {
						t.Errorf("Get(%s): %v", tk.ID, err)
					}
				}
			}
		}()
	}
	wg.Wait()

	if n := len(s.List()); n != writers*perWriter {
		t.Fatalf("List has %d tasks, want %d", n, writers*perWriter)
	}
}

func TestDelete(t *testing.T) {
	s := NewMemoryStore()
	for _, id := range []task.ID{"a", "b", "c"} {
		if err := s.Save(task.New(id, "text")); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Delete("b"); err != nil {
		t.Fatalf("Delete(b): %v", err)
	}
	if _, err := s.Get("b"); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("Get(b) after Delete: error = %v, want task.ErrNotFound", err)
	}
	var ids []task.ID
	for _, tk := range s.List() {
		ids = append(ids, tk.ID)
	}
	if len(ids) != 2 || ids[0] != "a" || ids[1] != "c" {
		t.Fatalf("List after Delete = %v, want [a c]", ids)
	}
	if err := s.Delete("b"); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("second Delete(b): error = %v, want task.ErrNotFound", err)
	}
}
