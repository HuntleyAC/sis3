package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/service"
	"sis-textanalyzer/internal/store"
	"sis-textanalyzer/internal/task"
)

var (
	_ service.Processor  = analyzer.TextAnalyzer{}
	_ service.Repository = (*store.MemoryStore)(nil)
)

func main() {
	topN := flag.Int("top", analyzer.DefaultTopN, "number of most frequent words to show")
	reprocess := flag.Bool("reprocess", false, "try to process each completed task again (shows that the lifecycle rejects it)")
	workers := flag.Int("workers", defaultWorkers, "number of worker goroutines")
	queue := flag.Int("queue", defaultQueue, "capacity of the task queue")
	flag.Parse()

	cfg := config{topN: *topN, reprocess: *reprocess, workers: *workers, queue: *queue}
	os.Exit(run(flag.Args(), cfg, os.Stdin, os.Stdout, os.Stderr))
}

const (
	defaultWorkers = 3
	defaultQueue   = 16
)

type config struct {
	topN      int
	reprocess bool
	workers   int
	queue     int
}

func run(inputs []string, cfg config, stdin io.Reader, stdout, stderr io.Writer) int {
	if cfg.topN < 1 {
		fmt.Fprintln(stderr, "error: -top must be at least 1")
		return 2
	}
	if cfg.workers < 1 || cfg.queue < 1 {
		fmt.Fprintln(stderr, "error: -workers and -queue must be at least 1")
		return 2
	}

	if len(inputs) == 0 {
		data, err := io.ReadAll(stdin)
		if err != nil {
			fmt.Fprintf(stderr, "error: read stdin: %v\n", err)
			return 1
		}
		const bom = "\xef\xbb\xbf"
		text := strings.TrimPrefix(string(data), bom)
		inputs = []string{strings.TrimSpace(text)}
	}

	proc := analyzer.TextAnalyzer{TopN: cfg.topN, MaxLen: analyzer.DefaultMaxLen}
	svc, err := service.New(store.NewMemoryStore(), proc)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	if err := svc.StartWorkers(cfg.workers, cfg.queue); err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	exitCode := 0
	for i, input := range inputs {
		t, err := svc.Create(input)
		if err != nil {
			fmt.Fprintf(stderr, "input #%d rejected: %v\n", i+1, err)
			exitCode = 1
			continue
		}
		if err := svc.Submit(t.ID); err != nil {
			fmt.Fprintf(stderr, "%v\n", err)
			exitCode = 1
		}
	}
	svc.StopWorkers()

	for _, t := range svc.List() {
		if t.State != task.StateCompleted {
			exitCode = 1
		}
		printTask(stdout, t)
		if cfg.reprocess && t.State == task.StateCompleted {
			if _, err := svc.Process(t.ID); err != nil {
				fmt.Fprintf(stdout, "  reprocess:    rejected (%v)\n", err)
			}
		}
		fmt.Fprintln(stdout)
	}
	return exitCode
}

func printTask(w io.Writer, t task.Task) {
	fmt.Fprintf(w, "%s [%s]\n", t.ID, t.State)
	fmt.Fprintf(w, "  input:        %q\n", preview(t.Input, 60))
	if t.Err != "" {
		fmt.Fprintf(w, "  error:        %s\n", t.Err)
	}
	if t.Result == nil {
		return
	}
	r := t.Result
	fmt.Fprintf(w, "  characters:   %d\n", r.Characters)
	fmt.Fprintf(w, "  words:        %d (unique: %d)\n", r.Words, r.UniqueWords)
	fmt.Fprintf(w, "  sentences:    %d\n", r.Sentences)
	fmt.Fprintf(w, "  avg word len: %.2f\n", r.AvgWordLength)
	top := make([]string, len(r.TopWords))
	for i, wf := range r.TopWords {
		top[i] = fmt.Sprintf("%s (%d)", wf.Word, wf.Count)
	}
	fmt.Fprintf(w, "  top words:    %s\n", strings.Join(top, ", "))
}

func preview(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	rs := []rune(s)
	if len(rs) <= n {
		return s
	}
	return string(rs[:n-1]) + "…"
}
