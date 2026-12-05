package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis-textanalyzer/internal/analyzer"
	"sis-textanalyzer/internal/app"
	"sis-textanalyzer/internal/service"
	"sis-textanalyzer/internal/store"
)

var (
	_ service.Processor  = analyzer.TextAnalyzer{}
	_ service.Repository = (*store.MemoryStore)(nil)
)

type config struct {
	addr            string
	topN            int
	workers         int
	queue           int
	taskTimeout     time.Duration
	submitTimeout   time.Duration
	shutdownTimeout time.Duration
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", ":8080", "HTTP listen address")
	flag.IntVar(&cfg.topN, "top", analyzer.DefaultTopN, "number of most frequent words in a result")
	flag.IntVar(&cfg.workers, "workers", 3, "number of worker goroutines")
	flag.IntVar(&cfg.queue, "queue", 16, "capacity of the task queue")
	flag.DurationVar(&cfg.taskTimeout, "task-timeout", 5*time.Second, "time limit for processing one task (0 = no limit)")
	flag.DurationVar(&cfg.submitTimeout, "submit-timeout", 200*time.Millisecond, "how long POST /tasks waits for a free queue slot")
	flag.DurationVar(&cfg.shutdownTimeout, "shutdown-timeout", 10*time.Second, "time limit for graceful shutdown")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	code := run(ctx, cfg, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, cfg config, logOut io.Writer) int {
	logger := log.New(logOut, "", log.LstdFlags)
	if cfg.topN < 1 || cfg.workers < 1 || cfg.queue < 1 {
		logger.Println("error: -top, -workers and -queue must be at least 1")
		return 2
	}
	if cfg.taskTimeout < 0 || cfg.submitTimeout < 0 || cfg.shutdownTimeout <= 0 {
		logger.Println("error: timeouts must not be negative, -shutdown-timeout must be positive")
		return 2
	}

	proc := analyzer.TextAnalyzer{TopN: cfg.topN, MaxLen: analyzer.DefaultMaxLen}
	svc, err := service.New(store.NewMemoryStore(), proc)
	if err != nil {
		logger.Printf("error: %v", err)
		return 1
	}
	if err := svc.Start(service.Config{
		Workers:       cfg.workers,
		QueueCapacity: cfg.queue,
		TaskTimeout:   cfg.taskTimeout,
	}); err != nil {
		logger.Printf("error: %v", err)
		return 1
	}

	l, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		logger.Printf("error: listen: %v", err)
		svc.StopWorkers()
		return 1
	}
	a := app.New(svc, cfg.submitTimeout)

	serveErr := make(chan error, 1)
	go func() { serveErr <- a.Serve(l) }()
	logger.Printf("listening on http://%s (workers=%d, queue=%d)", l.Addr(), cfg.workers, cfg.queue)

	exitCode := 0
	serveDone := false
	select {
	case <-ctx.Done():
		logger.Println("shutdown signal received")
	case err := <-serveErr:
		logger.Printf("error: %v", err)
		exitCode = 1
		serveDone = true
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer cancel()
	if err := a.Shutdown(shutdownCtx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			logger.Printf("shutdown timed out after %v, unfinished tasks were canceled: %v", cfg.shutdownTimeout, err)
		} else {
			logger.Printf("shutdown error: %v", err)
		}
		return 1
	}
	if !serveDone {
		if err := <-serveErr; err != nil {
			logger.Printf("error: %v", err)
			exitCode = 1
		}
	}
	logger.Printf("shutdown complete, %d tasks in memory", len(svc.List()))
	return exitCode
}
