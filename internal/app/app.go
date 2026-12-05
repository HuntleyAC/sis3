package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"sis-textanalyzer/internal/api"
	"sis-textanalyzer/internal/service"
)

type App struct {
	svc    *service.Service
	server *http.Server
}

func New(svc *service.Service, submitTimeout time.Duration) *App {
	return &App{
		svc: svc,
		server: &http.Server{
			Handler:           api.NewHandler(svc, submitTimeout),
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
}

func (a *App) Handler() http.Handler {
	return a.server.Handler
}

func (a *App) Serve(l net.Listener) error {
	if err := a.server.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", err)
	}
	return nil
}

func (a *App) Shutdown(ctx context.Context) error {
	a.svc.StopAccepting()

	var httpErr error
	if err := a.server.Shutdown(ctx); err != nil {
		httpErr = fmt.Errorf("shutdown http server: %w", err)
		_ = a.server.Close()
	}

	var svcErr error
	if err := a.svc.Shutdown(ctx); err != nil {
		svcErr = fmt.Errorf("shutdown workers: %w", err)
	}
	return errors.Join(httpErr, svcErr)
}
