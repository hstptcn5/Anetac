package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/hstptcn5/Anetac/internal/clock"
	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/delivery/httpdelivery"
	"github.com/hstptcn5/Anetac/internal/engine"
	"github.com/hstptcn5/Anetac/internal/observability"
	"github.com/hstptcn5/Anetac/internal/retry"
	"github.com/hstptcn5/Anetac/internal/server"
	"github.com/hstptcn5/Anetac/internal/store/sqlite"
)

type Service struct {
	Config     config.Config
	Version    string
	InstanceID string
	Logger     *slog.Logger
}

func (s Service) Run(ctx context.Context) error {
	store, err := sqlite.Open(s.Config.Database.Path, s.Config.Database.BusyTimeout.Duration)
	if err != nil {
		return err
	}
	var eng *engine.Engine
	engineStarted := false
	defer func() {
		if !engineStarted {
			_ = store.Close()
			return
		}
		select {
		case <-eng.Done():
			_ = store.Close()
		default:
			go func() {
				<-eng.Done()
				_ = store.Close()
			}()
		}
	}()
	if s.Config.Database.AutoInit {
		if _, err := store.Initialize(ctx, time.Now().UTC()); err != nil {
			return err
		}
	}
	if err := store.ValidateSchema(ctx); err != nil {
		return fmt.Errorf("schema validation failed (run `anetac init` or enable auto_init): %w", err)
	}
	apiKey, err := s.Config.APIKey(os.LookupEnv)
	if err != nil {
		return err
	}
	metrics := observability.New(s.Config.Database.Workers)
	delivery := httpdelivery.New(s.Version)
	eng = engine.New(s.Config, store, delivery, clock.Real{}, retry.Source{}, metrics,
		s.Logger, s.InstanceID)
	if err := eng.Start(ctx); err != nil {
		return err
	}
	engineStarted = true
	ops := server.New(s.Version, s.InstanceID, s.Config, store, metrics, eng.Ready, apiKey)
	httpServer := &http.Server{
		Addr:              s.Config.Server.Listen,
		Handler:           ops.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	listener, err := net.Listen("tcp", s.Config.Server.Listen)
	if err != nil {
		stopCtx, cancel := context.WithTimeout(context.Background(), s.Config.Server.ShutdownTimeout.Duration)
		defer cancel()
		_ = eng.Stop(stopCtx)
		return fmt.Errorf("listen operational server: %w", err)
	}
	errs := make(chan error, 1)
	go func() {
		err := httpServer.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
		close(errs)
	}()
	s.Logger.Info("Anetac started", "instance_id", s.InstanceID, "listen", s.Config.Server.Listen,
		"workers", s.Config.Database.Workers)
	var runErr error
	select {
	case <-ctx.Done():
	case err := <-errs:
		if err != nil {
			runErr = fmt.Errorf("operational server: %w", err)
		}
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.Config.Server.ShutdownTimeout.Duration)
	defer cancel()
	engineErr := eng.Stop(shutdownCtx)
	serverErr := httpServer.Shutdown(shutdownCtx)
	if engineErr != nil {
		return fmt.Errorf("engine shutdown: %w", engineErr)
	}
	if serverErr != nil {
		return fmt.Errorf("HTTP shutdown: %w", serverErr)
	}
	s.Logger.Info("Anetac stopped")
	return runErr
}
