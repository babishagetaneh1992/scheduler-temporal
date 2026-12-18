package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"temporal-demo/internal/scheduler"
)

func main() {
	temporalAddr := envOr("TEMPORAL_ADDRESS", client.DefaultHostPort)
	controlAddr := envOr("CONTROL_API_ADDR", ":8081")

	c, err := client.Dial(client.Options{
		HostPort: temporalAddr,
	})
	if err != nil {
		log.Fatalf("unable to connect to Temporal at %s: %v", temporalAddr, err)
	}
	defer c.Close()

	w := worker.New(c, scheduler.TaskQueue, worker.Options{})
	w.RegisterWorkflow(scheduler.ScheduledHTTPWorkflow)
	w.RegisterActivity(scheduler.CallHTTPEndpointActivity)

	if err := w.Start(); err != nil {
		log.Fatalf("unable to start Temporal worker: %v", err)
	}
	defer w.Stop()

	srv := &http.Server{
		Addr:              controlAddr,
		Handler:           scheduler.NewMux(c),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("Temporal worker polling task queue %q (Temporal: %s)", scheduler.TaskQueue, temporalAddr)
		log.Printf("Scheduler HTTP control API listening on %s", controlAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down...", sig)
	case err := <-errCh:
		log.Fatalf("http server error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("http server shutdown error: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
