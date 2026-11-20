package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"ServiceStatus/pkg/collector"
	"ServiceStatus/pkg/common"
	"ServiceStatus/pkg/config"
	"ServiceStatus/pkg/monitor"
	"ServiceStatus/pkg/sender"
)

func main() {
	// 1. Load config
	cfg := config.LoadConfig()
	interval, err := config.IntervalDuration(cfg.Interval)
	if err != nil {
		slog.Error("Invalid collection interval", "error", err)
		return
	}

	// 1.5 Setup Logger
	level := slog.LevelInfo
	if cfg.Debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	// 2. Initialize store
	store := common.NewStore()

	// 3. Initialize components
	coll := collector.NewCollector(cfg, store)
	mon := monitor.NewMonitor(cfg, store)
	send := sender.NewSender(cfg, store, mon)

	// 4. Setup context and signal handling
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	// 5. Start background tasks
	coll.Start(ctx)
	mon.Start(ctx)

	// Periodic collection
	var collection sync.WaitGroup
	collection.Add(1)
	go func() {
		defer collection.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		runCollectionLoop(ctx, ticker.C, coll.CollectAll, func(err error) {
			slog.Warn("vnstat collection failed", "error", err)
		})
	}()

	// 6. Start sender (main loop)
	go send.Start(ctx)

	slog.Info("ServerStatus-Go client started")

	// Wait for signal
	<-sigCh
	slog.Info("Shutting down...")
	cancel()
	collection.Wait()
	coll.Wait()
}

func runCollectionLoop(ctx context.Context, ticks <-chan time.Time, collect func(context.Context) error, warn func(error)) {
	failed := false
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticks:
			if !ok {
				return
			}
			err := collect(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				if !failed {
					warn(err)
				}
				failed = true
				continue
			}
			failed = false
		}
	}
}
