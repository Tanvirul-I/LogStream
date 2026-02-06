package main

import (
	"flag"
	"log/slog"
	"os"
	"sync"
	"time"

	"logstream/broker"
	"logstream/storage"
)

func main() {
	var (
		dataDir   = flag.String("data-dir", "./data", "data directory")
		addr      = flag.String("addr", ":9092", "broker TCP address")
		adminAddr = flag.String("admin-addr", ":8081", "admin HTTP address")
		logLevel  = flag.String("log-level", "info", "log level (debug, info, warn, error)")
	)
	flag.Parse()

	level := slog.LevelInfo
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		level = slog.LevelInfo
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	store, err := storage.Open(storage.Config{DataDir: *dataDir})
	if err != nil {
		logger.Error("failed to open storage", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	metadata, err := broker.OpenMetadataStore(*dataDir)
	if err != nil {
		logger.Error("failed to open metadata store", "error", err)
		os.Exit(1)
	}

	offsets, err := broker.OpenOffsetStore(*dataDir)
	if err != nil {
		logger.Error("failed to open offsets store", "error", err)
		os.Exit(1)
	}

	metrics := broker.NewMetrics()
	manager := broker.NewPartitionManager(store, metadata, offsets, metrics, *dataDir)

	server := broker.NewServer(*addr, manager, metrics, logger, broker.ServerConfig{
		MaxInflightPerConn: 32,
		MaxInflightGlobal:  1024,
		MaxDiskLatency:     75 * time.Millisecond,
		BaseThrottle:       50 * time.Millisecond,
		MaxThrottle:        time.Second,
	})
	admin := broker.NewAdminServer(*adminAddr, manager, metrics, logger)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := server.Start(); err != nil {
			logger.Error("broker server stopped", "error", err)
			os.Exit(1)
		}
	}()
	go func() {
		defer wg.Done()
		if err := admin.Start(); err != nil {
			logger.Error("admin server stopped", "error", err)
			os.Exit(1)
		}
	}()
	wg.Wait()
}
