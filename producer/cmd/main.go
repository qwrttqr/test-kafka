package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"learn-kafka/producer/internal/api/v1"
	"learn-kafka/producer/internal/config"
	"learn-kafka/producer/internal/core"
	"learn-kafka/producer/internal/crypto_providers"
	"learn-kafka/producer/internal/infra"

	"github.com/twmb/franz-go/pkg/kgo"
)

const flushTimeout = 10 * time.Second

func main() {
	configPath := flag.String("config", "config.yaml", "server configuration file")
	flag.Parse()

	cfg := config.MustLoad(*configPath)

	var logOutput io.Writer
	if cfg.LogFile != "" {
		file, err := os.OpenFile(cfg.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			log.Fatalf("open log file: %v", err)
		}
		defer file.Close()
		logOutput = file
	}

	logger := mustMakeLogger(cfg.LogLevel, logOutput)

	if err := run(cfg, logger); err != nil {
		logger.Error("producer failed", "error", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, logger *slog.Logger) (err error) {
	logger.Info("starting server")
	logger.Debug("debug messages are enabled")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.MessageBrokerSeeds...),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return fmt.Errorf("init kafka client: %w", err)
	}

	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), flushTimeout)
		defer cancel()
		if ferr := cl.Flush(flushCtx); ferr != nil {
			err = errors.Join(err, fmt.Errorf("flush kafka client: %w", ferr))
		}
		cl.Close()
	}()

	publicKeysPublisher := infra.NewPublicKeyKafkaPublisher(cl, logger, "public-keys")
	signedMessagePublisher := infra.NewSignedMessagePublisher(cl, logger, "signed-messages")
	cryptoProvider := crypto_providers.NewEd25519Provider(rand.Reader)

	service := core.NewKeysService(publicKeysPublisher, signedMessagePublisher, cryptoProvider, logger)
	defer func() {
		_ = service.StopGenerate()
	}()

	mux := http.NewServeMux()
	v1.RegisterRoutes(mux, ctx, service)

	server := http.Server{
		Addr:        cfg.HTTPConfig.Address,
		Handler:     mux,
		ReadTimeout: cfg.HTTPConfig.Timeout,
	}

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		logger.Debug("shutting down server")
		if serr := server.Shutdown(context.Background()); serr != nil {
			logger.Error("erroneous shutdown", "error", serr)
		}
	}()

	logger.Info("Running HTTP server", "address", cfg.HTTPConfig.Address)
	if serr := server.ListenAndServe(); serr != nil && !errors.Is(serr, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", serr)
	}

	<-shutdownDone
	return nil
}

func mustMakeLogger(logLevel string, output io.Writer) *slog.Logger {
	var level slog.Level
	if err := level.UnmarshalText([]byte(logLevel)); err != nil {
		panic(err)
	}
	options := &slog.HandlerOptions{Level: level}
	if output != nil {
		return slog.New(slog.NewJSONHandler(output, options))
	}
	return slog.New(slog.NewTextHandler(os.Stderr, options))
}
