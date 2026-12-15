package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"learn-kafka/consumer/internal/db"
	"learn-kafka/consumer/internal/db/migrations"
	"learn-kafka/consumer/internal/db/repo"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"learn-kafka/common/models"
	"learn-kafka/consumer/internal/api/v1"
	"learn-kafka/consumer/internal/config"
	"learn-kafka/consumer/internal/core"
	"learn-kafka/consumer/internal/crypto_providers"
	"learn-kafka/consumer/internal/infra"

	"github.com/twmb/franz-go/pkg/kgo"
)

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
		logger.Error("consumer failed", "error", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	defer stop()

	pool, err := db.NewPgxPool(ctx, cfg.DBAddress)
	if err != nil {
		return fmt.Errorf("init postgres pool: %w", err)
	}
	defer pool.Close()

	if err := migrations.Up(ctx, pool); err != nil {
		return fmt.Errorf("run migrations: %w", err)
	}

	logger.Info("database migrations completed")

	newClient := func(topic string, extra ...kgo.Opt) (*kgo.Client, error) {
		opts := []kgo.Opt{
			kgo.SeedBrokers(cfg.MessageBrokerSeeds...),
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		}
		return kgo.NewClient(append(opts, extra...)...)
	}

	keysClient, err := newClient("public-keys")
	if err != nil {
		return fmt.Errorf("init public keys consumer: %w", err)
	}
	defer keysClient.Close()

	messagesClient, err := newClient("signed-messages",
		kgo.ConsumerGroup("signed-message-verifier"),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return fmt.Errorf("init signed messages consumer: %w", err)
	}
	defer messagesClient.Close()

	keys := infra.NewKafkaConsumer[models.PublicKey](keysClient, logger)
	messages := infra.NewKafkaConsumer[models.SignedMessage](messagesClient, logger)
	dlqRepo := repo.NewDeadLetterRepository(pool, 2)

	service := core.NewKeysService(keys, messages, crypto_providers.NewEd25519Provider(rand.Reader), dlqRepo, logger)
	if err := service.Run(ctx, cfg.PublicKeyBufferSize, cfg.SignedMessageBufferSize, cfg.WorkersCount); err != nil {
		return fmt.Errorf("start consumption: %w", err)
	}
	defer func() { _ = service.Stop() }()

	mux := http.NewServeMux()
	v1.RegisterRoutes(mux, ctx, service)
	server := &http.Server{
		Addr:        cfg.HTTPConfig.Address,
		Handler:     mux,
		ReadTimeout: cfg.HTTPConfig.Timeout,
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("shut down consumer API", "error", err)
		}
	}()

	logger.Info("running consumer API", "address", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve consumer API: %w", err)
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
