package core

import (
	"context"
	"learn-kafka/consumer/internal/errors"
	"log/slog"
	"sync"

	"learn-kafka/common/models"
)

type PublicKeysConsumer interface {
	StartConsume(context.Context, int) <-chan models.PublicKey
}

type SignedMessageConsumer interface {
	StartConsume(context.Context, int) <-chan models.SignedMessage
	ReadBatch(ctx context.Context, limit int) ([]models.SignedMessage, func(context.Context) error, error)
}

type CryptoProvider interface {
	Verify(message []byte, pubKeyBytes []byte, sigBytes []byte) (bool, error)
}

type KeysService struct {
	publicKeysConsumer    PublicKeysConsumer
	signedMessageConsumer SignedMessageConsumer
	cryptoProvider        CryptoProvider
	logger                *slog.Logger
	publicKeys            map[int][]byte
	publicKeysMu          sync.RWMutex
	runMu                 sync.Mutex
	cancelRun             context.CancelFunc
	runDone               chan struct{}
}

func NewKeysService(
	publicKeysConsumer PublicKeysConsumer,
	signedMessageConsumer SignedMessageConsumer,
	cryptoProvider CryptoProvider,
	logger *slog.Logger,
) *KeysService {
	return &KeysService{
		publicKeysConsumer:    publicKeysConsumer,
		signedMessageConsumer: signedMessageConsumer,
		cryptoProvider:        cryptoProvider,
		logger:                logger,
		publicKeys:            make(map[int][]byte),
	}
}

func (s *KeysService) Run(ctx context.Context, publicKeyBufferSize, signedMessageBatchSize, workersCount int) error {
	if publicKeyBufferSize < 0 || signedMessageBatchSize < 0 || workersCount <= 0 {
		return errors.ErrBadArguments
	}

	s.runMu.Lock()
	defer s.runMu.Unlock()
	if s.runDone != nil {
		return errors.ErrAlreadyExists
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.cancelRun = cancel
	s.runDone = done
	go func() {
		var consumers sync.WaitGroup
		consumers.Go(func() {
			defer cancel()
			s.runPublicKeysConsumer(runCtx, publicKeyBufferSize)
		})
		consumers.Go(func() {
			defer cancel()
			s.runSignedMessagesConsumer(runCtx, signedMessageBatchSize, workersCount)
		})
		consumers.Wait()

		s.runMu.Lock()
		s.cancelRun = nil
		s.runDone = nil
		close(done)
		s.runMu.Unlock()
	}()
	return nil
}

func (s *KeysService) Stop() error {
	s.runMu.Lock()
	done := s.runDone
	if done == nil {
		s.runMu.Unlock()
		return errors.ErrNotExists
	}
	s.cancelRun()
	s.runMu.Unlock()

	<-done
	return nil
}

func (s *KeysService) runPublicKeysConsumer(ctx context.Context, bufferSize int) {
	jobs := s.publicKeysConsumer.StartConsume(ctx, bufferSize)
	// Wait for the topic reader to close before a new run can start.
	defer func() {
		for range jobs {
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case key, ok := <-jobs:
			if !ok {
				return
			}

			s.publicKeysMu.Lock()
			s.publicKeys[key.ID] = key.Key
			s.publicKeysMu.Unlock()
		}
	}
}

func (s *KeysService) runSignedMessagesConsumer(ctx context.Context, batchSize int, workersCount int) {
	for {
		batch, commit, err := s.signedMessageConsumer.ReadBatch(ctx, batchSize)
		if err != nil {
			s.logger.Error("error reading batch: %w", err)
			return
		}
		s.verifyBatch(ctx, batch, workersCount)
		err = commit(ctx)
		if err != nil {
			s.logger.Error("error commiting batch processed: %w", err)
		}
	}
}

func (s *KeysService) verifyBatch(
	ctx context.Context,
	messages []models.SignedMessage,
	workersCount int,
) {
	jobs := make(chan models.SignedMessage, len(messages)) // room for all
	for _, m := range messages {
		jobs <- m
	}
	close(jobs)

	var workers sync.WaitGroup
	for range workersCount {
		workers.Go(func() {
			for job := range jobs {
				if ctx.Err() != nil {
					return // fine because batch won't be commited
				}
				s.publicKeysMu.RLock()
				publicKey, ok := s.publicKeys[job.SignedKeyId]
				s.publicKeysMu.RUnlock()
				if !ok {
					s.logger.Warn("public key for message verification not found", "key id", job.SignedKeyId)
					continue
				}
				valid, err := s.cryptoProvider.Verify(job.Payload, publicKey, job.Signature)
				if err != nil {
					s.logger.Error("verify signed message", "message_id", job.ID, "error", err)
					continue
				}
				if !valid {
					s.logger.Warn("invalid signature", "message_id", job.ID, "key_id", job.SignedKeyId)
					continue
				}
				s.logger.Info("verified signed message", "message_id", job.ID, "key_id", job.SignedKeyId)

			}
		})
	}
	workers.Wait()
}
