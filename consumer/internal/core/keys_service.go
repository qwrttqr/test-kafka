package core

import (
	"context"
	"learn-kafka/consumer/internal/errors"
	"log/slog"
	"sync"
	"time"

	"learn-kafka/common/models"

	"golang.org/x/sync/errgroup"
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

type DLQStorage interface {
	ProcessRetryBatch(ctx context.Context, batchSize int, process func([]models.SignedMessageRetry) ([]int, error)) error
	InsertBatch(ctx context.Context, messages []models.SignedMessage) error
}

type KeysService struct {
	publicKeysConsumer    PublicKeysConsumer
	signedMessageConsumer SignedMessageConsumer
	cryptoProvider        CryptoProvider
	dlqStorage            DLQStorage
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
	dlqStorage DLQStorage,
	logger *slog.Logger,
) *KeysService {
	return &KeysService{
		publicKeysConsumer:    publicKeysConsumer,
		signedMessageConsumer: signedMessageConsumer,
		cryptoProvider:        cryptoProvider,
		dlqStorage:            dlqStorage,
		logger:                logger,
		publicKeys:            make(map[int][]byte),
	}
}

func (s *KeysService) Run(ctx context.Context, publicKeyBufferSize, signedMessageBatchSize, workersCount int) error {
	if publicKeyBufferSize <= 0 || signedMessageBatchSize <= 0 || workersCount <= 0 {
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
		consumers.Go(func() {
			defer cancel()
			s.runDLQProcessor(runCtx, signedMessageBatchSize, workersCount)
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
			s.logger.Error("read batch", "error", err)
			return
		}
		if err = s.verifyBatch(ctx, batch, workersCount); err != nil {
			s.logger.Error("verify batch", "error", err)
			return
		}

		err = commit(ctx)
		if err != nil {
			s.logger.Error("error commiting batch processed", "error", err)
		}
	}
}

func (s *KeysService) runDLQProcessor(
	ctx context.Context,
	batchSize int,
	workersCount int,
) {
	var workers sync.WaitGroup

	for range workersCount {
		workers.Go(func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()

			for ctx.Err() == nil {
				err := s.dlqStorage.ProcessRetryBatch(
					ctx,
					batchSize,
					func(messages []models.SignedMessageRetry) ([]int, error) {
						return s.verifyRetryBatch(ctx, messages)
					},
				)
				if err != nil {
					if ctx.Err() != nil {
						return
					}

					s.logger.Error("process DLQ batch", "error", err)
				}

				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	}

	workers.Wait()
}

func (s *KeysService) verifyRetryBatch(
	ctx context.Context,
	messages []models.SignedMessageRetry,
) ([]int, error) {
	succeededIDs := make([]int, 0, len(messages))

	for _, message := range messages {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		s.publicKeysMu.RLock()
		publicKey, ok := s.publicKeys[message.PublicKeyId]
		s.publicKeysMu.RUnlock()

		if !ok {
			s.logger.Warn("public key not found", "key_id", message.PublicKeyId)
			continue
		}

		valid, err := s.cryptoProvider.Verify(
			message.Payload,
			publicKey,
			message.Signature,
		)
		if err != nil {
			s.logger.Error("verify signed message",
				"message_id", message.MessageId,
				"error", err,
			)
			continue
		}

		if !valid {
			s.logger.Warn("invalid signature",
				"message_id", message.MessageId,
			)
			continue
		}

		succeededIDs = append(succeededIDs, message.Id)
	}

	return succeededIDs, nil
}

func (s *KeysService) verifyBatch(
	ctx context.Context,
	messages []models.SignedMessage,
	workersCount int,
) error {
	jobs := make(chan models.SignedMessage, len(messages)) // room for all
	for _, m := range messages {
		jobs <- m
	}
	close(jobs)
	var workers errgroup.Group
	for range workersCount {
		workers.Go(func() error {
			failedMessages := make([]models.SignedMessage, 0)
			for job := range jobs {
				if ctx.Err() != nil {
					return nil // fine because batch won't be commited
				}
				s.publicKeysMu.RLock()
				publicKey, ok := s.publicKeys[job.PublicKeyId]
				s.publicKeysMu.RUnlock()
				if !ok {
					s.logger.Warn("public key for message verification not found", "key id", job.PublicKeyId)
					failedMessages = append(failedMessages, job)
					continue
				}
				valid, err := s.cryptoProvider.Verify(job.Payload, publicKey, job.Signature)
				if err != nil {
					s.logger.Error("verify signed message", "message_id", job.Id, "error", err)
					continue
				}
				if !valid {
					s.logger.Warn("invalid signature", "message_id", job.Id, "key_id", job.PublicKeyId)
					continue
				}
				s.logger.Info("verified signed message", "message_id", job.Id, "key_id", job.PublicKeyId)
			}
			if len(failedMessages) == 0 {
				return nil
			}
			return s.dlqStorage.InsertBatch(ctx, failedMessages)
		})
	}
	return workers.Wait()
}
