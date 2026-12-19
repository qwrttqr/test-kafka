package core

import (
	"context"
	"fmt"
	"learn-kafka/common/models"
	"learn-kafka/producer/internal/errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type keyPair struct {
	private []byte
	public  []byte
}

type PublicKeysPublisher interface {
	Publish(context.Context, models.PublicKey) error
}

type SignedMessagePublisher interface {
	Publish(context.Context, models.SignedMessage) error
}

type CryptoProvider interface {
	GeneratePrivatePublic() ([]byte, []byte, error)
	SignPayload(secKey []byte, payload []byte) ([]byte, error)
}

type KeysService struct {
	publicKeysPublisher    PublicKeysPublisher
	signedMessagePublisher SignedMessagePublisher
	cryptoProvider         CryptoProvider
	logger                 *slog.Logger
	keyPairs               map[int]keyPair
	working                bool
	workersWg              sync.WaitGroup
	workersCancel          context.CancelFunc
	keyCreationMu          sync.Mutex
	keysMu                 sync.RWMutex
	runMu                  sync.Mutex
	totalMessagesPublished atomic.Int64
}

func NewKeysService(
	publicKeysPublisher PublicKeysPublisher,
	signedMessagePublisher SignedMessagePublisher,
	cryptoProvider CryptoProvider,
	logger *slog.Logger,
) *KeysService {
	return &KeysService{
		publicKeysPublisher:    publicKeysPublisher,
		signedMessagePublisher: signedMessagePublisher,
		cryptoProvider:         cryptoProvider,
		logger:                 logger,
		keyPairs:               make(map[int]keyPair),
	}
}

func (s *KeysService) generateRandomPayload() string {
	adjectives := []string{"brave", "silent", "cosmic", "fuzzy", "rapid"}
	nouns := []string{"falcon", "glacier", "nebula", "otter", "summit"}
	verbs := []string{"jumps", "orbits", "whispers", "charges", "drifts"}

	return fmt.Sprintf("%s %s %s",
		adjectives[rand.IntN(len(adjectives))],
		nouns[rand.IntN(len(nouns))],
		verbs[rand.IntN(len(verbs))],
	)
}

func (s *KeysService) worker(cancelCtx context.Context, interval time.Duration) {
	defer s.workersWg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-cancelCtx.Done():
			return
		case <-ticker.C:
			s.GeneratePayloadSignAndPublish(cancelCtx)
		}
	}
}

func (s *KeysService) GenerateNewKeyPair(ctx context.Context) (models.PublicKey, error) {
	s.keyCreationMu.Lock()
	defer s.keyCreationMu.Unlock()

	privateKey, publicKey, err := s.cryptoProvider.GeneratePrivatePublic()
	if err != nil {
		s.logger.Error("error while generating key pair", "error", err)
		return models.PublicKey{}, err
	}
	id := len(s.keyPairs)

	key := models.PublicKey{ID: id, Key: slices.Clone(publicKey)}
	if err = s.publicKeysPublisher.Publish(ctx, key); err != nil {
		s.logger.Error("error while publishing public key", "error", err)
		return models.PublicKey{}, err
	}
	s.keysMu.Lock()
	s.keyPairs[id] = keyPair{private: privateKey, public: publicKey}
	s.keysMu.Unlock()
	return key, nil
}

func (s *KeysService) PublicKeys() []models.PublicKey {
	s.keysMu.RLock()
	defer s.keysMu.RUnlock()

	keys := make([]models.PublicKey, len(s.keyPairs))
	for id, pair := range s.keyPairs {
		keys[id] = models.PublicKey{ID: id, Key: slices.Clone(pair.public)}
	}
	return keys
}

func (s *KeysService) StartGenerate(parentContext context.Context, workersCount int, interval time.Duration) error {
	if workersCount <= 0 || interval <= 0 {
		return errors.ErrBadArguments
	}
	s.runMu.Lock()
	defer s.runMu.Unlock()
	if s.working {
		return errors.ErrAlreadyExists
	}
	ctx, cancel := context.WithCancel(parentContext)
	s.workersCancel = cancel
	for range workersCount {
		s.workersWg.Add(1)
		go s.worker(ctx, interval)
	}
	s.working = true
	return nil
}

func (s *KeysService) StopGenerate() error {
	s.runMu.Lock()
	defer s.runMu.Unlock()

	if !s.working {
		return errors.ErrNotExists
	}

	s.workersCancel()
	s.workersWg.Wait()
	s.working = false
	return nil
}

func (s *KeysService) GeneratePayloadSignAndPublish(
	ctx context.Context,
) {
	payload := s.generateRandomPayload()

	s.keysMu.RLock()
	n := len(s.keyPairs)
	if n == 0 {
		s.keysMu.RUnlock()
		return
	}
	signedKeyId := rand.IntN(n)
	randomKeyPair := s.keyPairs[signedKeyId]
	s.keysMu.RUnlock()

	payloadInBytes := []byte(payload)

	signedPayload, err := s.cryptoProvider.SignPayload(randomKeyPair.private, payloadInBytes)

	if err != nil {
		s.logger.Error("error signing payload", "error", err, "payload", payload)
		return
	}

	err = s.signedMessagePublisher.Publish(ctx, models.SignedMessage{
		Id:          int(s.totalMessagesPublished.Add(1)),
		PublicKeyId: signedKeyId,
		Payload:     payloadInBytes,
		Signature:   signedPayload,
	})

	if err != nil {
		s.logger.Error("error while publishing signed message", "error", err)
		return
	}
}
