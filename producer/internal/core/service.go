package core

import (
	"context"
	"fmt"
	"learn-kafka/producer/internal/models"
	"log/slog"
	"math/rand/v2"
)

type keyPair struct {
	private []byte
	public  []byte
}

var totalMessagesPublished int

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

func (s *KeysService) GenerateNewKeyPair(
	ctx context.Context,
) {
	privateKey, publicKey, err := s.cryptoProvider.GeneratePrivatePublic()
	if err != nil {
		s.logger.Error("error while generating key pair", "error", err)
		return
	}
	id := len(s.keyPairs)
	s.keyPairs[id] = keyPair{private: privateKey, public: publicKey}
	err = s.publicKeysPublisher.Publish(ctx, models.PublicKey{ID: id, Key: publicKey})
	if err != nil {
		s.logger.Error("error while publishing public key", "error", err)
	}
}

func (s *KeysService) GeneratePayloadAndSign(
	ctx context.Context,
) {
	payload := s.generateRandomPayload()
	signedKeyId := rand.IntN(len(s.keyPairs))

	payloadInBytes := []byte(payload)

	randomKeyPair := s.keyPairs[signedKeyId]

	signedPayload, err := s.cryptoProvider.SignPayload(randomKeyPair.private, payloadInBytes)

	if err != nil {
		s.logger.Error("error signing payload", "error", err, "payload", payload)
		return
	}

	err = s.signedMessagePublisher.Publish(ctx, models.SignedMessage{
		ID:          totalMessagesPublished,
		SignedKeyId: signedKeyId,
		Payload:     payloadInBytes,
		Signature:   signedPayload,
	})

	if err != nil {
		s.logger.Error("error while publishing signed message", "error", err)
		return
	}
	totalMessagesPublished++
}
