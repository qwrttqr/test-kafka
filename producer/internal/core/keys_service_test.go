package core

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"learn-kafka/common/models"
	"learn-kafka/producer/internal/crypto_providers"
	service_errs "learn-kafka/producer/internal/errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

type fakePublicKeysPublisher struct {
	published []models.PublicKey
	mu        sync.Mutex
	err       error
}

func (pk *fakePublicKeysPublisher) Publish(_ context.Context, publicKeyMessage models.PublicKey) error {
	pk.mu.Lock()
	defer pk.mu.Unlock()
	if pk.err != nil {
		return pk.err
	}
	pk.published = append(pk.published, publicKeyMessage)
	return nil
}

type fakeSignedMessagePublisher struct {
	published []models.SignedMessage
	mu        sync.Mutex
	err       error
	calls     int
}

func (pk *fakeSignedMessagePublisher) Publish(_ context.Context, signedMessage models.SignedMessage) error {
	pk.calls++
	pk.mu.Lock()
	defer pk.mu.Unlock()
	if pk.err != nil {
		return pk.err
	}
	pk.published = append(pk.published, signedMessage)
	return nil
}

type failingCryptoProvider struct {
	genErr  error
	signErr error
}

func (p *failingCryptoProvider) GeneratePrivatePublic() ([]byte, []byte, error) {
	return nil, nil, p.genErr
}

func (p *failingCryptoProvider) SignPayload(_ []byte, _ []byte) (signature []byte, err error) {
	return nil, p.signErr
}

func newTestService(
	t *testing.T,
	pub PublicKeysPublisher,
	msg SignedMessagePublisher,
	crypto CryptoProvider,
) *KeysService {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewKeysService(pub, msg, crypto, logger)
}

func TestStartGenerateDiscardsWhenWorkersCountOrIntervalIncorrect(
	t *testing.T,
) {
	tests := []struct {
		name     string
		workers  int
		interval time.Duration
		wantErr  error
	}{
		{"zero workers", 0, time.Second, service_errs.ErrBadArguments},
		{"zero interval", 1, 0, service_errs.ErrBadArguments},
		{"zero workers and interval", 0, 0, service_errs.ErrBadArguments},
		{"negative workers and interval", -1, -1, service_errs.ErrBadArguments},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pub := &fakePublicKeysPublisher{err: nil}
			msg := &fakeSignedMessagePublisher{err: nil}
			crypto := crypto_providers.NewEd25519Provider(nil)
			service := newTestService(t, pub, msg, crypto)
			if err := service.StartGenerate(context.Background(), tt.workers, tt.interval); !errors.Is(err, tt.wantErr) {
				t.Errorf("got error %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestStartGenerate_AlreadyRunning(t *testing.T) {
	service := newTestService(t,
		&fakePublicKeysPublisher{},
		&fakeSignedMessagePublisher{},
		crypto_providers.NewEd25519Provider(rand.NewChaCha8([32]byte{1})),
	)
	t.Cleanup(func() { _ = service.StopGenerate() })

	if err := service.StartGenerate(context.Background(), 2, 10*time.Millisecond); err != nil {
		t.Fatalf("setup: StartGenerate failed: %v", err)
	}

	err := service.StartGenerate(context.Background(), 2, 10*time.Millisecond)
	if !errors.Is(err, service_errs.ErrAlreadyExists) {
		t.Errorf("got error %v, want %v", err, service_errs.ErrAlreadyExists)
	}
}

func TestStopGenerate_NotRunning(t *testing.T) {
	service := newTestService(t,
		&fakePublicKeysPublisher{},
		&fakeSignedMessagePublisher{},
		crypto_providers.NewEd25519Provider(nil),
	)

	err := service.StopGenerate()
	if !errors.Is(err, service_errs.ErrNotExists) {
		t.Errorf("got error %v, want %v", err, service_errs.ErrNotExists)
	}
}

func TestStopGenerate_Lifecycle(t *testing.T) {
	service := newTestService(t,
		&fakePublicKeysPublisher{},
		&fakeSignedMessagePublisher{},
		crypto_providers.NewEd25519Provider(nil),
	)
	t.Cleanup(func() { _ = service.StopGenerate() })
	ctx := context.Background()

	if err := service.StartGenerate(ctx, 2, 10*time.Millisecond); err != nil {
		t.Fatalf("first start: %v", err)
	}
	if err := service.StopGenerate(); err != nil {
		t.Fatalf("first stop: %v", err)
	}
	if err := service.StopGenerate(); !errors.Is(err, service_errs.ErrNotExists) {
		t.Errorf("second stop: got %v, want %v", err, service_errs.ErrNotExists)
	}
	if err := service.StartGenerate(ctx, 2, 10*time.Millisecond); err != nil {
		t.Errorf("restart after stop: %v", err)
	}
}

func TestGenerateNewKeyPairFails(t *testing.T) {
	var errGen = errors.New("genErr")
	var errPub = errors.New("pubErr")
	tests := []struct {
		name    string
		crypto  CryptoProvider
		pubErr  error
		wantErr error
	}{
		{"generation fails", &failingCryptoProvider{genErr: errGen, signErr: nil}, nil, errGen},
		{"publish fails", crypto_providers.NewEd25519Provider(nil), errPub, errPub},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pub := &fakePublicKeysPublisher{err: tt.pubErr}
			service := newTestService(t,
				pub,
				&fakeSignedMessagePublisher{},
				tt.crypto,
			)

			if _, err := service.GenerateNewKeyPair(context.Background()); !errors.Is(err, tt.wantErr) {
				t.Errorf("generate key pair fail path: got %v, want %v", err, tt.wantErr)
			}

			if n := len(pub.published); n != 0 {
				t.Errorf("published %d messages", n)
			}

			if n := len(service.PublicKeys()); n != 0 {
				t.Errorf("stored %d keys wanted 0", n)
			}
		})
	}
}

func TestGenerateNewKeyPairSucceeds(t *testing.T) {
	seed := [32]byte{1}
	crypto := crypto_providers.NewEd25519Provider(rand.NewChaCha8(seed))
	expected := crypto_providers.NewEd25519Provider(rand.NewChaCha8(seed))
	pub := &fakePublicKeysPublisher{}
	service := newTestService(t,
		pub,
		&fakeSignedMessagePublisher{},
		crypto,
	)
	kp, err := service.GenerateNewKeyPair(context.Background())
	if err != nil {
		t.Fatalf("failed publishing: %v", err)
	}
	wantSec, wantPub, err := expected.GeneratePrivatePublic()
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	if !bytes.Equal(wantPub, kp.Key) {
		t.Errorf("returned public key = %x, want %x", kp.Key, wantPub)
	}
	if n := len(pub.published); n != 1 {
		t.Errorf("stored %d keys wanted 1", n)
	}
	if n := len(service.PublicKeys()); n != 1 {
		t.Errorf("stored %d keys wanted 1", n)
	}
	if !bytes.Equal(service.keyPairs[0].private, wantSec) {
		t.Errorf("stored secret key = %x, want %x", service.keyPairs[0].private, wantSec)
	}
	if pub.published[0].ID != kp.ID {
		t.Errorf("id mismatch: published is %d, key pair is %d", pub.published[0].ID, kp.ID)
	}
}

func TestGeneratePayloadSignAndPublish_NothingPublished(t *testing.T) {
	errSign := errors.New("signErr")
	errMsg := errors.New("msgErr")

	tests := []struct {
		name      string
		withKey   bool
		crypto    CryptoProvider
		msgErr    error
		wantCalls int
	}{
		{"no keys", false, crypto_providers.NewEd25519Provider(nil), nil, 0},
		{"signing fails", true, &failingCryptoProvider{signErr: errSign}, nil, 0},
		{"publish fails", true, crypto_providers.NewEd25519Provider(nil), errMsg, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := &fakeSignedMessagePublisher{err: tt.msgErr}
			service := newTestService(t, &fakePublicKeysPublisher{}, msg, tt.crypto)

			if tt.withKey {
				if _, err := service.GenerateNewKeyPair(context.Background()); err != nil {
					t.Fatalf("setup: GenerateNewKeyPair: %v", err)
				}
			}

			service.GeneratePayloadSignAndPublish(context.Background())

			if n := len(msg.published); n != 0 {
				t.Errorf("published %d messages, want 0", n)
			}
			if msg.calls != tt.wantCalls {
				t.Errorf("Publish called %d times, want %d", msg.calls, tt.wantCalls)
			}
		})
	}
}

func TestSignedMessagePublishSucceeds(t *testing.T) {
	msg := &fakeSignedMessagePublisher{}

	service := newTestService(t,
		&fakePublicKeysPublisher{},
		msg,
		crypto_providers.NewEd25519Provider(nil),
	)
	kp, err := service.GenerateNewKeyPair(context.Background())
	if err != nil {
		t.Fatalf("error while generating new key pair: %v", err)
	}
	service.GeneratePayloadSignAndPublish(context.Background())

	if len(msg.published) != 1 {
		t.Fatalf("expected to publish message but nothing was published")
	}

	publishedMessage := msg.published[0]
	if !ed25519.Verify(kp.Key, publishedMessage.Payload, publishedMessage.Signature) {
		t.Errorf("signature does not verify against the published key")
	}

	if publishedMessage.PublicKeyId != kp.ID {
		t.Errorf("public key ids mismatch on publishing message: onm published %d, on original public %d", publishedMessage.PublicKeyId, kp.ID)
	}
}
