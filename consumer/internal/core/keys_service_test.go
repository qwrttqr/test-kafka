package core

import (
	"context"
	"errors"
	"io"
	"learn-kafka/common/models"
	service_errs "learn-kafka/consumer/internal/errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
)

type fakePublicKeysConsumer struct {
	in chan models.PublicKey
}

func newFakePublicKeysConsumer() *fakePublicKeysConsumer {
	return &fakePublicKeysConsumer{in: make(chan models.PublicKey)}
}

func (f *fakePublicKeysConsumer) StartConsume(ctx context.Context, _ int) <-chan models.PublicKey {
	out := make(chan models.PublicKey)

	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case k := <-f.in:
				select {
				case out <- k:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out
}

func (f *fakePublicKeysConsumer) Send(k models.PublicKey) {
	f.in <- k
}

type fakeSignedMessageConsumer struct {
	batches chan []models.SignedMessage
	mu      sync.Mutex
	commits int
	err     error
}

func newFakeSignedMessageConsumer() *fakeSignedMessageConsumer {
	return &fakeSignedMessageConsumer{batches: make(chan []models.SignedMessage, 16)}
}

func (f *fakeSignedMessageConsumer) StartConsume(context.Context, int) <-chan models.SignedMessage {
	return nil // the service doesn't use it
}

func (f *fakeSignedMessageConsumer) ReadBatch(ctx context.Context, _ int) ([]models.SignedMessage, func(context.Context) error, error) {
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case b := <-f.batches:
		commit := func(context.Context) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.commits++
			return f.err
		}
		return b, commit, nil
	}
}

func (f *fakeSignedMessageConsumer) QueueBatch(b ...models.SignedMessage) {
	f.batches <- b
}

func (f *fakeSignedMessageConsumer) Commits() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.commits
}

type fakeCryptoProvider struct {
	valid bool
	err   error
}

func (f *fakeCryptoProvider) Verify(_, _, _ []byte) (bool, error) { return f.valid, f.err }

type fakeDLQStorage struct {
	mu          sync.Mutex
	inserted    []models.SignedMessage
	insertCalls int
	insertErr   error

	retry     []models.SignedMessageRetry
	succeeded []int
	retryErr  error
}

func (f *fakeDLQStorage) InsertBatch(_ context.Context, msgs []models.SignedMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.insertCalls++
	if f.insertErr != nil {
		return f.insertErr
	}
	f.inserted = append(f.inserted, msgs...)
	return nil
}

func (f *fakeDLQStorage) ProcessRetryBatch(_ context.Context, _ int, process func([]models.SignedMessageRetry) ([]int, error)) error {
	f.mu.Lock()
	rows := slices.Clone(f.retry)
	f.mu.Unlock()

	ids, err := process(rows)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.succeeded = append(f.succeeded, ids...)
	return f.retryErr
}

func (f *fakeDLQStorage) Inserted() []models.SignedMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.inserted)
}

func TestRun_DiscardsIncorrectParams(t *testing.T) {
	tests := []struct {
		name         string
		keyBuffer    int
		batchSize    int
		workersCount int
	}{
		{"zero key buffer", 0, 1, 1},
		{"negative key buffer", -1, 1, 1},
		{"zero batch size", 1, 0, 1},
		{"negative batch size", 1, -1, 1},
		{"zero workers", 1, 1, 0},
		{"negative workers", 1, 1, -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := NewKeysService(
				newFakePublicKeysConsumer(),
				newFakeSignedMessageConsumer(),
				&fakeCryptoProvider{},
				&fakeDLQStorage{},
				slog.New(slog.NewTextHandler(io.Discard, nil)),
			)
			t.Cleanup(func() { _ = service.Stop() })

			err := service.Run(context.Background(), tt.keyBuffer, tt.batchSize, tt.workersCount)
			if !errors.Is(err, service_errs.ErrBadArguments) {
				t.Errorf("got error %v, want %v", err, service_errs.ErrBadArguments)
			}
		})
	}
}

func newTestConsumerService(t *testing.T) *KeysService {
	t.Helper()
	service := NewKeysService(
		newFakePublicKeysConsumer(),
		newFakeSignedMessageConsumer(),
		&fakeCryptoProvider{},
		&fakeDLQStorage{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	t.Cleanup(func() { _ = service.Stop() })
	return service
}

func TestRun_DiscardsWhenAlreadyRunning(t *testing.T) {
	service := newTestConsumerService(t)

	err := service.Run(context.Background(), 10, 10, 1)

	if errors.Is(err, service_errs.ErrAlreadyExists) {
		t.Errorf("got error %v, but expected success", err)
	}
	err = service.Run(context.Background(), 10, 10, 1)

	if !errors.Is(err, service_errs.ErrAlreadyExists) {
		t.Errorf("was no error %v, but it was wanted", service_errs.ErrAlreadyExists)
	}
}

func TestRun_DiscardsWhenAlreadyStopped(t *testing.T) {
	service := newTestConsumerService(t)

	if err := service.Run(context.Background(), 10, 10, 1); err != nil {
		t.Fatalf("setup: Run failed: %v", err)
	}
	err := service.Stop()

	if errors.Is(err, service_errs.ErrNotExists) {
		t.Errorf("unexpected error %v, but success was expected", err)
	}

	err = service.Stop()

	if !errors.Is(err, service_errs.ErrNotExists) {
		t.Errorf("expected error %v, got %v", service_errs.ErrNotExists, err)
	}
}

func TestRunStop_Lifecycle(t *testing.T) {
	service := newTestConsumerService(t)
	ctx := context.Background()

	if err := service.Run(ctx, 10, 10, 1); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if err := service.Stop(); err != nil {
		t.Fatalf("first stop: %v", err)
	}
	if err := service.Stop(); !errors.Is(err, service_errs.ErrNotExists) {
		t.Errorf("second stop: got %v, want %v", err, service_errs.ErrNotExists)
	}
	if err := service.Run(ctx, 10, 10, 1); err != nil {
		t.Fatalf("restart after stop: %v", err)
	}
	if err := service.Stop(); err != nil {
		t.Errorf("stop after restart: %v", err)
	}
}

func TestVerifyBatch(t *testing.T) {
	msg := models.SignedMessage{Id: 11, PublicKeyId: 5, Payload: []byte("p"), Signature: []byte("s")}
	tests := []struct {
		name            string
		keyPreloaded    bool
		crypto          *fakeCryptoProvider
		wantDLQIDs      []int
		wantInsertCalls int
	}{
		{
			"public key preloaded, valid signature",
			true,
			&fakeCryptoProvider{valid: true},
			nil,
			0,
		},
		{
			"public key not preloaded, valid signature",
			false,
			&fakeCryptoProvider{valid: true},
			[]int{11},
			1,
		},
		{
			"invalid signature",
			true,
			&fakeCryptoProvider{valid: false},
			nil,
			0,
		},
		{
			"verify error",
			true,
			&fakeCryptoProvider{err: errors.New("verifErr")},
			nil,
			0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dlq := &fakeDLQStorage{}
			service := NewKeysService(
				newFakePublicKeysConsumer(),
				newFakeSignedMessageConsumer(),
				tt.crypto,
				dlq,
				slog.New(slog.NewTextHandler(io.Discard, nil)),
			)
			if tt.keyPreloaded {
				service.publicKeys[5] = []byte{1}
			}
			if err := service.verifyBatch(context.Background(), []models.SignedMessage{msg}, 1); err != nil {
				t.Fatalf("verifyBatch: %v", err)
			}

			var gotIDs []int
			for _, m := range dlq.Inserted() {
				gotIDs = append(gotIDs, m.Id)
			}

			if !slices.Equal(gotIDs, tt.wantDLQIDs) {
				t.Errorf("DLQ got IDs %v, want %v", gotIDs, tt.wantDLQIDs)
			}

			if dlq.insertCalls != tt.wantInsertCalls {
				t.Errorf("InsertBatch called %d times, want %d", dlq.insertCalls, tt.wantInsertCalls)
			}
		})
	}
}

func TestVerifyRetryBatch(t *testing.T) {
	msg := models.SignedMessageRetry{
		Id: 11, MessageId: 12, PublicKeyId: 5,
		Payload: []byte("p"), Signature: []byte("s"),
	}

	tests := []struct {
		name         string
		keyPreloaded bool
		crypto       *fakeCryptoProvider
		wantIDs      []int
	}{
		{"known key, valid signature", true, &fakeCryptoProvider{valid: true}, []int{11}},
		{"unknown key", false, &fakeCryptoProvider{valid: true}, nil},
		{"invalid signature", true, &fakeCryptoProvider{valid: false}, nil},
		{"verify error", true, &fakeCryptoProvider{err: errors.New("boom")}, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := NewKeysService(
				newFakePublicKeysConsumer(),
				newFakeSignedMessageConsumer(),
				tt.crypto,
				&fakeDLQStorage{},
				slog.New(slog.NewTextHandler(io.Discard, nil)),
			)
			if tt.keyPreloaded {
				service.publicKeys[5] = []byte{1}
			}

			succeededIds, err := service.verifyRetryBatch(context.Background(), []models.SignedMessageRetry{msg})

			if err != nil {
				t.Fatalf("verifyRetryBatch: %v", err)
			}

			if !slices.Equal(succeededIds, tt.wantIDs) {
				t.Errorf("succeeded IDs = %v, want %v", succeededIds, tt.wantIDs)
			}
		})
	}
}

func TestVerifyRetryBatch_NotAllMessagesSucceeded(t *testing.T) {
	msgs := []models.SignedMessageRetry{
		{
			Id:          11,
			MessageId:   12,
			PublicKeyId: 5,
			Payload:     []byte("p"),
			Signature:   []byte("s"),
		},
		{
			Id:          12,
			MessageId:   13,
			PublicKeyId: 5,
			Payload:     []byte("p"),
			Signature:   []byte("s"),
		},
		{
			Id:          13,
			MessageId:   14,
			PublicKeyId: 6,
			Payload:     []byte("p"),
			Signature:   []byte("s"),
		},
	}

	service := NewKeysService(
		newFakePublicKeysConsumer(),
		newFakeSignedMessageConsumer(),
		&fakeCryptoProvider{valid: true},
		&fakeDLQStorage{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	service.publicKeys[5] = []byte{1}

	got, err := service.verifyRetryBatch(context.Background(), msgs)
	if err != nil {
		t.Fatalf("verifyRetryBatch: %v", err)
	}

	want := []int{11, 12}
	if !slices.Equal(got, want) {
		t.Errorf("succeeded IDs = %v, want %v", got, want)
	}
}
