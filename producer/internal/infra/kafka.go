package infra

import (
	"context"
	"encoding/json"
	"fmt"
	"learn-kafka/producer/internal/models"
	"log/slog"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
)

type PublicKeyKafkaPublisher struct {
	kafkaClient *kgo.Client
	logger      *slog.Logger
	topic       string
}

func NewPublicKeyKafkaPublisher(kafkaClient *kgo.Client, logger *slog.Logger, topic string) *PublicKeyKafkaPublisher {
	return &PublicKeyKafkaPublisher{kafkaClient: kafkaClient, logger: logger, topic: topic}
}

func (pk *PublicKeyKafkaPublisher) Publish(ctx context.Context, publicKeyMessage models.PublicKey) error {
	marshalledMsg, err := json.Marshal(publicKeyMessage)
	if err != nil {
		return fmt.Errorf("error while marshaling message: %w", err)
	}
	record := &kgo.Record{Topic: pk.topic, Key: []byte(strconv.Itoa(publicKeyMessage.ID)), Value: marshalledMsg}

	pk.kafkaClient.Produce(context.WithoutCancel(ctx), record, func(_ *kgo.Record, err error) {
		if err != nil {
			pk.logger.Error("error publishing public key message in kafka", "error", err)
		}
	})
	return nil
}

type SignedMessagePublisher struct {
	kafkaClient *kgo.Client
	logger      *slog.Logger
	topic       string
}

func NewSignedMessagePublisher(kafkaClient *kgo.Client, logger *slog.Logger, topic string) *SignedMessagePublisher {
	return &SignedMessagePublisher{kafkaClient: kafkaClient, logger: logger, topic: topic}
}

func (sk *SignedMessagePublisher) Publish(ctx context.Context, SignedMessage models.SignedMessage) error {
	marshalledMsg, err := json.Marshal(SignedMessage)
	if err != nil {
		return fmt.Errorf("error while marshaling message: %w", err)
	}
	record := &kgo.Record{Topic: sk.topic, Key: []byte(strconv.Itoa(SignedMessage.ID)), Value: marshalledMsg}

	sk.kafkaClient.Produce(context.WithoutCancel(ctx), record, func(_ *kgo.Record, err error) {
		if err != nil {
			sk.logger.Error("error publishing message in kafka", "error", err)
		}
	})
	return nil
}
