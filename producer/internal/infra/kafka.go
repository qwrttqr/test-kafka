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
