package core

import (
	"context"
	"learn-kafka/producer/internal/models"
)

type PublicKeysPublisher interface {
	Publish(context.Context, models.PublicKey) error
}

type SignedMessagePublisher interface {
	Publish(context.Context, models.SignedMessage) error
}

type KeysService struct {
	publicKeysPublisher    PublicKeysPublisher
	signedMessagePublisher SignedMessagePublisher
}

func NewKeysService(publicKeysPublisher PublicKeysPublisher, signedMessagePublisher SignedMessagePublisher) *KeysService {
	return &KeysService{publicKeysPublisher: publicKeysPublisher, signedMessagePublisher: signedMessagePublisher}
}
