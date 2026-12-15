package models

import "time"

type SignedMessage struct {
	Id          int
	PublicKeyId int
	Payload     []byte
	Signature   []byte
}

type SignedMessageRetry struct {
	Id               int       `db:"id"`
	MessageId        int       `db:"message_id"`
	PublicKeyId      int       `db:"public_key_id"`
	Payload          []byte    `db:"payload"`
	Signature        []byte    `db:"signature"`
	Attempts         int       `db:"attempts"`
	NextAttemptAfter time.Time `db:"next_attempt_after"`
}

type PublicKey struct {
	ID  int
	Key []byte
}
