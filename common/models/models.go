package models

import "time"

type SignedMessage struct {
	ID          int
	SignedKeyId int
	Payload     []byte
	Signature   []byte
}

type SignedMessageRetry struct {
	Id               int       `db:"id"`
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

type DLQMessage struct {
	Id               int
	PublicKeyId      int
	Payload          []byte
	Signature        []byte
	Attempts         int
	NextAttemptAfter time.Time
}
