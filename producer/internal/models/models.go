package models

type SignedMessage struct {
	ID          int
	SignedKeyId int
	Payload     []byte
	Signature   []byte
}

type PublicKey struct {
	ID  int
	Key []byte
}
