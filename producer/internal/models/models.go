package models

type SignedMessage struct {
	payload   []byte
	signature []byte
}

type PublicKey struct {
	ID  int
	key []byte
}
