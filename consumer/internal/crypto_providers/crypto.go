package crypto_providers

import (
	"crypto/ed25519"
	"fmt"
	"io"
)

type Ed25519Provider struct {
	randGen io.Reader
}

func NewEd25519Provider(gen io.Reader) *Ed25519Provider {
	return &Ed25519Provider{randGen: gen}
}

func (p *Ed25519Provider) Verify(message []byte, pubKeyBytes []byte, sigBytes []byte) (bool, error) {
	if len(pubKeyBytes) != ed25519.PublicKeySize {
		return false, fmt.Errorf("invalid public key size: got %d, want %d", len(pubKeyBytes), ed25519.PublicKeySize)
	}
	return ed25519.Verify(ed25519.PublicKey(pubKeyBytes), message, sigBytes), nil
}
