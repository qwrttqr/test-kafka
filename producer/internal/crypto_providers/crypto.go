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

func (p *Ed25519Provider) GeneratePrivatePublic() ([]byte, []byte, error) {
	pub, sec, err := ed25519.GenerateKey(p.randGen)
	if err != nil {
		return nil, nil, fmt.Errorf("error generating private public pair: %w", err)
	}
	return sec, pub, nil
}

func (p *Ed25519Provider) SignPayload(privateKey []byte, payload []byte) (signature []byte, err error) {
	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("invalid private key size: got %d bytes, expected %d", len(privateKey), ed25519.PrivateKeySize)
	}
	func() {
		signature = ed25519.Sign(privateKey, payload)
	}()
	return signature, nil
}
