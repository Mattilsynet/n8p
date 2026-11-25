package n8p

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/Mattilsynet/n8p/pkg/msgcrypto"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

const (
	// CryptoFromHeader carries the caller's curve public key on an encrypted
	// request. endToEndHeaders strips it, and every other X-N8p-* header, from
	// upstream requests and responses.
	CryptoFromHeader = "X-N8p-From"
	// CryptoHintHeader marks a reply as sealed. It is a routing hint only:
	// successfully opening the body is the actual integrity check.
	CryptoHintHeader = "X-N8p-Encrypted"
	// SealedOverhead is the wire overhead added by msgcrypto: the "xkv1"
	// version, the 24-byte nonce, and the Poly1305 tag.
	SealedOverhead = 4 + 24 + 16
)

type cryptoConfig struct {
	key     *msgcrypto.Key
	require bool
	trusted map[string]struct{}
}

type sealContext struct {
	key    *msgcrypto.Key
	sender string
}

// WithCryptoKey enables message encryption with a stable key. Every replica in
// the queue group must use the same key, so per-process ephemeral keys are not
// supported.
func WithCryptoKey(key *msgcrypto.Key) Option {
	return func(p *Proxy) error {
		if key == nil || key.PublicKey() == "" {
			return errors.New("crypto key is not initialized")
		}
		p.cryptoState().key = key
		return nil
	}
}

// WithRequireEncryption rejects unsealed requests. Without it, plaintext
// requests continue to work and encryption is opportunistic.
func WithRequireEncryption() Option {
	return func(p *Proxy) error {
		p.cryptoState().require = true
		return nil
	}
}

// WithTrustedClients restricts encrypted requests to the listed curve public
// keys. Configuring an allowlist also requires encryption: otherwise a
// plaintext caller could bypass it.
func WithTrustedClients(publicKeys ...string) Option {
	return func(p *Proxy) error {
		if len(publicKeys) == 0 {
			return errors.New("at least one trusted client key is required")
		}
		c := p.cryptoState()
		if c.trusted == nil {
			c.trusted = make(map[string]struct{}, len(publicKeys))
		}
		for _, key := range publicKeys {
			if !nkeys.IsValidPublicCurveKey(key) {
				return fmt.Errorf("invalid trusted client curve public key %q", key)
			}
			c.trusted[key] = struct{}{}
		}
		c.require = true
		return nil
	}
}

func (p *Proxy) cryptoState() *cryptoConfig {
	if p.crypto == nil {
		p.crypto = &cryptoConfig{}
	}
	return p.crypto
}

func (p *Proxy) validateCrypto() error {
	if p.crypto == nil {
		return nil
	}
	if p.crypto.require && p.crypto.key == nil {
		return errors.New("requiring encryption also requires a crypto key")
	}
	return nil
}

// openRequest decrypts msg.Data in place when the caller supplied a key. It
// replies and returns false on any policy or decryption failure, so ciphertext
// is never forwarded upstream.
func (p *Proxy) openRequest(nc *nats.Conn, msg *nats.Msg) (*sealContext, bool) {
	sender := msg.Header.Get(CryptoFromHeader)
	if sender == "" {
		if p.crypto != nil && p.crypto.require {
			replyError(nc, msg.Reply, http.StatusBadRequest, "encryption_required")
			return nil, false
		}
		return nil, true
	}
	if p.crypto == nil || p.crypto.key == nil {
		replyError(nc, msg.Reply, http.StatusBadGateway, "encryption_not_configured")
		return nil, false
	}
	if !nkeys.IsValidPublicCurveKey(sender) {
		replyError(nc, msg.Reply, http.StatusBadRequest, "invalid_sender_key")
		return nil, false
	}
	if len(p.crypto.trusted) != 0 {
		if _, ok := p.crypto.trusted[sender]; !ok {
			replyError(nc, msg.Reply, http.StatusForbidden, "untrusted_sender")
			return nil, false
		}
	}
	seal := &sealContext{key: p.crypto.key, sender: sender}
	plaintext, err := seal.key.Open(msg.Data, sender)
	if err != nil {
		replyErrorTo(nc, msg.Reply, http.StatusBadRequest, "decrypt_failed", seal)
		return nil, false
	}
	msg.Data = plaintext
	return seal, true
}
