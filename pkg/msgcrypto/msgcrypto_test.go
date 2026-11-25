package msgcrypto

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	sender := mustGenerate(t)
	recipient := mustGenerate(t)

	plaintext := []byte("hello n8p")
	sealed, err := sender.Seal(plaintext, recipient.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	if string(sealed) == string(plaintext) {
		t.Fatal("ciphertext equals plaintext")
	}

	opened, err := recipient.Open(sealed, sender.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	if string(opened) != string(plaintext) {
		t.Fatalf("opened %q, want %q", opened, plaintext)
	}
}

func TestEmptyPlaintextRoundTrip(t *testing.T) {
	sender := mustGenerate(t)
	recipient := mustGenerate(t)

	sealed, err := sender.Seal(nil, recipient.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	if len(sealed) == 0 {
		t.Fatal("sealed empty messages still carry version, nonce and tag")
	}

	opened, err := recipient.Open(sealed, sender.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	if len(opened) != 0 {
		t.Fatalf("opened %q, want empty", opened)
	}
}

func TestWrongKeyFails(t *testing.T) {
	sender := mustGenerate(t)
	recipient := mustGenerate(t)
	wrongRecipient := mustGenerate(t)

	sealed, err := sender.Seal([]byte("secret"), recipient.PublicKey())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := wrongRecipient.Open(sealed, sender.PublicKey()); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("got %v, want ErrDecrypt", err)
	}
}

func TestTamperedCiphertextFails(t *testing.T) {
	sender := mustGenerate(t)
	recipient := mustGenerate(t)

	sealed, err := sender.Seal([]byte("secret"), recipient.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	sealed[len(sealed)-1] ^= 0xff

	if _, err := recipient.Open(sealed, sender.PublicKey()); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("got %v, want ErrDecrypt", err)
	}
}

func TestTruncatedCiphertextFails(t *testing.T) {
	sender := mustGenerate(t)
	recipient := mustGenerate(t)

	sealed, err := sender.Seal([]byte("secret"), recipient.PublicKey())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := recipient.Open(sealed[:10], sender.PublicKey()); err == nil {
		t.Fatal("truncated ciphertext was accepted")
	}
}

func TestInvalidKeys(t *testing.T) {
	key := mustGenerate(t)

	if _, err := key.Seal([]byte("x"), "not-a-key"); !errors.Is(err, ErrInvalidRecipient) {
		t.Fatalf("got %v, want ErrInvalidRecipient", err)
	}
	if _, err := key.Open([]byte("x"), "not-a-key"); !errors.Is(err, ErrInvalidSender) {
		t.Fatalf("got %v, want ErrInvalidSender", err)
	}
}

func TestSeedRoundTrip(t *testing.T) {
	key := mustGenerate(t)

	seed, err := key.kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	defer zero(seed)

	fromSeed, err := FromSeed(seed)
	if err != nil {
		t.Fatal(err)
	}
	defer fromSeed.Wipe()
	if key.PublicKey() != fromSeed.PublicKey() {
		t.Fatalf("public key %q, want %q", fromSeed.PublicKey(), key.PublicKey())
	}
}

func TestFromSeedFileRejectsLoosePermissions(t *testing.T) {
	key := mustGenerate(t)
	seed, err := key.kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	defer zero(seed)

	path := filepath.Join(t.TempDir(), "seed")
	if err := os.WriteFile(path, seed, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := FromSeedFile(path); err == nil {
		t.Fatal("group/world-readable seed was accepted")
	}

	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := FromSeedFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Wipe()
	if key.PublicKey() != loaded.PublicKey() {
		t.Fatalf("public key %q, want %q", loaded.PublicKey(), key.PublicKey())
	}
}

func TestNilKey(t *testing.T) {
	var key *Key
	if _, err := key.Seal([]byte("x"), "X"); err == nil || err.Error() != "msgcrypto: key is not initialized" {
		t.Fatalf("got %v", err)
	}
	if key.PublicKey() != "" {
		t.Fatal("nil key has a public key")
	}
	key.Wipe()
}

func mustGenerate(t *testing.T) *Key {
	t.Helper()
	key, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Wipe)
	return key
}
