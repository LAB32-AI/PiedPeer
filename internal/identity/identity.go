// Package identity manages the node's Ed25519 key.
// The peer ID is derived from the public key. The key file has mode 0600 and
// its content is never logged.
package identity

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

type Identity struct {
	Priv crypto.PrivKey
	ID   peer.ID
}

const keyFile = "identity.key"

// LoadOrCreate reads the key from dataDir, creating it on first use.
func LoadOrCreate(dataDir string) (*Identity, error) {
	p := filepath.Join(dataDir, keyFile)
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		priv, _, err := crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			return nil, err
		}
		raw, err = crypto.MarshalPrivateKey(priv)
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(p, raw, 0o600); err != nil {
			return nil, err
		}
		return fromPriv(priv)
	}
	if err != nil {
		return nil, err
	}
	if st, err := os.Stat(p); err == nil && st.Mode().Perm()&0o077 != 0 {
		// Repair permissions instead of failing: the user may have copied the file.
		if err := os.Chmod(p, 0o600); err != nil {
			return nil, fmt.Errorf("identity: key file is readable by others and chmod failed: %w", err)
		}
	}
	priv, err := crypto.UnmarshalPrivateKey(raw)
	if err != nil {
		return nil, fmt.Errorf("identity: cannot parse key file: %w", err)
	}
	if priv.Type() != crypto.Ed25519 {
		return nil, errors.New("identity: key is not Ed25519")
	}
	return fromPriv(priv)
}

func fromPriv(priv crypto.PrivKey) (*Identity, error) {
	id, err := peer.IDFromPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	return &Identity{Priv: priv, ID: id}, nil
}

// Sign signs domain || msg. The domain string separates signature uses so a
// signature made for one purpose cannot be replayed for another.
func (i *Identity) Sign(domain string, msg []byte) ([]byte, error) {
	return i.Priv.Sign(append([]byte(domain), msg...))
}

// Verify checks a signature made by the peer with the given ID. The public
// key is taken from the peer ID itself (Ed25519 peer IDs embed it).
func Verify(signer peer.ID, domain string, msg, sig []byte) error {
	pub, err := signer.ExtractPublicKey()
	if err != nil {
		return fmt.Errorf("identity: peer ID carries no public key: %w", err)
	}
	ok, err := pub.Verify(append([]byte(domain), msg...), sig)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("identity: bad signature")
	}
	return nil
}
