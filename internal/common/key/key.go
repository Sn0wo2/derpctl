package nodekey

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"tailscale.com/atomicfile"
	"tailscale.com/types/key"
)

func Load(path string) (key.NodePrivate, error) {
	var f struct {
		PrivateKey key.NodePrivate `json:"PrivateKey"`
	}

	switch data, err := os.ReadFile(path); { //nolint:gosec
	case err == nil:
		if err = json.Unmarshal(data, &f); err == nil && f.PrivateKey.IsZero() {
			err = errors.New("missing private key")
		}

		if err != nil {
			return key.NodePrivate{}, fmt.Errorf("read %s: %w", path, err)
		}

		return f.PrivateKey, nil
	case !errors.Is(err, fs.ErrNotExist):
		return key.NodePrivate{}, err
	}

	f.PrivateKey = key.NewNode()

	data, err := json.Marshal(f)
	if err != nil {
		return key.NodePrivate{}, err
	}

	return f.PrivateKey, atomicfile.WriteFile(path, data, 0o600)
}

func Normalize(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", errors.New("empty node key")
	}

	var k key.NodePublic
	if err := k.UnmarshalText([]byte("nodekey:" + strings.TrimPrefix(s, "nodekey:"))); err != nil {
		return "", err
	}

	return k.String(), nil
}
