package store

import (
	"errors"
	"strings"

	"tailscale.com/types/key"
)

const nodeKeyPrefix = "nodekey:"

func NormalizeNodeKey(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", errors.New("empty node key")
	}

	var k key.NodePublic
	if err := k.UnmarshalText([]byte(nodeKeyPrefix + strings.TrimPrefix(s, nodeKeyPrefix))); err != nil {
		return "", err
	}

	return k.String(), nil
}
