package common

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"slices"
	"strings"

	"tailscale.com/types/key"
)

func Bearer(r *http.Request) string {
	if scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " "); ok && strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(token)
	}

	return ""
}

func MatchToken(got string, want ...string) bool {
	return got != "" && slices.ContainsFunc(want, func(w string) bool {
		return w != "" && subtle.ConstantTimeCompare([]byte(got), []byte(w)) == 1
	})
}

func NormalizeNodeKey(s string) (string, error) {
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
