package utils

import (
	"crypto/subtle"
	"net/http"
	"slices"
	"strings"
)

type Auth struct{}

func (Auth) Bearer(r *http.Request) string {
	if scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " "); ok && strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(token)
	}

	return ""
}

func (Auth) Match(got string, want ...string) bool {
	return got != "" && slices.ContainsFunc(want, func(w string) bool {
		return w != "" && subtle.ConstantTimeCompare([]byte(got), []byte(w)) == 1
	})
}
