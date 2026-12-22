package manager

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/Sn0wo2/caelum"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/logx"
)

const maxBodyBytes = 4 << 20

type apiError struct {
	status int
	msg    string
}

func (e *apiError) Error() string { return e.msg }

var (
	errNotFound     = &apiError{http.StatusNotFound, "not found"}
	errUnauthorized = &apiError{http.StatusUnauthorized, "unauthorized"}
	errInternal     = &apiError{http.StatusInternalServerError, "internal error"}
)

func invalid(format string, args ...any) error {
	return &apiError{http.StatusUnprocessableEntity, fmt.Sprintf(format, args...)}
}

func conflict(format string, args ...any) error {
	return &apiError{http.StatusConflict, fmt.Sprintf(format, args...)}
}

type apiFunc func(http.ResponseWriter, *http.Request) error

type router struct{ *http.ServeMux }

func (rt router) handle(pattern string, fn apiFunc) {
	rt.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		if err := fn(w, r); err != nil {
			fail(w, err)
		}
	})
}

func fail(w http.ResponseWriter, err error) {
	var apiErr *apiError

	switch {
	case errors.As(err, &apiErr):
	case errors.Is(err, gorm.ErrRecordNotFound):
		apiErr = errNotFound
	default:
		logx.Error("api request failed", caelum.Err(err))

		apiErr = errInternal
	}

	if apiErr.status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}

	writeJSON(w, apiErr.status, map[string]string{"error": apiErr.msg})
}

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()

	err := dec.Decode(dst)
	if err == nil {
		switch _, tail := dec.Token(); {
		case tail == nil:
			err = errors.New("unexpected data after the JSON value")
		case !errors.Is(tail, io.EOF):
			err = tail
		}
	}

	var tooBig *http.MaxBytesError

	switch {
	case err == nil, errors.Is(err, io.EOF):
		return nil
	case errors.As(err, &tooBig):
		return &apiError{http.StatusRequestEntityTooLarge, "request body too large"}
	default:
		return &apiError{http.StatusBadRequest, "invalid JSON body: " + err.Error()}
	}
}

func pathID(r *http.Request) (uint, error) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 32)
	if err != nil || id == 0 {
		return 0, errNotFound
	}

	return uint(id), nil
}

func uintParam(r *http.Request, name string) (*uint, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return nil, nil //nolint:nilnil // nil means the parameter is absent
	}

	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return nil, invalid("%s must be a non-negative integer", name)
	}

	id := uint(v)

	return &id, nil
}

func bearerToken(r *http.Request) string {
	if scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " "); ok && strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(token)
	}

	return ""
}

func tokenMatches(got string, want ...string) bool {
	return got != "" && slices.ContainsFunc(want, func(w string) bool {
		return subtle.ConstantTimeCompare([]byte(got), []byte(w)) == 1
	})
}

func randomToken(prefix string) string {
	raw := make([]byte, 24)
	_, _ = rand.Read(raw)

	return prefix + base64.RawURLEncoding.EncodeToString(raw)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(v); err != nil {
		logx.Error("write response", caelum.Err(err))
	}
}
