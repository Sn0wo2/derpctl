package utils

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/go-resty/resty/v2"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

const (
	maxBodyBytes = 4 << 20
	defaultLimit = 1000
	maxLimit     = 5000
)

type HTTP struct{}

type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return e.Message }

func (HTTP) Bind(c *echo.Context, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(c.Response(), c.Request().Body, maxBodyBytes))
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
		return &Error{http.StatusRequestEntityTooLarge, "request body too large"}
	}

	return &Error{http.StatusBadRequest, "invalid JSON body: " + err.Error()}
}

func (HTTP) ErrorHandler(c *echo.Context, err error) {
	var (
		apiErr  *Error
		httpErr *echo.HTTPError
	)

	status, message := http.StatusInternalServerError, "internal error"

	switch {
	case errors.As(err, &apiErr):
		status, message = apiErr.Status, apiErr.Message
	case errors.Is(err, gorm.ErrRecordNotFound):
		status, message = http.StatusNotFound, "not found"
	case errors.As(err, &httpErr):
		status, message = httpErr.Code, httpErr.Message
		if status == http.StatusRequestEntityTooLarge {
			message = "request body too large"
		}
	default:
		_ = caelum.Error("api request failed", caelum.Err(err))
	}

	if status == http.StatusUnauthorized {
		c.Response().Header().Set("WWW-Authenticate", "Bearer")
	}

	_ = c.JSON(status, map[string]string{"error": message})
}

func (HTTP) Invalid(format string, args ...any) error {
	return &Error{http.StatusUnprocessableEntity, fmt.Sprintf(format, args...)}
}

func (HTTP) Conflict(format string, args ...any) error {
	return &Error{http.StatusConflict, fmt.Sprintf(format, args...)}
}

func (HTTP) NotFound() error     { return &Error{http.StatusNotFound, "not found"} }
func (HTTP) Unauthorized() error { return &Error{http.StatusUnauthorized, "unauthorized"} }
func (HTTP) Internal() error     { return &Error{http.StatusInternalServerError, "internal error"} }

func (HTTP) TimeParam(s, name string, fallback time.Time) (time.Time, error) {
	if s == "" {
		return fallback, nil
	}

	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, HTTP{}.Invalid("%s must be an RFC3339 timestamp", name)
	}

	return t.UTC(), nil
}

func (HTTP) Call(ctx context.Context, client *resty.Client, method, path string, in, out any) error {
	r := client.R().SetContext(ctx)
	if in != nil {
		r.SetBody(in)
	}

	if out != nil {
		r.SetResult(out)
	}

	resp, err := r.Execute(method, path)
	if err != nil {
		return err
	}

	if !resp.IsSuccess() {
		return fmt.Errorf("%s %s: %s: %s", method, path, resp.Status(), bytes.TrimSpace(resp.Body()))
	}

	return nil
}

func (HTTP) Page(c *echo.Context) (limit, offset int, err error) {
	limit = defaultLimit
	if s := c.QueryParam("limit"); s != "" {
		if limit, err = strconv.Atoi(s); err != nil || limit < 1 {
			return 0, 0, HTTP{}.Invalid("limit must be a positive integer")
		}

		limit = min(limit, maxLimit)
	}

	if s := c.QueryParam("offset"); s != "" {
		if offset, err = strconv.Atoi(s); err != nil || offset < 0 {
			return 0, 0, HTTP{}.Invalid("offset must be a non-negative integer")
		}
	}

	return limit, offset, nil
}
