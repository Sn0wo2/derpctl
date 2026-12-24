package httpx

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common/db"
	"github.com/go-resty/resty/v2"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

const (
	maxBodyBytes = 4 << 20
	defaultLimit = 1000
	maxLimit     = 5000
)

type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return e.Message }

func Bind(c *echo.Context, dst any) error {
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

func ErrorHandler(c *echo.Context, err error) {
	var (
		apiErr      *Error
		httpErr     *echo.HTTPError
		statusCoder echo.HTTPStatusCoder
		conflict    db.ConflictError
		invalid     db.InvalidError
	)

	status, message := http.StatusInternalServerError, "internal error"

	switch {
	case errors.As(err, &apiErr):
		status, message = apiErr.Status, apiErr.Message
	case errors.As(err, &conflict):
		status, message = http.StatusConflict, err.Error()
	case errors.As(err, &invalid):
		status, message = http.StatusUnprocessableEntity, err.Error()
	case errors.Is(err, gorm.ErrRecordNotFound):
		status, message = http.StatusNotFound, "not found"
	case errors.As(err, &httpErr):
		status, message = httpErr.Code, httpErr.Message
		if status == http.StatusRequestEntityTooLarge {
			message = "request body too large"
		}
	case errors.As(err, &statusCoder):
		if code := statusCoder.StatusCode(); code != 0 {
			status = code
			message = cmp.Or(http.StatusText(code), "internal error")
		}
	default:
		_ = caelum.Error("api request failed", caelum.Err(err))
	}

	if status == http.StatusUnauthorized {
		c.Response().Header().Set("WWW-Authenticate", "Bearer")
	}

	_ = c.JSON(status, map[string]string{"error": message})
}

func Invalid(format string, args ...any) error {
	return &Error{http.StatusUnprocessableEntity, fmt.Sprintf(format, args...)}
}

func Conflict(format string, args ...any) error {
	return &Error{http.StatusConflict, fmt.Sprintf(format, args...)}
}

func NotFound() error     { return &Error{http.StatusNotFound, "not found"} }
func Unauthorized() error { return &Error{http.StatusUnauthorized, "unauthorized"} }
func Internal() error     { return &Error{http.StatusInternalServerError, "internal error"} }

func TimeParam(s, name string, fallback time.Time) (time.Time, error) {
	if s == "" {
		return fallback, nil
	}

	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, Invalid("%s must be an RFC3339 timestamp", name)
	}

	return t.UTC(), nil
}

func Call(ctx context.Context, client *resty.Client, method, path string, in, out any) error {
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

func Page(c *echo.Context) (limit, offset int, err error) {
	limit = defaultLimit
	if s := c.QueryParam("limit"); s != "" {
		if limit, err = strconv.Atoi(s); err != nil || limit < 1 {
			return 0, 0, Invalid("limit must be a positive integer")
		}

		limit = min(limit, maxLimit)
	}

	if s := c.QueryParam("offset"); s != "" {
		if offset, err = strconv.Atoi(s); err != nil || offset < 0 {
			return 0, 0, Invalid("offset must be a non-negative integer")
		}
	}

	return limit, offset, nil
}

func ID(c *echo.Context) (uint, error) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 32)
	if err != nil || id == 0 {
		return 0, NotFound()
	}

	return uint(id), nil
}

func QueryID(c *echo.Context, name string) (*uint, error) {
	s := c.QueryParam(name)
	if s == "" {
		return nil, nil //nolint:nilnil
	}

	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return nil, Invalid("%s must be a non-negative integer", name)
	}

	id := uint(v)

	return &id, nil
}

type CRUD struct{ Changed func() }

func (cr CRUD) List[T, V any](c *echo.Context, database *gorm.DB, view func([]T) ([]V, error), order string, scope func(*gorm.DB) *gorm.DB, search ...string) error {
	limit, offset, err := Page(c)
	if err != nil {
		return err
	}

	views, total, err := db.List(database, db.Page{
		Limit: limit, Offset: offset, Search: c.QueryParam("q"), SearchColumns: search, Order: order, Scope: scope,
	}, view)
	if err != nil {
		return err
	}

	c.Response().Header().Set("X-Total-Count", strconv.FormatInt(total, 10))

	return c.JSON(http.StatusOK, views)
}

func (cr CRUD) Get[T, V any](c *echo.Context, database *gorm.DB, view func([]T) ([]V, error)) error {
	id, err := ID(c)
	if err != nil {
		return err
	}

	var row T
	if err := database.First(&row, id).Error; err != nil {
		return err
	}

	views, err := view([]T{row})
	if err != nil {
		return err
	}

	return c.JSON(http.StatusOK, views[0])
}

func (cr CRUD) Create[T, I, V any](c *echo.Context, database *gorm.DB, seed T, apply func(*I, *gorm.DB, *T) error, view func([]T) ([]V, error)) error {
	var in I
	if err := Bind(c, &in); err != nil {
		return err
	}

	err := database.Transaction(func(tx *gorm.DB) error {
		if err := apply(&in, tx, &seed); err != nil {
			return err
		}

		return tx.Create(&seed).Error
	})
	if err != nil {
		return err
	}

	cr.Changed()

	views, err := view([]T{seed})
	if err != nil {
		return err
	}

	return c.JSON(http.StatusCreated, views[0])
}

func (cr CRUD) Patch[T, I, V any](c *echo.Context, database *gorm.DB, columns []string, apply func(*I, *gorm.DB, *T) error, view func([]T) ([]V, error)) error {
	id, err := ID(c)
	if err != nil {
		return err
	}

	var in I
	if err := Bind(c, &in); err != nil {
		return err
	}

	var row T

	err = database.Transaction(func(tx *gorm.DB) error {
		if err := tx.First(&row, id).Error; err != nil {
			return err
		}

		if err := apply(&in, tx, &row); err != nil {
			return err
		}

		return tx.Model(&row).Select(columns).Updates(&row).Error
	})
	if err != nil {
		return err
	}

	cr.Changed()

	views, err := view([]T{row})
	if err != nil {
		return err
	}

	return c.JSON(http.StatusOK, views[0])
}

func (cr CRUD) Delete[T any](c *echo.Context, database *gorm.DB, cleanup func(*gorm.DB, uint) error) error {
	id, err := ID(c)
	if err != nil {
		return err
	}

	err = database.Transaction(func(tx *gorm.DB) error {
		res := tx.Delete(new(T), id)
		switch {
		case res.Error != nil:
			return res.Error
		case res.RowsAffected == 0:
			return NotFound()
		case cleanup != nil:
			return cleanup(tx, id)
		}

		return nil
	})
	if err != nil {
		return err
	}

	cr.Changed()

	return c.NoContent(http.StatusNoContent)
}
