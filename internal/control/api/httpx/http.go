package httpx

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

func Bind(c *echo.Context, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(c.Response(), c.Request().Body, 4<<20))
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

	if err == nil || errors.Is(err, io.EOF) {
		return nil
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return echo.NewHTTPError(http.StatusRequestEntityTooLarge, "request body too large")
	}

	return echo.NewHTTPError(http.StatusBadRequest, "invalid JSON body: "+err.Error())
}

func ErrorHandler(c *echo.Context, err error) {
	var statusCoder echo.HTTPStatusCoder

	status, message := http.StatusInternalServerError, "internal error"

	if _, ok := errors.AsType[storage.ConflictError](err); ok {
		status, message = http.StatusConflict, err.Error()
	} else if _, ok := errors.AsType[storage.InvalidError](err); ok {
		status, message = http.StatusUnprocessableEntity, err.Error()
	} else if errors.Is(err, gorm.ErrRecordNotFound) {
		status, message = http.StatusNotFound, "not found"
	} else if httpErr, ok := errors.AsType[*echo.HTTPError](err); ok {
		status, message = httpErr.Code, httpErr.Message
		if status == http.StatusRequestEntityTooLarge {
			message = "request body too large"
		}
	} else if errors.As(err, &statusCoder) {
		if code := statusCoder.StatusCode(); code != 0 {
			status = code
			message = cmp.Or(http.StatusText(code), "internal error")
		}
	} else {
		_ = caelum.Error("api request failed", caelum.Err(err))
	}

	if status == http.StatusUnauthorized {
		c.Response().Header().Set("WWW-Authenticate", "Bearer")
	}

	_ = c.JSON(status, map[string]string{"error": message})
}

func Invalid(format string, args ...any) error {
	return &echo.HTTPError{Code: http.StatusUnprocessableEntity, Message: fmt.Sprintf(format, args...)}
}

var (
	ErrNotFound     = echo.NewHTTPError(http.StatusNotFound, "not found")
	ErrUnauthorized = echo.NewHTTPError(http.StatusUnauthorized, "unauthorized")
	ErrInternal     = echo.NewHTTPError(http.StatusInternalServerError, "internal error")
)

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

func ID(c *echo.Context) (uint, error) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 32)
	if err != nil || id == 0 {
		return 0, ErrNotFound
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

	return new(uint(v)), nil
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

type CRUD struct{ Changed func() }

func (cr CRUD) List[T, V any](c *echo.Context, database *gorm.DB, view func([]T) ([]V, error), order string, scope func(*gorm.DB) *gorm.DB, search ...string) error {
	limit, err := echo.QueryParamOr(c, "limit", 1000)
	if err != nil || limit < 1 {
		return Invalid("limit must be a positive integer")
	}

	offset, err := echo.QueryParamOr(c, "offset", 0)
	if err != nil || offset < 0 {
		return Invalid("offset must be a non-negative integer")
	}

	q := database.Model(new(T))
	if scope != nil {
		q = scope(q)
	}

	if s := strings.TrimSpace(c.QueryParam("q")); s != "" && len(search) > 0 {
		conds := make([]string, len(search))
		for i, column := range search {
			conds[i] = column + ` LIKE ? ESCAPE '\'`
		}

		q = q.Where("("+strings.Join(conds, " OR ")+")", slices.Repeat([]any{"%" + likeEscaper.Replace(s) + "%"}, len(search))...)
	}

	q = q.Session(&gorm.Session{})

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return err
	}

	var rows []T
	if err := q.Order(order).Limit(min(limit, 5000)).Offset(offset).Find(&rows).Error; err != nil {
		return err
	}

	views, err := view(rows)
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
			return ErrNotFound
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
