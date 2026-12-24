package middleware

import (
	"github.com/Sn0wo2/derpctl/internal/common/auth"
	httpx "github.com/Sn0wo2/derpctl/internal/common/http"
	"github.com/labstack/echo/v5"
)

type Auth struct{ Tokens []string }

func (a Auth) Handle(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c *echo.Context) error {
		if !auth.Match(auth.Bearer(c.Request()), a.Tokens...) {
			return httpx.Unauthorized()
		}

		return next(c)
	}
}
