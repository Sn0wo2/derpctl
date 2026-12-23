package middleware

import (
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/labstack/echo/v5"
)

type Auth struct{ Tokens []string }

func (a Auth) Handle(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c *echo.Context) error {
		if !(utils.Auth{}).Match((utils.Auth{}).Bearer(c.Request()), a.Tokens...) {
			return utils.HTTP{}.Unauthorized()
		}

		return next(c)
	}
}
