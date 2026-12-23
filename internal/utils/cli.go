package utils

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

type CLI struct{}

type Field struct {
	Flag, Key, Kind, Usage string
}

type Query struct{ Flag, Usage string }

func (CLI) Env(fs *pflag.FlagSet, prefixes ...string) error {
	var errs []error

	fs.VisitAll(func(f *pflag.Flag) {
		if f.Changed {
			return
		}

		for _, prefix := range prefixes {
			if v, ok := os.LookupEnv(prefix + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))); ok {
				errs = append(errs, fs.Set(f.Name, v))

				return
			}
		}
	})

	return errors.Join(errs...)
}

func (CLI) Bind(cmd *cobra.Command, fields []Field) {
	fs := cmd.Flags()

	for _, f := range fields {
		switch f.Kind {
		case "int":
			fs.Int64(f.Flag, 0, f.Usage)
		case "bool":
			fs.Bool(f.Flag, false, f.Usage)
		case "strings", "ids":
			fs.StringSlice(f.Flag, nil, f.Usage)
		default:
			fs.String(f.Flag, "", f.Usage)
		}
	}
}

func (CLI) Collect(cmd *cobra.Command, fields []Field) (map[string]any, error) {
	fs := cmd.Flags()
	body := map[string]any{}

	for _, f := range fields {
		if !fs.Lookup(f.Flag).Changed {
			continue
		}

		switch f.Kind {
		case "int":
			v, err := fs.GetInt64(f.Flag)
			if err != nil {
				return nil, err
			}

			body[f.Key] = v
		case "bool":
			v, err := fs.GetBool(f.Flag)
			if err != nil {
				return nil, err
			}

			body[f.Key] = v
		case "strings":
			v, err := fs.GetStringSlice(f.Flag)
			if err != nil {
				return nil, err
			}

			body[f.Key] = v
		case "ids":
			items, err := fs.GetStringSlice(f.Flag)
			if err != nil {
				return nil, err
			}

			ids := make([]uint64, len(items))
			for i, item := range items {
				id, err := strconv.ParseUint(strings.TrimSpace(item), 10, 64)
				if err != nil {
					return nil, fmt.Errorf("--%s: %w", f.Flag, err)
				}

				ids[i] = id
			}

			body[f.Key] = ids
		case "id":
			raw := fs.Lookup(f.Flag).Value.String()
			if raw == "" || raw == "none" {
				body[f.Key] = nil

				continue
			}

			id, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("--%s: %w", f.Flag, err)
			}

			body[f.Key] = id
		case "time":
			raw := fs.Lookup(f.Flag).Value.String()
			if raw == "" || raw == "none" || raw == "never" {
				body[f.Key] = nil

				continue
			}

			if d, err := time.ParseDuration(raw); err == nil {
				body[f.Key] = time.Now().Add(d).UTC()

				continue
			}

			t, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				return nil, fmt.Errorf("--%s: want RFC 3339 time, duration from now, or \"never\"", f.Flag)
			}

			body[f.Key] = t.UTC()
		default:
			body[f.Key] = fs.Lookup(f.Flag).Value.String()
		}
	}

	return body, nil
}

func (CLI) Query(cmd *cobra.Command, queries []Query) url.Values {
	q := url.Values{}

	for _, x := range queries {
		if f := cmd.Flags().Lookup(x.Flag); f != nil && f.Changed {
			q.Set(strings.ReplaceAll(x.Flag, "-", "_"), f.Value.String())
		}
	}

	return q
}
