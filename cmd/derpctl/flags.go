package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Sn0wo2/derpctl/internal/control"
	"github.com/Sn0wo2/derpctl/internal/core"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func bindWorkerFlags(fs *pflag.FlagSet, c *core.WorkerConfig) {
	fs.BoolVar(&c.VerifyClients, "verify-clients", false, "verify DERP node keys with local tailscaled")
	fs.StringVar(&c.VerifyClientURL, "verify-client-url", "", "HTTP(S) DERP admission controller (errors deny access)")
	fs.StringVar(&c.STUNListen, "stun-listen", ":3478", "STUN UDP listen address (empty disables STUN)")
	fs.StringVar(&c.RelayConfigPath, "relay-config", "", "JSON file listing peer relay nodes to run; each relay joins its own tailnet")
	fs.DurationVar(&c.FlushInterval, "flush-interval", core.DefaultWorkerConfig.FlushInterval, "how often per-connection traffic deltas are persisted to the local ledger")
	fs.DurationVar(&c.SweepInterval, "worker-sweep-interval", core.DefaultWorkerConfig.SweepInterval, "how often the worker disconnects devices with expired policy")
	fs.DurationVar(&c.TCPWriteTimeout, "tcp-write-timeout", core.DefaultWorkerConfig.TCPWriteTimeout, "DERP TCP write timeout")
	fs.DurationVar(&c.ReadHeaderTimeout, "worker-read-header-timeout", core.DefaultWorkerConfig.ReadHeaderTimeout, "worker HTTP request header read timeout")
}

func bindManagerFlags(fs *pflag.FlagSet, c *core.ManagerConfig, db string) {
	fs.StringVar(&c.Listen, "listen", core.DefaultListen, "manager listen address, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front): REST API and DERP map")
	fs.StringVar(&c.DB, "db", db, "SQLite DSN (sqlite://path/to/file.db)")
	fs.StringVar(&c.AdminToken, "admin-token", "", "admin API token (generated and stored on first start when empty)")
	fs.DurationVar(&c.ReadHeaderTimeout, "manager-read-header-timeout", core.DefaultReadHeaderTimeout, "maximum time to read manager HTTP request headers")
	fs.DurationVar(&c.ShutdownTimeout, "manager-shutdown-timeout", core.DefaultShutdownTimeout, "maximum time for graceful manager HTTP shutdown")
	fs.DurationVar(&c.HourlyRetention, "retention-hourly", control.DefaultConfig.HourlyRetention, "keep hourly traffic buckets this long")
	fs.DurationVar(&c.DailyRetention, "retention-daily", control.DefaultConfig.DailyRetention, "keep daily traffic buckets this long")
	fs.DurationVar(&c.SessionRetention, "retention-sessions", control.DefaultConfig.SessionRetention, "keep closed connection sessions this long")
	fs.DurationVar(&c.ScheduleInterval, "schedule-interval", control.DefaultConfig.ScheduleInterval, "interval between quota resets and retention cleanup checks")
	fs.DurationVar(&c.PolicyInterval, "policy-interval", control.DefaultConfig.PolicyInterval, "interval between periodic policy recomputations")
	fs.DurationVar(&c.PolicyDebounce, "policy-debounce", control.DefaultConfig.PolicyDebounce, "delay to coalesce policy changes before recomputing")
	fs.DurationVar(&c.Sync.PullInterval, "control-pull-interval", core.DefaultControlConfig.PullInterval, "interval between control polls of each worker when nothing changed")
	fs.DurationVar(&c.Sync.RequestTimeout, "control-request-timeout", core.DefaultControlConfig.RequestTimeout, "maximum time for each control request to a worker")
}

type field struct {
	Flag, Key, Kind, Usage string
}

type queryField struct{ Flag, Usage string }

func applyEnv(fs *pflag.FlagSet, prefixes ...string) error {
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

func bindFields(cmd *cobra.Command, fields []field) {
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

func collectFields(cmd *cobra.Command, fields []field) (map[string]any, error) {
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

func queryValues(cmd *cobra.Command, queries []queryField) url.Values {
	q := url.Values{}

	for _, x := range queries {
		if f := cmd.Flags().Lookup(x.Flag); f != nil && f.Changed {
			q.Set(strings.ReplaceAll(x.Flag, "-", "_"), f.Value.String())
		}
	}

	return q
}
