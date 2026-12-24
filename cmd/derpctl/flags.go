package main

import (
	"time"

	"github.com/Sn0wo2/derpctl/internal/core"
	"github.com/spf13/pflag"
)

func bindWorkerFlags(fs *pflag.FlagSet, c *core.WorkerConfig) {
	fs.BoolVar(&c.VerifyClients, "verify-clients", false, "verify DERP node keys with local tailscaled")
	fs.StringVar(&c.VerifyClientURL, "verify-client-url", "", "HTTP(S) DERP admission controller (errors deny access)")
	fs.StringVar(&c.STUNListen, "stun-listen", ":3478", "STUN UDP listen address (empty disables STUN)")
	fs.StringVar(&c.RelayConfigPath, "relay-config", "", "JSON file listing peer relay nodes to run; each relay joins its own tailnet")
	fs.DurationVar(&c.FlushInterval, "flush-interval", 2*time.Second, "how often per-connection traffic deltas are persisted to the local ledger")
	fs.DurationVar(&c.SweepInterval, "worker-sweep-interval", time.Second, "how often the worker disconnects devices with expired policy")
	fs.DurationVar(&c.TCPWriteTimeout, "tcp-write-timeout", 2*time.Second, "DERP TCP write timeout")
	fs.DurationVar(&c.ReadHeaderTimeout, "worker-read-header-timeout", 10*time.Second, "worker HTTP request header read timeout")
}

func bindManagerFlags(fs *pflag.FlagSet, c *core.ManagerConfig, db string) {
	fs.StringVar(&c.Listen, "listen", core.DefaultListen, "manager listen address, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front): REST API, DERP map, metrics")
	fs.StringVar(&c.DB, "db", db, "database DSN, scheme://target (sqlite://path/to/file.db)")
	fs.StringVar(&c.AdminToken, "admin-token", "", "admin API token (generated and stored on first start when empty)")
	fs.StringVar(&c.MetricsToken, "metrics-token", "", "extra bearer token accepted on /metrics (the admin token always works)")
	fs.DurationVar(&c.ReadHeaderTimeout, "manager-read-header-timeout", core.DefaultReadHeaderTimeout, "maximum time to read manager HTTP request headers")
	fs.DurationVar(&c.ShutdownTimeout, "manager-shutdown-timeout", core.DefaultShutdownTimeout, "maximum time for graceful manager HTTP shutdown")
	fs.DurationVar(&c.HourlyRetention, "retention-hourly", 14*24*time.Hour, "keep hourly traffic buckets this long")
	fs.DurationVar(&c.DailyRetention, "retention-daily", 730*24*time.Hour, "keep daily traffic buckets this long")
	fs.DurationVar(&c.SessionRetention, "retention-sessions", 30*24*time.Hour, "keep closed connection sessions this long")
	fs.DurationVar(&c.ScheduleInterval, "schedule-interval", 30*time.Second, "interval between quota resets and retention cleanup checks")
	fs.DurationVar(&c.PolicyInterval, "policy-interval", 15*time.Second, "interval between periodic policy recomputations")
	fs.DurationVar(&c.PolicyDebounce, "policy-debounce", 200*time.Millisecond, "delay to coalesce policy changes before recomputing")
	fs.DurationVar(&c.Sync.PullInterval, "control-pull-interval", 5*time.Second, "interval between control polls of each worker when nothing changed")
	fs.DurationVar(&c.Sync.RequestTimeout, "control-request-timeout", 30*time.Second, "maximum time for each control request to a worker")
}
