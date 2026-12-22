package cli

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/Sn0wo2/derpctl/internal/manager"
	"github.com/Sn0wo2/derpctl/internal/netx"
)

type client struct {
	server, token, output string
}

func (c *client) do(cmd *cobra.Command, method, path string, query url.Values, body any) ([]byte, error) {
	var r io.Reader

	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}

		r = bytes.NewReader(b)
	}

	tr, base := netx.Transport(c.server)

	u := base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}

	req, err := http.NewRequestWithContext(cmd.Context(), method, u, r)
	if err != nil {
		return nil, err
	}

	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	res, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()

	out, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}

	if res.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}

		_ = json.Unmarshal(out, &e)

		return nil, fmt.Errorf("%s %s: %s", method, path, cmp.Or(e.Error, res.Status))
	}

	return out, nil
}

func (c *client) run(cmd *cobra.Command, method, path string, query url.Values, body any, columns []string) error {
	out, err := c.do(cmd, method, path, query, body)
	if err != nil {
		return err
	}

	return c.print(out, columns)
}

func (c *client) print(data []byte, columns []string) error {
	if c.output == "json" || len(columns) == 0 {
		var buf bytes.Buffer
		if json.Indent(&buf, data, "", "  ") == nil {
			buf.WriteByte('\n')
			data = buf.Bytes()
		}

		_, err := os.Stdout.Write(data)

		return err
	}

	var v any

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()

	if err := decoder.Decode(&v); err != nil {
		return err
	}

	rows, ok := v.([]any)
	if !ok {
		rows = []any{v}
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, strings.ToUpper(strings.Join(columns, "\t"))); err != nil {
		return err
	}

	for _, row := range rows {
		obj, _ := row.(map[string]any)
		cells := make([]string, len(columns))

		for i, col := range columns {
			cells[i] = cell(obj[col])
		}

		if _, err := fmt.Fprintln(tw, strings.Join(cells, "\t")); err != nil {
			return err
		}
	}

	return tw.Flush()
}

func cell(v any) string {
	switch x := v.(type) {
	case nil:
		return "-"
	case json.Number:
		return x.String()
	case string:
		if t, err := time.Parse(time.RFC3339Nano, x); err == nil {
			return t.Local().Format(time.DateTime) //nolint:gosmopolitan // local time is intended for CLI output
		}

		return cmp.Or(x, "-")
	case map[string]any, []any:
		b, err := json.Marshal(x)
		if err != nil {
			return fmt.Sprint(x)
		}

		return string(b)
	default:
		return fmt.Sprint(x)
	}
}

func queryOf(cmd *cobra.Command, names ...string) url.Values {
	q := url.Values{}

	for _, name := range names {
		if f := cmd.Flags().Lookup(name); f.Changed {
			q.Set(strings.ReplaceAll(name, "-", "_"), f.Value.String())
		}
	}

	return q
}

type field struct {
	flag, key, kind, usage string
}

func addFields(cmd *cobra.Command, fields []field) {
	fs := cmd.Flags()

	for _, f := range fields {
		switch f.kind {
		case "int":
			fs.Int64(f.flag, 0, f.usage)
		case "bool":
			fs.Bool(f.flag, false, f.usage)
		case "strings":
			fs.StringSlice(f.flag, nil, f.usage)
		default:
			fs.String(f.flag, "", f.usage)
		}
	}
}

func collectFields(cmd *cobra.Command, fields []field) (map[string]any, error) {
	fs := cmd.Flags()
	body := map[string]any{}

	for _, f := range fields {
		fl := fs.Lookup(f.flag)
		if !fl.Changed {
			continue
		}

		var v any

		switch s := fl.Value.String(); f.kind {
		case "int":
			v, _ = fs.GetInt64(f.flag)
		case "bool":
			v, _ = fs.GetBool(f.flag)
		case "strings":
			v, _ = fs.GetStringSlice(f.flag)
		case "time":
			if d, err := time.ParseDuration(s); err == nil {
				v = time.Now().Add(d).UTC().Format(time.RFC3339)
			} else if t, err := time.Parse(time.RFC3339, s); err == nil {
				v = t.UTC().Format(time.RFC3339)
			} else if s != "" && s != "never" {
				return nil, fmt.Errorf("--%s: want RFC 3339 time, duration from now, or \"never\"", f.flag)
			}
		case "id":
			if s != "" && s != "none" {
				n, err := strconv.ParseUint(s, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("--%s: %w", f.flag, err)
				}

				v = n
			}
		default:
			v = s
		}

		dst, key := body, f.key
		if parent, child, ok := strings.Cut(f.key, "."); ok {
			sub, _ := body[parent].(map[string]any)
			if sub == nil {
				sub = map[string]any{}
				body[parent] = sub
			}

			dst, key = sub, child
		}

		dst[key] = v
	}

	return body, nil
}

func idCmd(base, use, short string, fn func(cmd *cobra.Command, path string) error) *cobra.Command {
	return &cobra.Command{
		Use: use, Short: short, Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := strconv.ParseUint(args[0], 10, 64); err != nil {
				return fmt.Errorf("invalid id %q", args[0])
			}

			return fn(cmd, base+"/"+args[0])
		},
	}
}

func (c *client) fieldsCmd(use, short, method, path string, fields []field) *cobra.Command {
	cmd := &cobra.Command{
		Use: use, Short: short, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			body, err := collectFields(cmd, fields)
			if err != nil {
				return err
			}

			return c.run(cmd, method, path, nil, body, nil)
		},
	}
	addFields(cmd, fields)

	return cmd
}

func (c *client) simple(use, short, path, pick string, columns []string, params ...[2]string) *cobra.Command {
	names := make([]string, len(params))

	cmd := &cobra.Command{
		Use: use, Short: short, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			out, err := c.do(cmd, http.MethodGet, path, queryOf(cmd, names...), nil)
			if err != nil {
				return err
			}

			if pick != "" && c.output != "json" {
				var v map[string]json.RawMessage
				if err := json.Unmarshal(out, &v); err != nil {
					return err
				}

				out = v[pick]
			}

			return c.print(out, columns)
		},
	}

	for i, p := range params {
		cmd.Flags().String(p[0], "", p[1])
		names[i] = p[0]
	}

	return cmd
}

func (c *client) importCmd() *cobra.Command {
	var user string

	cmd := &cobra.Command{
		Use:   "import FILE",
		Short: "Add many devices from a file with one \"nodekey:... [name]\" per line (\"-\" = stdin)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			read := os.ReadFile
			if args[0] == "-" {
				read = func(string) ([]byte, error) { return io.ReadAll(os.Stdin) }
			}

			data, err := read(args[0])
			if err != nil {
				return err
			}

			type entry struct {
				NodeKey string `json:"node_key"`
				Name    string `json:"name,omitempty"`
			}

			var devices []entry

			for line := range strings.Lines(string(data)) {
				k, name, _ := strings.Cut(strings.TrimSpace(line), " ")
				if k == "" || strings.HasPrefix(k, "#") {
					continue
				}

				devices = append(devices, entry{k, strings.TrimSpace(name)})
			}

			body := map[string]any{"devices": devices}

			if cmd.Flags().Changed("user") {
				id, err := strconv.ParseUint(user, 10, 64)
				if err != nil {
					return fmt.Errorf("--user: %w", err)
				}

				body["user_id"] = id
			}

			return c.run(cmd, http.MethodPost, "/api/v1/devices/bulk", nil, body, []string{"node_key", "status", "error"})
		},
	}
	cmd.Flags().StringVar(&user, "user", "", "owning user ID for every device")

	return cmd
}

type resource struct {
	use, short, path                    string
	aliases, columns, required, actions []string
	fields                              []field
	extra                               []*cobra.Command
}

func (res resource) command(c *client) *cobra.Command {
	cmd := &cobra.Command{Use: res.use, Short: res.short, Aliases: res.aliases}

	list := &cobra.Command{
		Use: "list", Short: "List " + res.use, Aliases: []string{"ls"}, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.run(cmd, http.MethodGet, res.path, queryOf(cmd, "q", "limit", "offset"), nil, res.columns)
		},
	}
	list.Flags().String("q", "", "search text")
	list.Flags().Int("limit", 0, "maximum number of rows")
	list.Flags().Int("offset", 0, "rows to skip")

	get := idCmd(res.path, "get ID", "Show one by ID", func(cmd *cobra.Command, path string) error {
		return c.run(cmd, http.MethodGet, path, nil, nil, nil)
	})

	create := c.fieldsCmd("create", "Create a new one", http.MethodPost, res.path, res.fields)
	for _, name := range res.required {
		_ = create.MarkFlagRequired(name)
	}

	del := idCmd(res.path, "delete ID", "Delete one by ID", func(cmd *cobra.Command, path string) error {
		_, err := c.do(cmd, http.MethodDelete, path, nil, nil)

		return err
	})
	del.Aliases = []string{"rm"}

	update := idCmd(res.path, "update ID", "Change one by ID", func(cmd *cobra.Command, path string) error {
		body, err := collectFields(cmd, res.fields)
		if err != nil {
			return err
		}

		if len(body) == 0 {
			return errors.New("nothing to update")
		}

		return c.run(cmd, http.MethodPatch, path, nil, body, nil)
	})
	addFields(update, res.fields)

	cmd.AddCommand(list, get, create, del, update)

	for _, action := range res.actions {
		var reason *string

		short := strings.ToUpper(action[:1]) + strings.ReplaceAll(action[1:], "-", " ") + " by ID"
		act := idCmd(res.path, action+" ID", short, func(cmd *cobra.Command, path string) error {
			var body any
			if reason != nil {
				body = map[string]string{"reason": *reason}
			}

			return c.run(cmd, http.MethodPost, path+"/"+action, nil, body, nil)
		})

		if action == "ban" {
			reason = act.Flags().String("reason", "", "reason for the ban")
		}

		cmd.AddCommand(act)
	}

	cmd.AddCommand(res.extra...)

	return cmd
}

func (c *client) groupWorkersCmd() *cobra.Command {
	var workers []string

	cmd := &cobra.Command{
		Use:   "set-workers ID",
		Short: "Replace the workers a group may use (no --worker clears the grants)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := strconv.ParseUint(args[0], 10, 64); err != nil {
				return fmt.Errorf("invalid id %q", args[0])
			}

			ids := make([]uint64, len(workers))

			for i, s := range workers {
				id, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
				if err != nil {
					return fmt.Errorf("--worker: %w", err)
				}

				ids[i] = id
			}

			return c.run(cmd, http.MethodPut, "/api/v1/groups/"+args[0]+"/workers", nil, map[string]any{"worker_ids": ids}, nil)
		},
	}

	cmd.Flags().StringSliceVar(&workers, "worker", nil, "worker ID granted to the group (repeatable)")

	return cmd
}

func newAdminCmds() []*cobra.Command {
	c := &client{}

	usage := []string{"connections", "quota_bytes", "quota_used_up", "quota_used_down", "total_up", "total_down", "expires_at"}
	deviceColumns := slices.Concat([]string{"id", "name", "user_name", "node_key", "source", "banned", "allowed"}, usage)
	accountActions := []string{"ban", "unban", "kick", "reset-quota"}

	limitFields := []field{
		{"quota-bytes", "quota_bytes", "int", "traffic quota in bytes (0 = unlimited)"},
		{"quota-mode", "quota_mode", "string", "what the quota counts: total, up or down"},
		{"quota-reset", "quota_reset", "string", "quota reset period: none, daily, weekly or monthly"},
		{"quota-reset-day", "quota_reset_day", "int", "reset day: 0-6 (Sunday = 0) weekly, 1-31 monthly"},
		{"rate-up", "rate_up_bps", "int", "upload rate limit in bytes/second (0 = unlimited)"},
		{"rate-down", "rate_down_bps", "int", "download rate limit in bytes/second (0 = unlimited)"},
	}

	defaultLimitFields := make([]field, len(limitFields))
	for i, f := range limitFields {
		defaultLimitFields[i] = field{"default-" + f.flag, "default_limits." + f.key, f.kind, f.usage}
	}

	resources := []resource{
		{
			use: "workers", short: "Manage DERP workers (one region each)", path: "/api/v1/workers",
			columns:  []string{"id", "name", "enabled", "online", "region_id", "region_code", "hostname", "derp_port", "stun_port", "relay_enabled", "relay_port", "connections", "total_up", "total_down", "last_seen_at"},
			required: []string{"name", "region-id", "hostname"},
			fields: []field{
				{"name", "name", "string", "unique worker name"},
				{"enabled", "enabled", "bool", "include the worker in the DERP map and let control manage it"},
				{"api-url", "api_url", "string", "worker REST API base URL control connects to, http(s)://host:port or unix:/path (empty = not controlled)"},
				{"api-token", "api_token", "string", "bearer token matching the worker's --api-token"},
				{"region-id", "region_id", "int", "DERP region ID (>= 900)"},
				{"region-code", "region_code", "string", "short region code"},
				{"region-name", "region_name", "string", "human readable region name"},
				{"hostname", "hostname", "string", "public hostname clients connect to"},
				{"ipv4", "ipv4", "string", "public IPv4 address, \"none\" to disable"},
				{"ipv6", "ipv6", "string", "public IPv6 address, \"none\" to disable"},
				{"derp-port", "derp_port", "int", "public DERP HTTPS port (0 = 443)"},
				{"stun-port", "stun_port", "int", "public STUN port (0 = 3478, -1 = disabled)"},
				{"stun-only", "stun_only", "bool", "advertise the node for STUN only"},
				{"can-port-80", "can_port_80", "bool", "the node also serves plain HTTP on port 80"},
				{"cert-name", "cert_name", "string", "override the TLS certificate name in the DERP map"},
				{"insecure-for-tests", "insecure_for_tests", "bool", "clients skip TLS verification (testing only)"},
				{"relay", "relay_enabled", "bool", "run the worker's Tailscale peer relay node"},
				{"relay-port", "relay_port", "int", "peer relay UDP port (0 = random)"},
				{"relay-control-url", "relay_control_url", "string", "control server URL of the relay node (empty = Tailscale)"},
				{"relay-hostname", "relay_hostname", "string", "relay node hostname"},
				{"relay-tags", "relay_tags", "strings", "tags advertised by the relay node"},
				{"relay-static-endpoint", "relay_static_endpoints", "strings", "public ip:port relay candidates"},
			},
		},
		{
			use: "groups", short: "Manage permission groups and their worker grants", path: "/api/v1/groups",
			columns:  []string{"id", "name", "note", "users", "worker_ids"},
			required: []string{"name"},
			fields: []field{
				{"name", "name", "string", "unique group name"},
				{"note", "note", "string", "free-form note"},
			},
			extra: []*cobra.Command{c.groupWorkersCmd()},
		},
		{
			use: "users", short: "Manage users", path: "/api/v1/users",
			columns:  slices.Concat([]string{"id", "name", "source", "group_name", "banned", "devices", "quota_exceeded"}, usage),
			required: []string{"name"},
			actions:  accountActions,
			fields: slices.Concat([]field{
				{"name", "name", "string", "user name"},
				{"note", "note", "string", "free-form note"},
				{"group", "group_id", "id", "permission group ID, \"none\" to clear"},
				{"expires", "expires_at", "time", "expiry: RFC 3339 time, duration from now (e.g. 720h) or \"never\""},
			}, limitFields),
			extra: []*cobra.Command{
				idCmd("/api/v1/users", "devices ID", "List the devices of a user", func(cmd *cobra.Command, path string) error {
					return c.run(cmd, http.MethodGet, path+"/devices", nil, nil, deviceColumns)
				}),
			},
		},
		{
			use: "devices", short: "Manage devices (node public keys)", path: "/api/v1/devices", aliases: []string{"nodes"},
			columns:  deviceColumns,
			required: []string{"node-key"},
			actions:  accountActions,
			fields: slices.Concat([]field{
				{"node-key", "node_key", "string", "node public key (nodekey:<hex>)"},
				{"user", "user_id", "id", "owning user ID, \"none\" to detach"},
				{"name", "name", "string", "device name"},
				{"note", "note", "string", "free-form note"},
				{"expires", "expires_at", "time", "expiry: RFC 3339 time, duration from now (e.g. 720h) or \"never\""},
			}, limitFields),
			extra: []*cobra.Command{c.importCmd()},
		},
		{
			use: "sources", short: "Manage Tailscale / Headscale sync sources", path: "/api/v1/sources",
			columns:  []string{"id", "name", "type", "enabled", "base_url", "interval_sec", "last_sync_at", "last_error"},
			required: []string{"name", "type"},
			fields: slices.Concat([]field{
				{"name", "name", "string", "unique source name"},
				{"type", "type", "string", "tailscale or headscale"},
				{"enabled", "enabled", "bool", "sync periodically"},
				{"base-url", "base_url", "string", "API base URL (Headscale server, or Tailscale API override)"},
				{"tailnet", "tailnet", "string", "Tailscale tailnet (\"-\" = default)"},
				{"api-key", "api_key", "string", "API key (Headscale API key or Tailscale tskey-api-...)"},
				{"client-id", "client_id", "string", "Tailscale OAuth client ID"},
				{"client-secret", "client_secret", "string", "Tailscale OAuth client secret"},
				{"insecure-tls", "insecure_tls", "bool", "skip TLS verification of the API"},
				{"interval", "interval_sec", "int", "sync interval in seconds"},
			}, defaultLimitFields),
			extra: []*cobra.Command{
				idCmd("/api/v1/sources", "sync ID", "Synchronise a source now", func(cmd *cobra.Command, path string) error {
					return c.run(cmd, http.MethodPost, path+"/sync", nil, nil, nil)
				}),
			},
		},
	}

	filters := [][2]string{{"worker-id", "filter by worker ID"}, {"user-id", "filter by user ID"}, {"device-id", "filter by device ID"}}

	settings := &cobra.Command{Use: "settings", Short: "Show or change manager settings"}
	settings.AddCommand(
		c.simple("get", "Show settings", "/api/v1/settings", "", nil),
		c.fieldsCmd("set", "Change settings", http.MethodPut, "/api/v1/settings", []field{
			{"derpmap-token", "derpmap_token", "string", "token protecting /derpmap/* (empty = public)"},
			{"omit-default-regions", "omit_default_regions", "bool", "set OmitDefaultRegions in generated maps"},
		}),
	)

	cmds := make([]*cobra.Command, 0, 6+len(resources))
	cmds = append(cmds,
		settings,
		c.simple("derpmap", "Print the generated DERP map", "/api/v1/derpmap", "", nil, [2]string{"format", "tailscale, headscale or headscale-yaml"}),
		c.simple("stats", "Show traffic statistics", "/api/v1/stats/traffic", "totals", []string{"id", "name", "up", "down"},
			[2]string{"protocol", "derp or relay"}, [2]string{"group-by", "user, device, worker or total"}, [2]string{"granularity", "hour or day"},
			[2]string{"from", "start time (RFC 3339)"}, [2]string{"to", "end time (RFC 3339)"}, [2]string{"id", "only this user/device/worker ID"}),
		c.simple("overview", "Show a summary of workers, users, devices and traffic", "/api/v1/overview", "", nil),
		c.simple("connections", "List live connections", "/api/v1/connections", "",
			[]string{"worker_name", "device_id", "device_name", "user_name", "node_key", "transport", "remote", "started_at", "up", "down"}, filters...),
		c.simple("sessions", "List finished sessions", "/api/v1/sessions", "",
			[]string{"id", "worker_name", "device_name", "user_name", "transport", "remote", "started_at", "ended_at", "up", "down", "reason"},
			slices.Concat(filters, [][2]string{{"limit", "maximum number of rows"}, {"offset", "rows to skip"}})...),
	)

	for _, res := range resources {
		cmds = append(cmds, res.command(c))
	}

	for _, cmd := range cmds {
		fs := cmd.PersistentFlags()
		fs.StringVar(&c.server, "manager", "http://"+manager.DefaultListen, "manager URL, or unix:/path to its socket")
		fs.StringVar(&c.token, "admin-token", "", "manager admin token")
		fs.StringVarP(&c.output, "output", "o", "table", "output format: table or json")
	}

	return cmds
}
