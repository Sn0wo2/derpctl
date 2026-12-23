package main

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
	"strconv"
	"strings"
	"time"

	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/go-resty/resty/v2"
	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/jedib0t/go-pretty/v6/text"
	"github.com/spf13/cobra"
)

type Client struct {
	Server string `env:"MANAGER"`
	Token  string `env:"ADMIN_TOKEN"`
	Output string `env:"OUTPUT"`
}

type Resource struct {
	use, short, path           string
	aliases, columns, required []string
	actions                    []string
	fields                     []utils.Field
	extra                      []*cobra.Command
}

func (c *Client) Do(cmd *cobra.Command, method, path string, query url.Values, body any) ([]byte, error) {
	tr, base := (utils.Net{}).Transport(c.Server)

	req := resty.New().SetTransport(tr).SetBaseURL(base).SetRedirectPolicy(resty.NoRedirectPolicy()).R().SetContext(cmd.Context()).SetQueryParamsFromValues(query)
	if c.Token != "" {
		req.SetAuthToken(c.Token)
	}

	if body != nil {
		req.SetBody(body)
	}

	res, err := req.Execute(method, path)
	if err != nil {
		return nil, err
	}

	if res.StatusCode() >= http.StatusMultipleChoices {
		var e struct {
			Error string `json:"error"`
		}

		_ = json.Unmarshal(res.Body(), &e)

		return nil, fmt.Errorf("%s %s: %s", method, path, cmp.Or(e.Error, res.Status()))
	}

	return res.Body(), nil
}

func (c *Client) Print(data []byte, columns []string) error {
	if c.Output == "json" || len(columns) == 0 {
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

	cell := func(v any) string {
		switch x := v.(type) {
		case nil:
			return "-"
		case json.Number:
			return x.String()
		case string:
			if t, err := time.Parse(time.RFC3339Nano, x); err == nil {
				return t.Local().Format(time.DateTime) //nolint:gosmopolitan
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

	style := table.StyleDefault
	style.Name = "cli"
	style.Box.PaddingLeft = ""
	style.Box.PaddingRight = "  "
	style.Box.MiddleVertical = "  "
	style.Format.Header = text.FormatUpper
	style.Options = table.OptionsNoBordersAndSeparators

	tw := table.NewWriter()
	tw.SetStyle(style)

	header := make(table.Row, len(columns))
	for i, col := range columns {
		header[i] = col
	}

	tw.AppendHeader(header)

	for _, row := range rows {
		obj, _ := row.(map[string]any)

		cells := make(table.Row, len(columns))
		for i, col := range columns {
			cells[i] = cell(obj[col])
		}

		tw.AppendRow(cells)
	}

	var buf bytes.Buffer

	tw.SetOutputMirror(&buf)
	tw.Render()

	for line := range strings.Lines(buf.String()) {
		_, _ = fmt.Fprintln(os.Stdout, strings.TrimRight(strings.TrimSuffix(line, "\n"), " \r"))
	}

	return nil
}

func (c *Client) Run(cmd *cobra.Command, method, path string, query url.Values, body any, columns []string) error {
	out, err := c.Do(cmd, method, path, query, body)
	if err != nil {
		return err
	}

	return c.Print(out, columns)
}

func (c *Client) IDCmd(base, use, short string, fn func(*cobra.Command, string) error) *cobra.Command {
	return &cobra.Command{
		Use: use + " ID", Short: short, Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := strconv.ParseUint(args[0], 10, 64); err != nil {
				return fmt.Errorf("invalid id %q", args[0])
			}

			return fn(cmd, base+"/"+args[0])
		},
	}
}

func (c *Client) List(short, path string, columns []string) *cobra.Command {
	cmd := &cobra.Command{
		Use: "list", Short: short, Aliases: []string{"ls"}, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			queries := []utils.Query{{Flag: "q", Usage: "search text"}, {Flag: "limit", Usage: "maximum number of rows"}, {Flag: "offset", Usage: "rows to skip"}}

			return c.Run(cmd, http.MethodGet, path, (utils.CLI{}).Query(cmd, queries), nil, columns)
		},
	}

	fs := cmd.Flags()
	fs.String("q", "", "search text")
	fs.Int("limit", 0, "maximum number of rows")
	fs.Int("offset", 0, "rows to skip")

	return cmd
}

func (c *Client) Simple(use, short, path, pick string, columns []string, queries ...utils.Query) *cobra.Command {
	cmd := &cobra.Command{
		Use: use, Short: short, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			out, err := c.Do(cmd, http.MethodGet, path, (utils.CLI{}).Query(cmd, queries), nil)
			if err != nil {
				return err
			}

			if pick != "" && c.Output != "json" {
				var v map[string]json.RawMessage
				if err := json.Unmarshal(out, &v); err != nil {
					return err
				}

				out = v[pick]
			}

			return c.Print(out, columns)
		},
	}

	for _, q := range queries {
		cmd.Flags().String(q.Flag, "", q.Usage)
	}

	return cmd
}

func (res Resource) Command(c *Client) *cobra.Command {
	cmd := &cobra.Command{Use: res.use, Short: res.short, Aliases: res.aliases}

	create := &cobra.Command{
		Use: "create", Short: "Create a new one", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			body, err := (utils.CLI{}).Collect(cmd, res.fields)
			if err != nil {
				return err
			}

			return c.Run(cmd, http.MethodPost, res.path, nil, body, nil)
		},
	}
	(utils.CLI{}).Bind(create, res.fields)

	for _, name := range res.required {
		_ = create.MarkFlagRequired(name)
	}

	update := c.IDCmd(res.path, "update", "Change one by ID", func(cmd *cobra.Command, path string) error {
		body, err := (utils.CLI{}).Collect(cmd, res.fields)
		if err != nil {
			return err
		}

		if len(body) == 0 {
			return errors.New("nothing to update")
		}

		return c.Run(cmd, http.MethodPatch, path, nil, body, nil)
	})
	(utils.CLI{}).Bind(update, res.fields)

	del := c.IDCmd(res.path, "delete", "Delete one by ID", func(cmd *cobra.Command, path string) error {
		_, err := c.Do(cmd, http.MethodDelete, path, nil, nil)

		return err
	})
	del.Aliases = []string{"rm"}

	cmd.AddCommand(
		c.List("List "+res.use, res.path, res.columns),
		c.IDCmd(res.path, "get", "Show one by ID", func(cmd *cobra.Command, path string) error {
			return c.Run(cmd, http.MethodGet, path, nil, nil, nil)
		}),
		create, update, del,
	)

	for _, action := range res.actions {
		var reason *string

		short := strings.ToUpper(action[:1]) + strings.ReplaceAll(action[1:], "-", " ") + " by ID"
		act := c.IDCmd(res.path, action, short, func(cmd *cobra.Command, path string) error {
			var body any
			if reason != nil {
				body = map[string]string{"reason": *reason}
			}

			return c.Run(cmd, http.MethodPost, path+"/"+action, nil, body, nil)
		})

		if action == "ban" {
			reason = act.Flags().String("reason", "", "reason for the ban")
		}

		cmd.AddCommand(act)
	}

	cmd.AddCommand(res.extra...)

	return cmd
}

func NewAdminCmds(c *Client) []*cobra.Command {
	usage := strings.Split("connections,quota_bytes,quota_used_up,quota_used_down,total_up,total_down,expires_at", ",")
	deviceColumns := append([]string{"id", "name", "user_name", "node_key", "source", "banned", "allowed"}, usage...)
	accountActions := []string{"ban", "unban", "kick", "reset-quota"}

	limitFields := []utils.Field{
		{Flag: "quota-bytes", Key: "quota_bytes", Kind: "int", Usage: "traffic quota in bytes (0 = unlimited)"},
		{Flag: "quota-mode", Key: "quota_mode", Kind: "string", Usage: "what the quota counts: total, up or down"},
		{Flag: "quota-reset", Key: "quota_reset", Kind: "string", Usage: "quota reset period: none, daily, weekly or monthly"},
		{Flag: "quota-reset-day", Key: "quota_reset_day", Kind: "int", Usage: "reset day: 0-6 (Sunday = 0) weekly, 1-31 monthly"},
		{Flag: "rate-up", Key: "rate_up_bps", Kind: "int", Usage: "upload rate limit in bytes/second (0 = unlimited)"},
		{Flag: "rate-down", Key: "rate_down_bps", Kind: "int", Usage: "download rate limit in bytes/second (0 = unlimited)"},
	}

	userFields := append([]utils.Field{
		{Flag: "name", Key: "name", Kind: "string", Usage: "user name"},
		{Flag: "note", Key: "note", Kind: "string", Usage: "free-form note"},
		{Flag: "group", Key: "group_id", Kind: "id", Usage: `permission group ID, "none" to clear`},
		{Flag: "expires", Key: "expires_at", Kind: "time", Usage: `expiry: RFC 3339 time, duration from now (e.g. 720h) or "never"`},
	}, limitFields...)

	deviceFields := append([]utils.Field{
		{Flag: "node-key", Key: "node_key", Kind: "string", Usage: "node public key (nodekey:<hex>)"},
		{Flag: "user", Key: "user_id", Kind: "id", Usage: `owning user ID, "none" to detach`},
		{Flag: "name", Key: "name", Kind: "string", Usage: "device name"},
		{Flag: "note", Key: "note", Kind: "string", Usage: "free-form note"},
		{Flag: "expires", Key: "expires_at", Kind: "time", Usage: `expiry: RFC 3339 time, duration from now (e.g. 720h) or "never"`},
	}, limitFields...)

	workerFields := []utils.Field{
		{Flag: "name", Key: "name", Kind: "string", Usage: "unique worker name"},
		{Flag: "enabled", Key: "enabled", Kind: "bool", Usage: "include the worker in the DERP map and let control manage it"},
		{Flag: "api-url", Key: "api_url", Kind: "string", Usage: "worker REST API base URL control connects to, http(s)://host:port or unix:/path (empty = not controlled)"},
		{Flag: "api-token", Key: "api_token", Kind: "string", Usage: "bearer token matching the worker's --api-token"},
		{Flag: "region-id", Key: "region_id", Kind: "int", Usage: "DERP region ID (>= 900)"},
		{Flag: "region-code", Key: "region_code", Kind: "string", Usage: "short region code"},
		{Flag: "region-name", Key: "region_name", Kind: "string", Usage: "human readable region name"},
		{Flag: "hostname", Key: "hostname", Kind: "string", Usage: "public hostname clients connect to"},
		{Flag: "ipv4", Key: "ipv4", Kind: "string", Usage: `public IPv4 address, "none" to disable`},
		{Flag: "ipv6", Key: "ipv6", Kind: "string", Usage: `public IPv6 address, "none" to disable`},
		{Flag: "stun-port", Key: "stun_port", Kind: "int", Usage: "public STUN port (0 = 3478, -1 = disabled)"},
		{Flag: "derp-port", Key: "derp_port", Kind: "int", Usage: "public DERP HTTPS port (0 = 443)"},
		{Flag: "stun-only", Key: "stun_only", Kind: "bool", Usage: "advertise the node for STUN only"},
		{Flag: "can-port-80", Key: "can_port_80", Kind: "bool", Usage: "the node also serves plain HTTP on port 80"},
		{Flag: "cert-name", Key: "cert_name", Kind: "string", Usage: "override the TLS certificate name in the DERP map"},
		{Flag: "insecure-for-tests", Key: "insecure_for_tests", Kind: "bool", Usage: "clients skip TLS verification (testing only)"},
		{Flag: "relay", Key: "relay_enabled", Kind: "bool", Usage: "run the worker's Tailscale peer relay node"},
		{Flag: "relay-port", Key: "relay_port", Kind: "int", Usage: "peer relay UDP port (0 = random)"},
		{Flag: "relay-control-url", Key: "relay_control_url", Kind: "string", Usage: "control server URL of the relay node (empty = Tailscale)"},
		{Flag: "relay-hostname", Key: "relay_hostname", Kind: "string", Usage: "relay node hostname"},
		{Flag: "relay-tags", Key: "relay_tags", Kind: "strings", Usage: "tags advertised by the relay node"},
		{Flag: "relay-static-endpoint", Key: "relay_static_endpoints", Kind: "strings", Usage: "public ip:port relay candidates"},
	}

	var setWorkersWorkers []string

	setWorkers := &cobra.Command{
		Use: "set-workers ID", Short: "Replace the workers a group may use (no --worker clears the grants)", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := strconv.ParseUint(args[0], 10, 64); err != nil {
				return fmt.Errorf("invalid id %q", args[0])
			}

			ids := make([]uint64, len(setWorkersWorkers))
			for i, s := range setWorkersWorkers {
				id, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
				if err != nil {
					return fmt.Errorf("--worker: %w", err)
				}

				ids[i] = id
			}

			return c.Run(cmd, http.MethodPut, "/v1/groups/"+args[0]+"/workers", nil, map[string]any{"worker_ids": ids}, nil)
		},
	}
	setWorkers.Flags().StringSliceVar(&setWorkersWorkers, "worker", nil, "worker ID granted to the group (repeatable)")

	userDevices := c.IDCmd("/v1/users", "devices", "List the devices of a user", func(cmd *cobra.Command, path string) error {
		return c.Run(cmd, http.MethodGet, path+"/devices", nil, nil, deviceColumns)
	})

	var syncSource string

	var syncDeactivate bool

	syncCmd := &cobra.Command{
		Use:   "sync FILE",
		Short: `Upsert devices from "user nodekey:... [name]" lines ("-" = stdin)`,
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

			in := wire.SyncInput{Source: syncSource, DeactivateMissing: syncDeactivate, Devices: make([]wire.SyncDevice, 0)}

			for line := range strings.Lines(string(data)) {
				parts := strings.Fields(line)
				if len(parts) == 0 || strings.HasPrefix(parts[0], "#") {
					continue
				}

				if len(parts) < 2 {
					return fmt.Errorf("invalid line %q: expected \"user nodekey [name]\"", strings.TrimSpace(line))
				}

				in.Devices = append(in.Devices, wire.SyncDevice{User: parts[0], NodeKey: parts[1], Name: strings.Join(parts[2:], " ")})
			}

			return c.Run(cmd, http.MethodPost, "/v1/devices/sync", nil, in, []string{"node_key", "status", "error"})
		},
	}
	syncCmd.Flags().StringVar(&syncSource, "source", "manual", "source label stamped on created users and devices; deactivation is scoped to it")
	syncCmd.Flags().BoolVar(&syncDeactivate, "deactivate-missing", false, "deactivate devices of this source that are absent from the file")

	resources := []Resource{
		{
			use: "workers", short: "Manage DERP workers (one region each)", path: "/v1/workers",
			columns:  []string{"id", "name", "enabled", "online", "region_id", "region_code", "hostname", "derp_port", "stun_port", "relay_enabled", "relay_port", "connections", "total_up", "total_down", "last_seen_at"},
			required: []string{"name", "region-id", "hostname"},
			fields:   workerFields,
		},
		{
			use: "groups", short: "Manage permission groups and their worker grants", path: "/v1/groups",
			columns:  []string{"id", "name", "note", "users", "worker_ids"},
			required: []string{"name"},
			fields: []utils.Field{
				{Flag: "name", Key: "name", Kind: "string", Usage: "unique group name"},
				{Flag: "note", Key: "note", Kind: "string", Usage: "free-form note"},
			},
			extra: []*cobra.Command{setWorkers},
		},
		{
			use: "users", short: "Manage users", path: "/v1/users",
			columns:  append([]string{"id", "name", "source", "group_name", "banned", "devices", "quota_exceeded"}, usage...),
			required: []string{"name"},
			actions:  accountActions,
			fields:   userFields,
			extra:    []*cobra.Command{userDevices},
		},
		{
			use: "devices", short: "Manage devices (node public keys)", path: "/v1/devices",
			aliases:  []string{"nodes"},
			columns:  deviceColumns,
			required: []string{"node-key"},
			actions:  accountActions,
			fields:   deviceFields,
			extra:    []*cobra.Command{syncCmd},
		},
	}

	settings := &cobra.Command{Use: "settings", Short: "Show or change manager settings"}

	settingsGet := &cobra.Command{
		Use: "get", Short: "Show settings", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.Run(cmd, http.MethodGet, "/v1/settings", nil, nil, nil)
		},
	}

	settingsFields := []utils.Field{
		{Flag: "derpmap-token", Key: "derpmap_token", Kind: "string", Usage: "token protecting /derpmap/* (empty = public)"},
		{Flag: "omit-default-regions", Key: "omit_default_regions", Kind: "bool", Usage: "set OmitDefaultRegions in generated maps"},
	}

	settingsSet := &cobra.Command{
		Use: "set", Short: "Change settings", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			body, err := (utils.CLI{}).Collect(cmd, settingsFields)
			if err != nil {
				return err
			}

			return c.Run(cmd, http.MethodPut, "/v1/settings", nil, body, nil)
		},
	}
	(utils.CLI{}).Bind(settingsSet, settingsFields)

	settings.AddCommand(settingsGet, settingsSet)

	cmds := make([]*cobra.Command, 0, 6+len(resources))
	cmds = append(cmds,
		settings,
		c.Simple("derpmap", "Print the generated DERP map", "/v1/derpmap", "", nil, utils.Query{Flag: "format", Usage: "tailscale, headscale or headscale-yaml"}),
		c.Simple("overview", "Show a summary of workers, users, devices and traffic", "/v1/overview", "", nil),
		c.Simple("connections", "List live connections", "/v1/connections", "",
			[]string{"worker_name", "device_id", "device_name", "user_name", "node_key", "transport", "remote", "started_at", "up", "down"},
			utils.Query{Flag: "worker-id", Usage: "filter by worker ID"},
			utils.Query{Flag: "user-id", Usage: "filter by user ID"},
			utils.Query{Flag: "device-id", Usage: "filter by device ID"},
		),
		c.Simple("sessions", "List finished sessions", "/v1/sessions", "",
			[]string{"id", "worker_name", "device_name", "user_name", "transport", "remote", "started_at", "ended_at", "up", "down", "reason"},
			utils.Query{Flag: "worker-id", Usage: "filter by worker ID"},
			utils.Query{Flag: "user-id", Usage: "filter by user ID"},
			utils.Query{Flag: "device-id", Usage: "filter by device ID"},
			utils.Query{Flag: "limit", Usage: "maximum number of rows"},
			utils.Query{Flag: "offset", Usage: "rows to skip"},
		),
		c.Simple("stats", "Show traffic statistics", "/v1/stats/traffic", "totals", []string{"id", "name", "up", "down"},
			utils.Query{Flag: "protocol", Usage: "derp or relay"},
			utils.Query{Flag: "group-by", Usage: "user, device, worker or total"},
			utils.Query{Flag: "granularity", Usage: "hour or day"},
			utils.Query{Flag: "from", Usage: "start time (RFC 3339)"},
			utils.Query{Flag: "to", Usage: "end time (RFC 3339)"},
			utils.Query{Flag: "id", Usage: "only this user/device/worker ID"},
		),
	)

	for _, res := range resources {
		cmds = append(cmds, res.Command(c))
	}

	for _, cmd := range cmds {
		fs := cmd.PersistentFlags()
		fs.StringVar(&c.Server, "manager", c.Server, "manager URL, or unix:/path to its socket")
		fs.StringVar(&c.Token, "admin-token", c.Token, "manager admin token")
		fs.StringVarP(&c.Output, "output", "o", c.Output, "output format: table or json")
	}

	return cmds
}
