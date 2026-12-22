package syncer

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Sn0wo2/derpctl/internal/store"
)

const (
	maxResponse = 64 << 20
	tokenSkew   = time.Minute

	DefaultTailscaleURL = "https://api.tailscale.com"
	DefaultTailnet      = "-"
)

type node struct {
	id, name, key    string
	userID, userName string
	active           bool
}

type tokenKey struct {
	base, id, secret string
	insecure         bool
}

type token struct {
	value   string
	expires time.Time
}

var (
	insecureTLS = insecureTransport()

	tokenMu    sync.Mutex
	tokenCache = map[tokenKey]token{}
)

func insecureTransport() *http.Transport {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		base = &http.Transport{}
	}

	t := base.Clone()
	t.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // per-source InsecureTLS support

	return t
}

func sameOrigin(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}

	if o := via[0].URL; req.URL.Scheme != o.Scheme || req.URL.Host != o.Host {
		return fmt.Errorf("refusing redirect from %s://%s to %s://%s", o.Scheme, o.Host, req.URL.Scheme, req.URL.Host)
	}

	return nil
}

func (cfg Config) fetch(ctx context.Context, src *store.SyncSource) ([]node, error) {
	client := &http.Client{Timeout: cmp.Or(max(cfg.RequestTimeout, 0), DefaultConfig.RequestTimeout), CheckRedirect: sameOrigin}
	if src.InsecureTLS {
		client.Transport = insecureTLS
	}

	switch src.Type {
	case store.SourceTailscale:
		return fetchTailscale(ctx, client, src)
	case store.SourceHeadscale:
		return fetchHeadscale(ctx, client, src)
	default:
		return nil, fmt.Errorf("unsupported source type %q", src.Type)
	}
}

func fetchTailscale(ctx context.Context, client *http.Client, src *store.SyncSource) ([]node, error) {
	base := strings.TrimRight(cmp.Or(src.BaseURL, DefaultTailscaleURL), "/")

	bearer, err := tailscaleBearer(ctx, client, src, base)
	if err != nil {
		return nil, err
	}

	var payload struct {
		Devices *[]struct {
			ID                string   `json:"id"`
			NodeID            string   `json:"nodeId"`
			Name              string   `json:"name"`
			Hostname          string   `json:"hostname"`
			User              string   `json:"user"`
			NodeKey           string   `json:"nodeKey"`
			Authorized        bool     `json:"authorized"`
			Expires           string   `json:"expires"`
			KeyExpiryDisabled bool     `json:"keyExpiryDisabled"`
			Tags              []string `json:"tags"`
		} `json:"devices"`
	}

	endpoint := base + "/api/v2/tailnet/" + url.PathEscape(cmp.Or(src.Tailnet, DefaultTailnet)) + "/devices?fields=default"
	if err := getJSON(ctx, client, endpoint, bearer, &payload); err != nil {
		return nil, err
	}

	if payload.Devices == nil {
		return nil, errors.New("tailscale response has no devices list")
	}

	now := time.Now()
	nodes := make([]node, len(*payload.Devices))

	for i, d := range *payload.Devices {
		nodes[i] = node{
			id:     cmp.Or(d.NodeID, d.ID),
			name:   cmp.Or(d.Hostname, d.Name),
			key:    d.NodeKey,
			active: d.Authorized && (d.KeyExpiryDisabled || !expired(d.Expires, now)),
		}

		if len(d.Tags) == 0 {
			nodes[i].userID, nodes[i].userName = d.User, d.User
		}
	}

	return nodes, nil
}

func tailscaleBearer(ctx context.Context, client *http.Client, src *store.SyncSource, base string) (string, error) {
	if src.ClientID == "" || src.ClientSecret == "" {
		if src.APIKey == "" {
			return "", errors.New("tailscale source needs an api key or oauth client credentials")
		}

		return src.APIKey, nil
	}

	key := tokenKey{base: base, id: src.ClientID, secret: src.ClientSecret, insecure: src.InsecureTLS}

	tokenMu.Lock()
	cached, ok := tokenCache[key]
	tokenMu.Unlock()

	if ok && time.Now().Before(cached.expires) {
		return cached.value, nil
	}

	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {src.ClientID},
		"client_secret": {src.ClientSecret},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v2/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}

	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	var grant struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}

	if err := doJSON(client, req, &grant); err != nil {
		return "", err
	}

	if grant.AccessToken == "" {
		return "", errors.New("oauth token response has no access_token")
	}

	cached = token{value: grant.AccessToken, expires: time.Now().Add(time.Duration(grant.ExpiresIn)*time.Second - tokenSkew)}

	tokenMu.Lock()
	tokenCache[key] = cached
	tokenMu.Unlock()

	return cached.value, nil
}

func fetchHeadscale(ctx context.Context, client *http.Client, src *store.SyncSource) ([]node, error) {
	var payload struct {
		Nodes []struct {
			ID        string `json:"id"`
			Name      string `json:"name"`
			GivenName string `json:"givenName"`
			User      struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"user"`
			NodeKey string   `json:"nodeKey"`
			Expiry  string   `json:"expiry"`
			Tags    []string `json:"tags"`
		} `json:"nodes"`
	}

	if err := getJSON(ctx, client, strings.TrimRight(src.BaseURL, "/")+"/api/v1/node", src.APIKey, &payload); err != nil {
		return nil, err
	}

	now := time.Now()
	nodes := make([]node, len(payload.Nodes))

	for i, n := range payload.Nodes {
		nodes[i] = node{
			id:     n.ID,
			name:   cmp.Or(n.GivenName, n.Name),
			key:    n.NodeKey,
			active: !expired(n.Expiry, now),
		}

		if len(n.Tags) == 0 && n.User.ID != "" {
			nodes[i].userID, nodes[i].userName = n.User.ID, cmp.Or(n.User.Name, n.User.ID)
		}
	}

	return nodes, nil
}

func expired(timestamp string, now time.Time) bool {
	t, err := time.Parse(time.RFC3339, timestamp)

	return err == nil && !t.IsZero() && !t.After(now)
}

func getJSON(ctx context.Context, client *http.Client, endpoint, bearer string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}

	req.Header.Set("Authorization", "Bearer "+bearer)

	return doJSON(client, req, out)
}

func doJSON(client *http.Client, req *http.Request, out any) error {
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	where := req.Method + " " + req.URL.Path

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err == nil && len(body) > maxResponse {
		err = fmt.Errorf("response larger than %d bytes", maxResponse)
	}

	if err != nil {
		return fmt.Errorf("%s: %w", where, err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", where, resp.Status)
	}

	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%s: decode response: %w", where, err)
	}

	return nil
}
