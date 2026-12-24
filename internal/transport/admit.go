package transport

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"tailscale.com/tailcfg"
)

const AdmitScheme = "derpctl-admit"

var installAdmit = sync.OnceValue(func() error {
	t, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return fmt.Errorf("http.DefaultTransport is %T, not *http.Transport", http.DefaultTransport)
	}

	t.RegisterProtocol(AdmitScheme, Admitter{})

	return nil
})

// InstallAdmitTransport registers the in-process admission protocol used by
// tailscale.com/derp/derpserver, which calls http.DefaultClient.Do directly.
func InstallAdmitTransport() error { return installAdmit() }

type (
	Admission struct {
		URL   string
		Admit func(string) bool
	}
	Admitter struct{}
	ConnKey  struct{}
)

func (Admitter) RoundTrip(req *http.Request) (*http.Response, error) {
	defer func() { _ = req.Body.Close() }()

	admit, ok := req.Context().Value(ConnKey{}).(Admission)
	if !ok {
		return nil, errors.New("admission request without connection")
	}

	var in tailcfg.DERPAdmitClientRequest
	if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
		return nil, err
	}

	if admit.URL != "" {
		payload, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		check, err := http.NewRequestWithContext(req.Context(), http.MethodPost, admit.URL, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		check.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultTransport.RoundTrip(check)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return nil, errors.New("admission controller returned non-200 status")
		}
		raw, err := io.ReadAll(io.LimitReader(res.Body, 4097))
		var decision tailcfg.DERPAdmitClientResponse
		if err != nil || len(raw) > 4096 || json.Unmarshal(raw, &decision) != nil || !decision.Allow {
			return nil, errors.New("admission controller denied access")
		}
	}
	body, err := json.Marshal(tailcfg.DERPAdmitClientResponse{Allow: admit.Admit(in.NodePublic.String())})
	if err != nil {
		return nil, err
	}

	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
}
