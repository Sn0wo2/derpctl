package transport

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/go-resty/resty/v2"
	"tailscale.com/tailcfg"
)

const AdmitScheme = "derpctl-admit"

var InstallAdmitTransport = sync.OnceValue(func() error {
	t, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return fmt.Errorf("http.DefaultTransport is %T, not *http.Transport", http.DefaultTransport)
	}

	client := resty.NewWithClient(&http.Client{Transport: t}).
		SetRedirectPolicy(resty.NoRedirectPolicy()).SetResponseBodyLimit(4096)
	t.RegisterProtocol(AdmitScheme, RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		defer func() { _ = req.Body.Close() }()

		admit, ok := req.Context().Value(ConnKey{}).(Admission)
		if !ok {
			return nil, errors.New("admission request without connection")
		}

		var in tailcfg.DERPAdmitClientRequest
		if err := json.UnmarshalRead(req.Body, &in, wire.JSONOptions); err != nil {
			return nil, err
		}

		if admit.URL != "" {
			var decision tailcfg.DERPAdmitClientResponse

			res, err := client.R().SetContext(req.Context()).SetBody(in).
				ForceContentType("application/json").SetResult(&decision).Post(admit.URL)
			if err != nil || res.StatusCode() != http.StatusOK || !decision.Allow {
				return nil, errors.New("admission controller denied access")
			}
		}

		body, err := json.Marshal(tailcfg.DERPAdmitClientResponse{Allow: admit.Admit(in.NodePublic.String())}, wire.JSONOptions)
		if err != nil {
			return nil, err
		}

		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
	}))

	return nil
})

type (
	Admission struct {
		URL   string
		Admit func(string) bool
	}
	ConnKey struct{}
)
