package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"tailscale.com/tailcfg"

	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

const admitScheme = "derpctl-admit"

var registerAdmit = sync.OnceValue(func() error {
	t, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return fmt.Errorf("http.DefaultTransport is %T, not *http.Transport", http.DefaultTransport)
	}

	t.RegisterProtocol(admitScheme, admitter{})

	return nil
})

type (
	admitter struct{}
	connKey  struct{}
)

func (admitter) RoundTrip(req *http.Request) (*http.Response, error) {
	defer func() { _ = req.Body.Close() }()

	admit, ok := req.Context().Value(connKey{}).(func(string) bool)
	if !ok {
		return nil, errors.New("admission request without connection")
	}

	var in tailcfg.DERPAdmitClientRequest
	if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
		return nil, err
	}

	body, err := json.Marshal(tailcfg.DERPAdmitClientResponse{Allow: admit(in.NodePublic.String())})
	if err != nil {
		return nil, err
	}

	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
}

func (w *Worker) admit(c *traffic.Session, nodeKey string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !w.authorize(c, nodeKey, time.Now()) {
		w.metrics.rejected.Inc()

		return false
	}

	w.metrics.accepted.Inc()
	w.metrics.connections.Inc()

	return true
}

func (w *Worker) authorize(c *traffic.Session, nodeKey string, now time.Time) bool {
	d, ok := w.devices[nodeKey]
	if !w.app.Active() || w.ledgerBlocked.Load() || (w.info.AppliedRevision != 0 && (!ok || d.expired(now))) {
		return false
	}

	c.Key = nodeKey
	c.Limits.Store(d.limits)
	c.Expiry.Store(d.ValidUntil)

	return true
}
