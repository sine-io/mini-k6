package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type client struct {
	base  string
	token string
	http  *http.Client
}

func LoopbackHost(host string) bool {
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

func newClient(baseURL, token string) (*client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("sun must be an HTTP(S) origin")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && LoopbackHost(u.Hostname())) {
		return nil, errors.New("use HTTPS for a remote sun")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("missing authentication token")
	}
	return &client{base: strings.TrimRight(baseURL, "/"), token: token, http: &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

type HTTPError struct {
	Status  int
	Message string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("sun returned HTTP %d: %s", e.Status, e.Message)
}

func (c *client) call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			return err
		}
		return &HTTPError{resp.StatusCode, strings.TrimSpace(string(msg))}
	}
	if out == nil {
		_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return err
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

// AdminRequest sends one authenticated operator command and returns its report.
func AdminRequest(ctx context.Context, sun, token, action, id string, plan Plan) (Report, error) {
	var report Report
	c, err := newClient(sun, token)
	if err != nil {
		return report, err
	}
	if action == "run" {
		err = c.call(ctx, http.MethodPost, "/v1/runs", plan, &report)
		return report, err
	}
	if id == "" || strings.ContainsAny(id, "/?#%") || id == "." || id == ".." {
		return report, errors.New("invalid run ID")
	}
	path := "/v1/runs/" + url.PathEscape(id)
	switch action {
	case "status":
		err = c.call(ctx, http.MethodGet, path, nil, &report)
	case "cancel":
		err = c.call(ctx, http.MethodPost, path+"/cancel", nil, &report)
	default:
		err = errors.New("unknown operator command")
	}
	return report, err
}
