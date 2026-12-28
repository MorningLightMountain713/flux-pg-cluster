// Package fluxapi provides a client for the Flux apps location API used to
// discover the current cluster membership.
package fluxapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// spec is what the agent reads of an app's registered specification.
type spec struct {
	Name       string `json:"name"`
	Version    int    `json:"version"`
	Instances  int    `json:"instances"`
	Enterprise string `json:"enterprise"`
	Hash       string `json:"hash"`
}

// specification reads the app's registered specification.
func (c *Client) specification(ctx context.Context, appName string) (spec, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.BaseURL+"/apps/appspecifications/"+url.PathEscape(appName), nil)
	if err != nil {
		return spec{}, err
	}
	req.Header.Set("Cache-Control", "no-cache")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return spec{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return spec{}, fmt.Errorf("app specifications status %d", resp.StatusCode)
	}
	var result struct {
		Status string `json:"status"`
		Data   spec   `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&result); err != nil {
		return spec{}, err
	}
	if result.Status != "success" || !strings.EqualFold(result.Data.Name, appName) {
		return spec{}, fmt.Errorf("missing or invalid specification for %s", appName)
	}
	return result.Data, nil
}

// InstanceCount reads the declared placement count, rather than inferring it
// from a location list that may still be incomplete during first deployment.
func (c *Client) InstanceCount(ctx context.Context, appName string) (int, error) {
	s, err := c.specification(ctx, appName)
	if err != nil {
		return 0, err
	}
	if s.Instances < 1 {
		return 0, fmt.Errorf("missing or invalid instance count for %s", appName)
	}
	return s.Instances, nil
}

// SpecEncrypted reports whether the app's registered specification is
// encrypted: an enterprise specification (version 8 or later), which the
// public API serves with its compose withheld and its contents in the
// encrypted enterprise field.
func (c *Client) SpecEncrypted(ctx context.Context, appName string) (bool, error) {
	s, err := c.specification(ctx, appName)
	if err != nil {
		return false, err
	}
	if s.Version < 1 {
		return false, fmt.Errorf("missing or invalid specification for %s", appName)
	}
	return s.Version >= 8 && s.Enterprise != "", nil
}

// SpecHash is the hash of the registration or update that gave the app its
// present specification.
func (c *Client) SpecHash(ctx context.Context, appName string) (string, error) {
	s, err := c.specification(ctx, appName)
	if err != nil {
		return "", err
	}
	if s.Hash == "" {
		return "", fmt.Errorf("no hash in the specification of %s", appName)
	}
	return s.Hash, nil
}

type appLocationResp struct {
	Status string `json:"status"`
	Data   []struct {
		IP    string          `json:"ip"`
		Name  string          `json:"name"`
		Ports json.RawMessage `json:"ports"`
	} `json:"data"`
}

func New(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    &http.Client{Timeout: 10 * time.Second},
	}
}

// ListIPs queries the Flux API for the given app and returns the unique sorted
// list of node IPs (ports stripped). Returns nil (not error) when API returns
// empty data — matches shell behaviour where this gracefully falls back.
func (c *Client) ListIPs(ctx context.Context, appName string) ([]string, error) {
	url := fmt.Sprintf("%s/apps/location/%s", c.BaseURL, appName)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Cache-Control", "no-cache")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("flux api: status %d body=%s", resp.StatusCode, string(body))
	}
	var parsed appLocationResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("flux api: decode: %w (body=%s)", err, string(body))
	}
	if parsed.Status != "" && parsed.Status != "success" {
		return nil, fmt.Errorf("flux API returned location status %q", parsed.Status)
	}
	seen := map[string]bool{}
	out := []string{}
	for _, d := range parsed.Data {
		ip := d.IP
		// Strip trailing :port if present
		if idx := strings.LastIndex(ip, ":"); idx > 0 && !strings.Contains(ip[:idx], ":") {
			ip = ip[:idx]
		}
		if ip == "" || seen[ip] {
			continue
		}
		seen[ip] = true
		out = append(out, ip)
	}
	sort.Strings(out)
	return out, nil
}
