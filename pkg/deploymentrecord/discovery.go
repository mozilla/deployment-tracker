package deploymentrecord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bradleyfalzon/ghinstallation/v2"
)

// App discovers installation IDs without granting access to unconfigured organizations.
type App struct {
	base      string
	client    *http.Client
	transport func() (*ghinstallation.AppsTransport, error)
}

// NewApp validates configuration before starting the Kubernetes watches.
func NewApp(base, id string, key []byte, path string) (*App, error) {
	appID, err := strconv.ParseInt(id, 10, 64)
	if err != nil || appID <= 0 {
		return nil, errors.New("invalid GH_APP_ID")
	}
	if !strings.Contains(base, "://") {
		base = "https://" + base
	}
	base = strings.TrimRight(base, "/")
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || !validScheme(u) {
		return nil, errors.New("invalid GitHub App API URL")
	}
	factory := func() (*ghinstallation.AppsTransport, error) {
		if path != "" {
			return ghinstallation.NewAppsTransportKeyFromFile(http.DefaultTransport, appID, path)
		}
		return ghinstallation.NewAppsTransport(http.DefaultTransport, appID, key)
	}
	tr, err := factory()
	if err != nil {
		return nil, fmt.Errorf("initialize GitHub App: %w", err)
	}
	client := &http.Client{
		Transport:     tr,
		Timeout:       30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &App{base: base, transport: factory, client: client}, nil
}

func validScheme(u *url.URL) bool {
	return u.Scheme == "https" || (u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost"))
}

type account struct {
	Login string `json:"login"`
}

type installation struct {
	ID          int64             `json:"id"`
	Account     account           `json:"account"`
	Permissions map[string]string `json:"permissions"`
	Suspended   *time.Time        `json:"suspended_at"`
}

func (a *App) page(ctx context.Context, page int) ([]installation, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/app/installations?per_page=100&page=%d", a.base, page), nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("list installations: HTTP %d", resp.StatusCode)
	}
	var items []installation
	if err := json.NewDecoder(io.LimitReader(resp.Body, 10<<20)).Decode(&items); err != nil {
		return nil, err
	}
	return items, nil
}

// Discover returns active installations with sufficient permissions for reporting.
func (a *App) Discover(ctx context.Context, orgs []string) (map[string]int64, error) {
	allowed := map[string]bool{}
	for _, org := range orgs {
		allowed[org] = true
	}
	ids := map[string]int64{}
	for page := 1; ; page++ {
		items, err := a.page(ctx, page)
		if err != nil {
			return nil, err
		}
		for _, i := range items {
			org := strings.ToLower(i.Account.Login)
			att := i.Permissions["attestations"]
			if allowed[org] && i.Suspended == nil && i.ID > 0 && (att == "read" || att == "write") && i.Permissions["artifact_metadata"] == "write" {
				ids[org] = i.ID
			}
		}
		if len(items) < 100 {
			return ids, nil
		}
	}
}

// Installation creates a dedicated token transport and rate limiter per organization.
func (a *App) Installation(org string, id int64) (*Client, error) {
	tr, err := a.transport()
	if err != nil {
		return nil, err
	}
	tr.BaseURL = a.base
	c, err := NewClient(a.base, org, WithTimeout(30), WithStrictSnapshots())
	if err != nil {
		return nil, err
	}
	c.transport = ghinstallation.NewFromAppsTransport(tr, id)
	return c, nil
}
