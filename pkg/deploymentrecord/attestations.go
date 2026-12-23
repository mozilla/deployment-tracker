package deploymentrecord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// ErrUnresolved indicates a 404, which can mean no matches or insufficient access.
var ErrUnresolved = errors.New("GitHub could not resolve attestation lookup")

// Provenance returns the subset with GitHub provenance visible to this installation.
// A failed lookup is never equivalent to an empty match set.
func (c *Client) Provenance(ctx context.Context, digests []string) (map[string]bool, error) {
	body, err := json.Marshal(map[string]any{"predicate_type": "provenance", "subject_digests": digests})
	if err != nil {
		return nil, err
	}
	endpoint := fmt.Sprintf("%s/orgs/%s/attestations/bulk-list", c.baseURL, c.org)
	matches := map[string]bool{}
	seen := map[string]bool{}
	for cursor := ""; ; {
		if seen[cursor] {
			return nil, errors.New("repeated attestation cursor")
		}
		seen[cursor] = true
		target := endpoint + "?per_page=100"
		if cursor != "" {
			target += "&after=" + url.QueryEscape(cursor)
		}
		var link string
		data, status, err := c.request(ctx, http.MethodPost, target, body, &link)
		if err != nil {
			return nil, err
		}
		if status == http.StatusNotFound {
			return nil, ErrUnresolved
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("attestation lookup: HTTP %d", status)
		}
		var result struct {
			Items map[string][]json.RawMessage `json:"attestations_subject_digests"`
		}
		if err := json.Unmarshal(data, &result); err != nil {
			return nil, err
		}
		if result.Items == nil {
			return nil, errors.New("missing attestation results")
		}
		for _, d := range digests {
			if len(result.Items[d]) > 0 {
				matches[d] = true
			}
		}
		cursor = ""
		for _, part := range strings.Split(link, ",") {
			if !strings.Contains(part, `rel="next"`) {
				continue
			}
			raw, _, _ := strings.Cut(part, ";")
			next, err := url.Parse(strings.Trim(strings.TrimSpace(raw), "<>"))
			if err != nil || next.Query().Get("after") == "" {
				return nil, errors.New("invalid attestation pagination link")
			}
			cursor = next.Query().Get("after")
		}
		if cursor == "" {
			return matches, nil
		}
	}
}
