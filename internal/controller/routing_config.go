package controller

import (
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/validate/content"
)

func (cfg *Config) validateRouting() error {
	if cfg.NamespaceLabel == "" && cfg.LogicalEnvironment == "" {
		return errors.New("set LOGICAL_ENVIRONMENT or LOGICAL_ENVIRONMENT_NAMESPACE_LABEL")
	}
	if cfg.NamespaceLabel != "" && len(content.IsLabelKey(cfg.NamespaceLabel)) != 0 {
		return fmt.Errorf("invalid namespace label key %q", cfg.NamespaceLabel)
	}
	if (cfg.Organization == "") == (len(cfg.Organizations) == 0) {
		return errors.New("set exactly one of GITHUB_ORG and GITHUB_ORGS")
	}
	if len(cfg.Organizations) > 0 {
		if cfg.APIToken != "" || cfg.GHInstallID != "" || cfg.GHAppID == "" || (len(cfg.GHAppPrivateKey) == 0) == (cfg.GHAppPrivateKeyPath == "") {
			return errors.New("GITHUB_ORGS requires an App ID and one private key source without API_TOKEN or GH_INSTALL_ID")
		}
		seen := map[string]bool{}
		var orgs []string
		for _, raw := range cfg.Organizations {
			org := strings.ToLower(strings.TrimSpace(raw))
			if org == "" || strings.Trim(org, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
				return fmt.Errorf("invalid organization %q", raw)
			}
			if !seen[org] {
				orgs = append(orgs, org)
				seen[org] = true
			}
		}
		cfg.Organizations = orgs
	}
	return nil
}
