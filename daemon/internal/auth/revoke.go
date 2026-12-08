package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const defaultRevokeTimeout = 10 * time.Second

// RevokeToken sends a best-effort RFC 7009 token revocation POST to revokeURL
// under a bounded 10s context (unless ctx already has a tighter deadline).
// Redirects are rejected so POSTed tokens are never replayed, and tokens/bodies
// are never logged or embedded in returned errors (INV-SEC-02).
func RevokeToken(ctx context.Context, httpClient *http.Client, revokeURL, token string) error {
	trimmedToken := strings.TrimSpace(token)
	if trimmedToken == "" {
		return errors.New("revoke token: token must not be empty")
	}

	target := strings.TrimSpace(revokeURL)
	if target == "" {
		target = DefaultRevokeURL
	}
	u, err := validateEndpointURL(target)
	if err != nil {
		return fmt.Errorf("revoke token: invalid endpoint URL: %w", err)
	}

	if ctx == nil {
		return errors.New("revoke token: context must not be nil")
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	if deadline, ok := reqCtx.Deadline(); !ok || time.Until(deadline) > defaultRevokeTimeout {
		reqCtx, cancel = context.WithTimeout(reqCtx, defaultRevokeTimeout)
		defer cancel()
	}

	form := url.Values{}
	form.Set("token", trimmedToken)

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u.String(), strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("revoke token: build request: %s", scrubSecrets(err.Error(), trimmedToken))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	var client http.Client
	if httpClient == nil {
		base := defaultAuthHTTPClient()
		defer base.CloseIdleConnections()
		client = *base
		client.Timeout = defaultRevokeTimeout
	} else {
		client = *httpClient
		if client.Timeout <= 0 || client.Timeout > defaultRevokeTimeout {
			client.Timeout = defaultRevokeTimeout
		}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	// #nosec G704 -- u was strictly validated above as https or loopback http URL.
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("revoke token: request failed: %s", scrubSecrets(err.Error(), trimmedToken))
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("revoke token: server returned HTTP %d", resp.StatusCode)
	}
	return nil
}
