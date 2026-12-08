package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
)

const defaultTokenRefreshTimeout = 30 * time.Second

// TokenSourceOptions configures a PersistentTokenSource.
type TokenSourceOptions struct {
	ConfigManager *config.Manager
	Endpoint      oauth2.Endpoint
	HTTPClient    *http.Client
	Logger        *slog.Logger
	OnAuthError   func(error)
}

// PersistentTokenSource implements oauth2.TokenSource backed by config.Manager's
// 0600 atomic token persistence, preserving refresh tokens across refreshes and
// surfacing invalid_grant errors as ErrAuthRequired (INV-SEC-01, INV-SEC-02).
type PersistentTokenSource struct {
	cfgMgr      *config.Manager
	endpoint    oauth2.Endpoint
	httpClient  *http.Client
	logger      *slog.Logger
	onAuthError func(error)

	gate chan struct{}
}

// NewPersistentTokenSource constructs a PersistentTokenSource with bounded
// transport timeouts and validated endpoints.
func NewPersistentTokenSource(opts TokenSourceOptions) (*PersistentTokenSource, error) {
	if opts.ConfigManager == nil {
		return nil, errors.New("PersistentTokenSource requires non-nil ConfigManager")
	}
	endpoint := opts.Endpoint
	if endpoint.AuthURL == "" && endpoint.TokenURL == "" {
		endpoint = google.Endpoint
	}
	if endpoint.AuthURL == "" || endpoint.TokenURL == "" {
		return nil, errors.New("PersistentTokenSource Endpoint requires both AuthURL and TokenURL")
	}
	if _, err := validateEndpointURL(endpoint.AuthURL); err != nil {
		return nil, fmt.Errorf("invalid Endpoint.AuthURL: %w", err)
	}
	if _, err := validateEndpointURL(endpoint.TokenURL); err != nil {
		return nil, fmt.Errorf("invalid Endpoint.TokenURL: %w", err)
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = defaultAuthHTTPClient()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}

	return &PersistentTokenSource{
		cfgMgr:      opts.ConfigManager,
		endpoint:    endpoint,
		httpClient:  httpClient,
		logger:      logger,
		onAuthError: opts.OnAuthError,
		gate:        make(chan struct{}, 1),
	}, nil
}

// Token returns a valid OAuth2 access token under a bounded 30s timeout,
// refreshing and atomically persisting updated tokens when expired or updated.
func (p *PersistentTokenSource) Token() (*oauth2.Token, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultTokenRefreshTimeout)
	defer cancel()
	return p.TokenWithContext(ctx)
}

// TokenWithContext returns a valid OAuth2 access token using ctx for refresh HTTP calls.
func (p *PersistentTokenSource) TokenWithContext(ctx context.Context) (*oauth2.Token, error) {
	if ctx == nil {
		return nil, errors.New("token source: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	select {
	case p.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	locked := true
	unlock := func() {
		if locked {
			<-p.gate
			locked = false
		}
	}
	defer unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	creds, err := p.cfgMgr.LoadCredentials()
	if err != nil {
		onErr := p.onAuthError
		unlock()
		if errors.Is(err, os.ErrNotExist) {
			authErr := fmt.Errorf("%w: missing OAuth credentials", ErrAuthRequired)
			if onErr != nil {
				onErr(authErr)
			}
			return nil, authErr
		}
		return nil, fmt.Errorf("load oauth credentials: %s", scrubSecrets(err.Error()))
	}
	if strings.TrimSpace(creds.ClientID) == "" || strings.TrimSpace(creds.ClientSecret) == "" {
		onErr := p.onAuthError
		unlock()
		authErr := fmt.Errorf("%w: empty OAuth credentials", ErrAuthRequired)
		if onErr != nil {
			onErr(authErr)
		}
		return nil, authErr
	}

	stored, err := p.cfgMgr.LoadToken()
	if err != nil {
		onErr := p.onAuthError
		unlock()
		if errors.Is(err, os.ErrNotExist) {
			authErr := fmt.Errorf("%w: missing stored OAuth token", ErrAuthRequired)
			if onErr != nil {
				onErr(authErr)
			}
			return nil, authErr
		}
		return nil, fmt.Errorf("load oauth token: %s", scrubSecrets(err.Error(), creds.ClientSecret))
	}

	seed := &oauth2.Token{
		AccessToken:  stored.AccessToken,
		TokenType:    stored.TokenType,
		RefreshToken: stored.RefreshToken,
		Expiry:       stored.Expiry,
	}
	if !seed.Valid() && strings.TrimSpace(seed.RefreshToken) == "" {
		onErr := p.onAuthError
		unlock()
		authErr := fmt.Errorf("%w: token expired and refresh token missing", ErrAuthRequired)
		p.logger.Warn("oauth token unusable", "error_code", "AUTH_REQUIRED")
		if onErr != nil {
			onErr(authErr)
		}
		return nil, authErr
	}

	oauthCfg := &oauth2.Config{
		ClientID:     creds.ClientID,
		ClientSecret: creds.ClientSecret,
		Endpoint:     p.endpoint,
		Scopes:       []string{ScopeDrive},
	}

	refreshCtx := context.WithValue(ctx, oauth2.HTTPClient, p.httpClient)

	newTok, err := oauthCfg.TokenSource(refreshCtx, seed).Token()
	if err != nil {
		if IsInvalidGrant(err) {
			onErr := p.onAuthError
			unlock()
			authErr := fmt.Errorf("%w: refresh token rejected (invalid_grant)", ErrAuthRequired)
			p.logger.Warn("oauth token refresh rejected", "error_code", "AUTH_REQUIRED", "reason", "invalid_grant")
			if onErr != nil {
				onErr(authErr)
			}
			return nil, authErr
		}
		unlock()

		msg := "refresh oauth token: " + scrubSecrets(err.Error(), creds.ClientSecret, stored.AccessToken, stored.RefreshToken)
		var retrieveErr *oauth2.RetrieveError
		if errors.As(err, &retrieveErr) {
			// Do not unwrap HTTP response body errors that could contain raw OAuth server payloads.
			return nil, errors.New(msg)
		}
		// Preserve non-RetrieveError cause chain (e.g. *url.Error, *net.OpError, context.Canceled/DeadlineExceeded)
		// so Drive's IsNetworkError detects offline token-refresh failures cleanly (INV-FUSE-03).
		return nil, &redactedError{msg: msg, err: err}
	}

	if newTok.RefreshToken == "" && stored.RefreshToken != "" {
		newTok.RefreshToken = stored.RefreshToken
	}

	changed := newTok.AccessToken != stored.AccessToken ||
		newTok.TokenType != stored.TokenType ||
		newTok.RefreshToken != stored.RefreshToken ||
		!newTok.Expiry.Equal(stored.Expiry)

	if changed {
		updated := config.Token{
			AccessToken:  newTok.AccessToken,
			TokenType:    newTok.TokenType,
			RefreshToken: newTok.RefreshToken,
			Expiry:       newTok.Expiry,
			AccountID:    stored.AccountID,
			AccountEmail: stored.AccountEmail,
		}
		if saveErr := p.cfgMgr.SaveToken(updated); saveErr != nil {
			unlock()
			return nil, fmt.Errorf(
				"persist refreshed token: %s",
				scrubSecrets(saveErr.Error(), creds.ClientSecret, newTok.AccessToken, newTok.RefreshToken, stored.AccessToken, stored.RefreshToken),
			)
		}
		p.logger.Debug("oauth access token refreshed and persisted")
	}

	unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return newTok, nil
}

type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// IsInvalidGrant reports whether err indicates an OAuth2 invalid_grant rejection
// via ErrAuthRequired or *oauth2.RetrieveError (ErrorCode or JSON/HTTP error body).
func IsInvalidGrant(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrAuthRequired) {
		return true
	}
	var retrieveErr *oauth2.RetrieveError
	if errors.As(err, &retrieveErr) {
		if code := strings.TrimSpace(retrieveErr.ErrorCode); code != "" {
			return strings.EqualFold(code, "invalid_grant")
		}
		if len(retrieveErr.Body) > 0 {
			var bodyErr struct {
				Error string `json:"error"`
			}
			if jsonErr := json.Unmarshal(retrieveErr.Body, &bodyErr); jsonErr == nil {
				if errCode := strings.TrimSpace(bodyErr.Error); errCode != "" {
					return strings.EqualFold(errCode, "invalid_grant")
				}
			}
		}
	}
	return false
}
