package config

import (
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strings"
)

// RedactedValue is the replacement string emitted in logs and formatted strings
// wherever OAuth secrets or secret-like values appear (INV-SEC-02).
const RedactedValue = "[REDACTED]"

var (
	secretKeyExact = map[string]struct{}{
		"token":              {},
		"access_token":       {},
		"accesstoken":        {},
		"refresh_token":      {},
		"refreshtoken":       {},
		"id_token":           {},
		"idtoken":            {},
		"client_secret":      {},
		"clientsecret":       {},
		"secret":             {},
		"authorization":      {},
		"code":               {},
		"auth_code":          {},
		"authcode":           {},
		"authorization_code": {},
		"code_verifier":      {},
		"codeverifier":       {},
		"password":           {},
		"passwd":             {},
	}

	secretKeySuffixes = []string{
		"_secret",
		"_password",
		"_access_token",
		"_refresh_token",
		"_id_token",
		"_auth_code",
		"_code_verifier",
	}

	// Patterns matching OAuth tokens, client secrets, Bearer credentials, and
	// sensitive query/form parameters inside arbitrary log messages or values.
	secretValuePattern = regexp.MustCompile(
		`(?i)(?:bearer\s+\S+|(?:access_token|refresh_token|client_secret|code_verifier|auth_code)=[^\s&"']+|[?&]code=[^\s&"']+)` +
			`|(?:ya29\.[^\s"'&]+|1//[^\s"'&]+|GOCSPX-[^\s"'&]+)`,
	)
)

// NewLoggerOptions returns slog.HandlerOptions configured with RedactAttr
// (INV-SEC-02).
func NewLoggerOptions(level slog.Level) *slog.HandlerOptions {
	return &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: RedactAttr,
	}
}

// NewJSONLogger returns a structured JSON slog.Logger enforcing INV-SEC-02 redaction.
func NewJSONLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, NewLoggerOptions(level)))
}

// NewTextLogger returns a structured text slog.Logger enforcing INV-SEC-02 redaction.
func NewTextLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, NewLoggerOptions(level)))
}

// RedactAttr is a slog ReplaceAttr function that masks sensitive attribute keys
// and secret-looking values (INV-SEC-02).
func RedactAttr(groups []string, a slog.Attr) slog.Attr {
	if isSecretKey(a.Key) {
		return slog.String(a.Key, RedactedValue)
	}

	switch a.Value.Kind() {
	case slog.KindGroup:
		sub := a.Value.Group()
		if len(sub) == 0 {
			return a
		}
		nextGroups := append(append([]string(nil), groups...), a.Key)
		out := make([]slog.Attr, len(sub))
		for i, g := range sub {
			out[i] = RedactAttr(nextGroups, g)
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(out...)}
	case slog.KindString:
		s := a.Value.String()
		redacted := RedactString(s)
		if redacted != s {
			return slog.String(a.Key, redacted)
		}
		return a
	case slog.KindLogValuer:
		resolved := a.Value.Resolve()
		return RedactAttr(groups, slog.Attr{Key: a.Key, Value: resolved})
	case slog.KindAny:
		v := a.Value.Any()
		if lv, ok := v.(slog.LogValuer); ok {
			return RedactAttr(groups, slog.Attr{Key: a.Key, Value: lv.LogValue()})
		}
		switch typed := v.(type) {
		case error:
			orig := typed.Error()
			if scrubbed := RedactString(orig); scrubbed != orig {
				return slog.String(a.Key, scrubbed)
			}
		case fmt.Stringer:
			orig := typed.String()
			if scrubbed := RedactString(orig); scrubbed != orig {
				return slog.String(a.Key, scrubbed)
			}
		}
		return a
	default:
		return a
	}
}

// RedactString scrubs secret-looking tokens (Bearer credentials, Google ya29./1//
// tokens, client secrets, and sensitive query parameters) from s.
func RedactString(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return s
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "bearer ") ||
		strings.HasPrefix(trimmed, "ya29.") ||
		strings.HasPrefix(trimmed, "1//") ||
		strings.HasPrefix(trimmed, "GOCSPX-") {
		return RedactedValue
	}
	return secretValuePattern.ReplaceAllStringFunc(s, func(match string) string {
		if strings.HasPrefix(match, "?") || strings.HasPrefix(match, "&") {
			if eq := strings.IndexByte(match, '='); eq > 0 {
				return match[:eq+1] + RedactedValue
			}
		}
		if eq := strings.IndexByte(match, '='); eq > 0 && !strings.HasPrefix(strings.ToLower(match), "bearer ") {
			return match[:eq+1] + RedactedValue
		}
		return RedactedValue
	})
}

func isSecretKey(key string) bool {
	norm := strings.ToLower(strings.TrimSpace(key))
	norm = strings.ReplaceAll(norm, "-", "_")
	if _, ok := secretKeyExact[norm]; ok {
		return true
	}
	for _, suffix := range secretKeySuffixes {
		if strings.HasSuffix(norm, suffix) {
			return true
		}
	}
	return false
}
