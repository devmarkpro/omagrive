package config

import (
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
)

// RedactedValue is the replacement string emitted in logs and formatted strings
// wherever OAuth secrets or secret-like values appear (INV-SEC-02).
const RedactedValue = "[REDACTED]"

const maxRedactDepth = 8

var (
	secretKeyExact = map[string]struct{}{
		"token":                  {},
		"access_token":           {},
		"accesstoken":            {},
		"refresh_token":          {},
		"refreshtoken":           {},
		"id_token":               {},
		"idtoken":                {},
		"oauth_token":            {},
		"oauthtoken":             {},
		"client_secret":          {},
		"clientsecret":           {},
		"secret":                 {},
		"authorization":          {},
		"code":                   {},
		"auth_code":              {},
		"authcode":               {},
		"authorization_code":     {},
		"code_verifier":          {},
		"codeverifier":           {},
		"password":               {},
		"passwd":                 {},
		"upload_id":              {},
		"uploadid":               {},
		"resumable_uri":          {},
		"resumableuri":           {},
		"conflict_resumable_uri": {},
		"conflictresumableuri":   {},
	}

	secretKeySuffixes = []string{
		"_secret",
		"_password",
		"_access_token",
		"_refresh_token",
		"_id_token",
		"_auth_code",
		"_code_verifier",
		"_oauth_token",
	}

	jsonSecretPattern = regexp.MustCompile(
		`(?i)"(access_token|refresh_token|id_token|client_secret|code_verifier|auth_code|authorization_code|oauth_token|code|token|secret|password|upload_id|resumable_uri|conflict_resumable_uri)"\s*:\s*"(?:[^"\\]|\\.)*"`,
	)

	kvSecretPattern = regexp.MustCompile(
		`(?i)(^|[\s?&"'(,])(access_token|refresh_token|id_token|client_secret|code_verifier|auth_code|authorization_code|oauth_token|secret|password|token|code|upload_id|resumable_uri|conflict_resumable_uri)=([^\s&"',)]+)`,
	)

	tokenPrefixPattern = regexp.MustCompile(
		`(?i)bearer\s+\S+|(?:ya29\.[^\s"'&]+|1//[^\s"'&]+|GOCSPX-[^\s"'&]+)`,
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

// RedactAttr is a slog ReplaceAttr function that masks sensitive attribute keys,
// sensitive group names, plain structs/maps, and secret-looking values (INV-SEC-02).
func RedactAttr(groups []string, a slog.Attr) slog.Attr {
	for _, g := range groups {
		if isSecretKey(g) {
			return slog.String(a.Key, RedactedValue)
		}
	}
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
		return slog.Attr{Key: a.Key, Value: redactAnyValue(a.Value.Any(), 0)}
	default:
		return a
	}
}

func redactAnyValue(v any, depth int) slog.Value {
	if v == nil {
		return slog.AnyValue(nil)
	}
	if lv, ok := v.(slog.LogValuer); ok {
		resolved := lv.LogValue()
		return RedactAttr(nil, slog.Attr{Value: resolved}).Value
	}
	switch typed := v.(type) {
	case time.Time:
		return slog.TimeValue(typed)
	case time.Duration:
		return slog.DurationValue(typed)
	case error:
		return slog.StringValue(RedactString(typed.Error()))
	case fmt.Stringer:
		return slog.StringValue(RedactString(typed.String()))
	}
	return redactReflectValue(reflect.ValueOf(v), depth)
}

func redactReflectValue(rv reflect.Value, depth int) slog.Value {
	if !rv.IsValid() {
		return slog.AnyValue(nil)
	}
	for rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return slog.AnyValue(nil)
		}
		if depth > maxRedactDepth {
			return slog.StringValue(RedactedValue)
		}
		if rv.CanInterface() {
			iface := rv.Interface()
			if lv, ok := iface.(slog.LogValuer); ok {
				return RedactAttr(nil, slog.Attr{Value: lv.LogValue()}).Value
			}
			switch typed := iface.(type) {
			case time.Time:
				return slog.TimeValue(typed)
			case time.Duration:
				return slog.DurationValue(typed)
			case error:
				return slog.StringValue(RedactString(typed.Error()))
			case fmt.Stringer:
				return slog.StringValue(RedactString(typed.String()))
			}
		}
		rv = rv.Elem()
		depth++
	}

	if depth > maxRedactDepth {
		return slog.StringValue(RedactedValue)
	}

	switch rv.Kind() {
	case reflect.String:
		return slog.StringValue(RedactString(rv.String()))
	case reflect.Bool:
		return slog.BoolValue(rv.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if rv.Type() == reflect.TypeOf(time.Duration(0)) {
			return slog.DurationValue(time.Duration(rv.Int()))
		}
		return slog.Int64Value(rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return slog.Uint64Value(rv.Uint())
	case reflect.Float32, reflect.Float64:
		return slog.Float64Value(rv.Float())
	case reflect.Struct:
		if rv.Type() == reflect.TypeOf(time.Time{}) {
			if t, ok := rv.Interface().(time.Time); ok {
				return slog.TimeValue(t)
			}
		}
		rt := rv.Type()
		attrs := make([]slog.Attr, 0, rt.NumField())
		for i := 0; i < rt.NumField(); i++ {
			sf := rt.Field(i)
			if !sf.IsExported() {
				continue
			}
			outKey := sf.Name
			tagKey := ""
			if rawTag := sf.Tag.Get("json"); rawTag != "" {
				name, _, _ := strings.Cut(rawTag, ",")
				if name == "-" {
					continue
				}
				if name != "" {
					outKey = name
					tagKey = name
				}
			}
			if isSecretKey(sf.Name) || (tagKey != "" && isSecretKey(tagKey)) {
				attrs = append(attrs, slog.String(outKey, RedactedValue))
				continue
			}
			attrs = append(attrs, slog.Attr{
				Key:   outKey,
				Value: redactReflectValue(rv.Field(i), depth+1),
			})
		}
		return slog.GroupValue(attrs...)
	case reflect.Map:
		keys := rv.MapKeys()
		sort.Slice(keys, func(i, j int) bool {
			return fmt.Sprint(keys[i].Interface()) < fmt.Sprint(keys[j].Interface())
		})
		attrs := make([]slog.Attr, 0, len(keys))
		for _, k := range keys {
			kStr := fmt.Sprint(k.Interface())
			if isSecretKey(kStr) {
				attrs = append(attrs, slog.String(kStr, RedactedValue))
				continue
			}
			attrs = append(attrs, slog.Attr{
				Key:   kStr,
				Value: redactReflectValue(rv.MapIndex(k), depth+1),
			})
		}
		return slog.GroupValue(attrs...)
	case reflect.Slice, reflect.Array:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			if rv.Kind() == reflect.Slice {
				return slog.StringValue(RedactString(string(rv.Bytes())))
			}
		}
		parts := make([]string, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			parts[i] = redactReflectValue(rv.Index(i), depth+1).String()
		}
		return slog.StringValue("[" + strings.Join(parts, " ") + "]")
	default:
		if rv.CanInterface() {
			return slog.StringValue(RedactString(fmt.Sprintf("%+v", rv.Interface())))
		}
		return slog.AnyValue(nil)
	}
}

// RedactString scrubs secret-looking tokens (Bearer credentials, Google ya29./1//
// tokens, client secrets, JSON secret strings, and sensitive query/kv pairs) from s.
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

	out := jsonSecretPattern.ReplaceAllString(s, `"$1":"`+RedactedValue+`"`)
	out = kvSecretPattern.ReplaceAllString(out, `${1}${2}=`+RedactedValue)
	out = tokenPrefixPattern.ReplaceAllString(out, RedactedValue)
	return out
}

func isSecretKey(key string) bool {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" {
		return false
	}
	norm := strings.ToLower(strings.ReplaceAll(trimmed, "-", "_"))
	if _, ok := secretKeyExact[norm]; ok {
		return true
	}
	for _, suffix := range secretKeySuffixes {
		if strings.HasSuffix(norm, suffix) {
			return true
		}
	}

	snake := camelToSnake(trimmed)
	if _, ok := secretKeyExact[snake]; ok {
		return true
	}
	for _, suffix := range secretKeySuffixes {
		if strings.HasSuffix(snake, suffix) {
			return true
		}
	}
	return false
}

func camelToSnake(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 4)
	runes := []rune(s)
	for i, r := range runes {
		if r == '-' || r == '_' {
			b.WriteByte('_')
			continue
		}
		if unicode.IsUpper(r) {
			if i > 0 {
				prev := runes[i-1]
				if unicode.IsLower(prev) || unicode.IsDigit(prev) ||
					(i+1 < len(runes) && unicode.IsLower(runes[i+1]) && unicode.IsUpper(prev)) {
					b.WriteByte('_')
				}
			}
			b.WriteRune(unicode.ToLower(r))
			continue
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}
