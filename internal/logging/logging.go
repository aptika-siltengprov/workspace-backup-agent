package logging

import (
	"cmp"
	"io"
	"log/slog"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

var (
	httpURLRe      = regexp.MustCompile(`https?://[^\s"'<>]+`)
	amzSignatureRe = regexp.MustCompile(`X-Amz-Signature=[^\s"'<>&]+`)
)

// New creates a structured slog.Logger with secret redaction.
func New(format, level string, w io.Writer, secrets ...string) *slog.Logger {
	if w == nil {
		return slog.New(slog.DiscardHandler)
	}
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}

	filtered := normalizeSecrets(secrets)

	opts := &slog.HandlerOptions{
		Level: lvl,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			switch a.Value.Kind() {
			case slog.KindString:
				return slog.String(a.Key, redactWithSortedSecrets(a.Value.String(), filtered))
			case slog.KindAny:
				if err, ok := a.Value.Any().(error); ok {
					return slog.String(a.Key, redactWithSortedSecrets(err.Error(), filtered))
				}
			}
			return a
		},
	}

	var handler slog.Handler
	if strings.EqualFold(format, "json") {
		handler = slog.NewJSONHandler(w, opts)
	} else {
		handler = slog.NewTextHandler(w, opts)
	}

	return slog.New(handler)
}

// Redact replaces any occurrence of secrets or Upload Grant URL query parameters with [REDACTED].
func Redact(s string, secrets ...string) string {
	return redactWithSortedSecrets(s, normalizeSecrets(secrets))
}

func normalizeSecrets(secrets []string) []string {
	if len(secrets) == 0 {
		return nil
	}
	filtered := make([]string, 0, len(secrets))
	for _, sec := range secrets {
		if sec != "" {
			filtered = append(filtered, sec)
		}
	}
	// Sort longest-first so a shorter prefix/substring secret does not leave trailing characters of a longer secret unredacted.
	slices.SortFunc(filtered, func(a, b string) int {
		return cmp.Compare(len(b), len(a))
	})
	return filtered
}

func redactWithSortedSecrets(s string, secrets []string) string {
	for _, sec := range secrets {
		s = strings.ReplaceAll(s, sec, "[REDACTED]")
	}
	s = httpURLRe.ReplaceAllStringFunc(s, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil || u.RawQuery == "" {
			return raw
		}
		if isPresignedQuery(u.RawQuery) {
			u.RawQuery = "REDACTED"
			return u.String()
		}
		return raw
	})
	s = amzSignatureRe.ReplaceAllString(s, "X-Amz-Signature=[REDACTED]")
	return s
}

func isPresignedQuery(q string) bool {
	lower := strings.ToLower(q)
	return strings.Contains(lower, "x-amz-") ||
		strings.Contains(lower, "x-goog-") ||
		strings.Contains(lower, "signature=") ||
		strings.Contains(lower, "awsaccesskeyid=")
}
