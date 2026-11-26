package logging

import (
	"io"
	"log/slog"
	"net/url"
	"strings"
)

// New creates a structured slog.Logger with secret redaction.
func New(format, level string, w io.Writer, secrets ...string) *slog.Logger {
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

	filtered := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if s != "" {
			filtered = append(filtered, s)
		}
	}

	opts := &slog.HandlerOptions{
		Level: lvl,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			switch a.Value.Kind() {
			case slog.KindString:
				return slog.String(a.Key, Redact(a.Value.String(), filtered...))
			case slog.KindAny:
				if err, ok := a.Value.Any().(error); ok {
					return slog.String(a.Key, Redact(err.Error(), filtered...))
				}
			}
			return a
		},
	}

	var handler slog.Handler
	if strings.ToLower(format) == "json" {
		handler = slog.NewJSONHandler(w, opts)
	} else {
		handler = slog.NewTextHandler(w, opts)
	}

	return slog.New(handler)
}

// Redact replaces any occurrence of secrets or presigned URL query parameters with [REDACTED].
func Redact(s string, secrets ...string) string {
	for _, sec := range secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "[REDACTED]")
		}
	}
	// Also redact presigned S3 query strings if a URL slipped into an error message.
	if idx := strings.Index(s, "X-Amz-Signature="); idx != -1 {
		if u, err := url.Parse(s); err == nil && u.RawQuery != "" {
			u.RawQuery = "REDACTED"
			return u.String()
		}
		return s[:idx] + "X-Amz-Signature=[REDACTED]"
	}
	return s
}
