package protocol

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

func (c *Client) doJSONPostWithIdempotency(ctx context.Context, op, endpoint string, payload []byte, out any, extraOK ...int) error {
	idemKey, err := newUUIDv4()
	if err != nil {
		return fmt.Errorf("generate idempotency key: %w", err)
	}
	return c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := c.newAuthJSONRequest(ctx, http.MethodPost, endpoint, payload)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Idempotency-Key", idemKey)
		return req, nil
	}, func(resp *http.Response) (bool, error) {
		if isSuccessStatus(resp.StatusCode) || slices.Contains(extraOK, resp.StatusCode) {
			if out != nil && isSuccessStatus(resp.StatusCode) {
				if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
					return false, fmt.Errorf("decode %s response: %w", op, err)
				}
			}
			return false, nil
		}
		statusErr := newStatusError(op, resp)
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError {
			return true, statusErr
		}
		return false, statusErr
	})
}

func (c *Client) doWithRetry(ctx context.Context, buildReq func() (*http.Request, error), handleResp func(*http.Response) (retry bool, err error)) error {
	maxAttempts := max(1, c.MaxRetries+1)

	var lastErr error
	for attempt := range maxAttempts {
		if ctx.Err() != nil {
			return fmt.Errorf("request cancelled: %w", ctx.Err())
		}

		req, err := buildReq()
		if err != nil {
			return fmt.Errorf("build request: %w", err)
		}

		resp, err := c.httpClient().Do(req)
		if err != nil {
			lastErr = err
			if attempt == maxAttempts-1 {
				break
			}
			if sleepErr := sleepBackoff(ctx, c.backoffFor(attempt, "", "")); sleepErr != nil {
				return fmt.Errorf("retry backoff: %w", sleepErr)
			}
			continue
		}

		retry, handleErr := handleResp(resp)
		retryAfter := resp.Header.Get("Retry-After")
		rateLimitReset := resp.Header.Get("RateLimit-Reset")
		drainAndClose(resp.Body)

		if !retry {
			return handleErr
		}

		if handleErr != nil {
			lastErr = handleErr
		} else {
			lastErr = fmt.Errorf("retryable HTTP status %d", resp.StatusCode)
		}
		if attempt == maxAttempts-1 {
			break
		}
		if sleepErr := sleepBackoff(ctx, c.backoffFor(attempt, retryAfter, rateLimitReset)); sleepErr != nil {
			return fmt.Errorf("retry backoff: %w", sleepErr)
		}
	}
	return fmt.Errorf("request failed after %d attempts: %w", maxAttempts, lastErr)
}

func (c *Client) backoffFor(attempt int, retryAfter, rateLimitReset string) time.Duration {
	now := time.Now()
	if d, ok := parseRetryAfter(retryAfter, now); ok {
		return d
	}
	if d, ok := parseRateLimitReset(rateLimitReset, now); ok {
		return d
	}
	base := c.BaseBackoff
	if base <= 0 {
		base = defaultBaseBackoff
	}
	maxBackoff := max(maxBackoffCap, base)
	d := base
	for i := 0; i < attempt && d < maxBackoff; i++ {
		if d > maxBackoff/2 {
			return maxBackoff
		}
		d *= 2
	}
	return d
}

func parseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		return max(0, t.Sub(now)), true
	}
	return 0, false
}

func parseRateLimitReset(raw string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	// Values >= 1e9 are Unix epoch seconds; smaller values are delta-seconds (RFC draft-ietf-httpapi-ratelimit-headers / express-rate-limit).
	if n >= unixEpochSecondsFloor {
		return max(0, time.Unix(n, 0).Sub(now)), true
	}
	return time.Duration(n) * time.Second, true
}

func sleepBackoff(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	), nil
}
