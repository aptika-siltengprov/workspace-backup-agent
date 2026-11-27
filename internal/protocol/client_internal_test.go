package protocol

import (
	"testing"
	"time"
)

func TestBackoffForDoesNotOverflowOnLargeAttempt(t *testing.T) {
	c := NewClient("https://example.com", "k", nil)
	c.BaseBackoff = 500 * time.Millisecond

	for _, attempt := range []int{0, 1, 10, 30, 63, 100} {
		d := c.backoffFor(attempt, "", "")
		if d <= 0 {
			t.Fatalf("attempt=%d: backoffFor returned non-positive duration %v", attempt, d)
		}
		if d > time.Minute {
			t.Fatalf("attempt=%d: backoffFor = %v, expected <= 1m cap", attempt, d)
		}
	}
}
