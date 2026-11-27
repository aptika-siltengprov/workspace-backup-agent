package cron

import (
	"testing"
	"time"
)

func TestParseAndNext(t *testing.T) {
	tests := []struct {
		name    string
		expr    string
		after   time.Time
		want    time.Time
		wantErr bool
	}{
		{
			name:  "every minute",
			expr:  "* * * * *",
			after: time.Date(2026, 11, 26, 10, 15, 30, 0, time.UTC),
			want:  time.Date(2026, 11, 26, 10, 16, 0, 0, time.UTC),
		},
		{
			name:  "step minutes",
			expr:  "*/15 * * * *",
			after: time.Date(2026, 11, 26, 10, 15, 0, 0, time.UTC),
			want:  time.Date(2026, 11, 26, 10, 30, 0, 0, time.UTC),
		},
		{
			name:  "range and step",
			expr:  "0 2-6/2 * * *",
			after: time.Date(2026, 11, 26, 2, 0, 0, 0, time.UTC),
			want:  time.Date(2026, 11, 26, 4, 0, 0, 0, time.UTC),
		},
		{
			name:  "start slash step",
			expr:  "5/15 * * * *",
			after: time.Date(2026, 11, 26, 10, 5, 0, 0, time.UTC),
			want:  time.Date(2026, 11, 26, 10, 20, 0, 0, time.UTC),
		},
		{
			name:  "day of week 7 as sunday",
			expr:  "0 0 * * 7",
			after: time.Date(2026, 11, 26, 10, 15, 0, 0, time.UTC), // Thursday
			want:  time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC),   // Sunday
		},
		{
			name:  "comma list",
			expr:  "5,30 12 * * *",
			after: time.Date(2026, 11, 26, 12, 5, 0, 0, time.UTC),
			want:  time.Date(2026, 11, 26, 12, 30, 0, 0, time.UTC),
		},
		{
			name:  "alias hourly",
			expr:  "@hourly",
			after: time.Date(2026, 11, 26, 10, 15, 0, 0, time.UTC),
			want:  time.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC),
		},
		{
			name:  "alias daily",
			expr:  "@daily",
			after: time.Date(2026, 11, 26, 10, 15, 0, 0, time.UTC),
			want:  time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC),
		},
		{
			name:  "alias weekly (sunday)",
			expr:  "@weekly",
			after: time.Date(2026, 11, 26, 10, 15, 0, 0, time.UTC), // Thursday
			want:  time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC),   // Sunday
		},
		{
			name:    "invalid field count",
			expr:    "* * *",
			wantErr: true,
		},
		{
			name:    "out of range minute",
			expr:    "60 * * * *",
			wantErr: true,
		},
		{
			name:    "zero step",
			expr:    "*/0 * * * *",
			wantErr: true,
		},
		{
			name:    "invalid alias",
			expr:    "@yearly",
			wantErr: true,
		},
		{
			name:    "impossible calendar date feb 31",
			expr:    "0 0 31 2 *",
			wantErr: true,
		},
		{
			name:    "impossible calendar date apr 31",
			expr:    "0 0 31 4 *",
			wantErr: true,
		},
		{
			name:  "feb 31 with weekday still matches mondays in feb",
			expr:  "0 0 31 2 1",
			after: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
			want:  time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC),
		},
		{
			name:  "leap day across century non-leap year 2100",
			expr:  "0 0 29 2 *",
			after: time.Date(2096, 3, 1, 0, 0, 0, 0, time.UTC),
			want:  time.Date(2104, 2, 29, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sched, err := Parse(tc.expr)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Parse(%q) expected error, got nil", tc.expr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%q) unexpected error: %v", tc.expr, err)
			}
			got := sched.Next(tc.after)
			if !got.Equal(tc.want) {
				t.Fatalf("Next(%v) = %v, want %v", tc.after, got, tc.want)
			}
		})
	}
}
