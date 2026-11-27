package cron

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Schedule represents a parsed 5-field UTC cron expression.
type Schedule struct {
	minutes  [60]bool
	hours    [24]bool
	days     [32]bool // 1..31
	months   [13]bool // 1..12
	weekdays [7]bool  // 0..6 (Sunday=0)
	domWild  bool
	dowWild  bool
}

// Parse parses a 5-field UTC cron expression or supported alias
// (@hourly, @daily, @weekly).
func Parse(expr string) (*Schedule, error) {
	trimmed := strings.TrimSpace(expr)
	switch trimmed {
	case "@hourly":
		trimmed = "0 * * * *"
	case "@daily":
		trimmed = "0 0 * * *"
	case "@weekly":
		trimmed = "0 0 * * 0"
	default:
		if strings.HasPrefix(trimmed, "@") {
			return nil, fmt.Errorf("unsupported cron alias %q", trimmed)
		}
	}

	fields := strings.Fields(trimmed)
	if len(fields) != 5 {
		return nil, fmt.Errorf("expected 5 cron fields, got %d", len(fields))
	}

	var s Schedule
	if err := parseField(fields[0], 0, 59, s.minutes[:]); err != nil {
		return nil, fmt.Errorf("minute field: %w", err)
	}
	if err := parseField(fields[1], 0, 23, s.hours[:]); err != nil {
		return nil, fmt.Errorf("hour field: %w", err)
	}
	s.domWild = fields[2] == "*"
	if err := parseField(fields[2], 1, 31, s.days[:]); err != nil {
		return nil, fmt.Errorf("day-of-month field: %w", err)
	}
	if err := parseField(fields[3], 1, 12, s.months[:]); err != nil {
		return nil, fmt.Errorf("month field: %w", err)
	}
	s.dowWild = fields[4] == "*"
	var dow [8]bool
	if err := parseField(fields[4], 0, 7, dow[:]); err != nil {
		return nil, fmt.Errorf("day-of-week field: %w", err)
	}
	if dow[7] {
		dow[0] = true
	}
	copy(s.weekdays[:], dow[:7])

	if s.dowWild && !s.domWild && !hasPossibleCalendarDay(s.months, s.days) {
		return nil, fmt.Errorf("schedule %q matches no valid calendar date", expr)
	}

	return &s, nil
}

var maxDaysInMonth = [13]int{0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

func hasPossibleCalendarDay(months [13]bool, days [32]bool) bool {
	for m := 1; m <= 12; m++ {
		if !months[m] {
			continue
		}
		for d := 1; d <= maxDaysInMonth[m]; d++ {
			if days[d] {
				return true
			}
		}
	}
	return false
}

func parseField(field string, minVal, maxVal int, dst []bool) error {
	for _, part := range strings.Split(field, ",") {
		if part == "" {
			return fmt.Errorf("empty list item in %q", field)
		}
		if err := parsePart(part, minVal, maxVal, dst); err != nil {
			return err
		}
	}
	return nil
}

func parsePart(part string, minVal, maxVal int, dst []bool) error {
	step := 1
	hasStep := false
	rangePart := part
	if idx := strings.IndexByte(part, '/'); idx >= 0 {
		hasStep = true
		rangePart = part[:idx]
		stepStr := part[idx+1:]
		n, err := strconv.Atoi(stepStr)
		if err != nil || n <= 0 {
			return fmt.Errorf("invalid step %q", stepStr)
		}
		step = n
	}

	var start, end int
	if rangePart == "*" {
		start, end = minVal, maxVal
	} else if idx := strings.IndexByte(rangePart, '-'); idx >= 0 {
		var err error
		start, err = strconv.Atoi(rangePart[:idx])
		if err != nil {
			return fmt.Errorf("invalid range start in %q", rangePart)
		}
		end, err = strconv.Atoi(rangePart[idx+1:])
		if err != nil {
			return fmt.Errorf("invalid range end in %q", rangePart)
		}
		if start < minVal || end > maxVal || start > end {
			return fmt.Errorf("range %d-%d out of bounds [%d,%d]", start, end, minVal, maxVal)
		}
	} else {
		val, err := strconv.Atoi(rangePart)
		if err != nil {
			return fmt.Errorf("invalid value %q", rangePart)
		}
		if val < minVal || val > maxVal {
			return fmt.Errorf("value %d out of bounds [%d,%d]", val, minVal, maxVal)
		}
		start = val
		if hasStep {
			end = maxVal
		} else {
			end = val
		}
	}

	for v := start; v <= end; v += step {
		dst[v] = true
	}
	return nil
}

// Next returns the next UTC time strictly after `after` that matches the schedule.
func (s *Schedule) Next(after time.Time) time.Time {
	t := after.UTC().Truncate(time.Minute).Add(time.Minute)
	// Search up to 8 years ahead to cover leap years including century non-leap years (e.g. 2096 -> 2104).
	limit := t.Add(8 * 366 * 24 * time.Hour)
	for !t.After(limit) {
		if !s.months[int(t.Month())] {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !s.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !s.hours[t.Hour()] {
			t = t.Add(time.Hour).Truncate(time.Hour)
			continue
		}
		if !s.minutes[t.Minute()] {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

func (s *Schedule) dayMatches(t time.Time) bool {
	dom := s.days[t.Day()]
	dow := s.weekdays[int(t.Weekday())]
	if s.domWild && s.dowWild {
		return true
	}
	if s.domWild {
		return dow
	}
	if s.dowWild {
		return dom
	}
	return dom || dow
}
