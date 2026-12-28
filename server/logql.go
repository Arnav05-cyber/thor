package main

import (
	"fmt"
	"strings"
)

type LabelMatcher struct {
	Key   string
	Value string
	Neg   bool // true for !=
}

type LineFilter struct {
	Text string
	Neg  bool // true for !=
}

type LogQLQuery struct {
	Labels  []LabelMatcher
	Filters []LineFilter
}

// ParseLogQL parses expressions like:
//   {app="Folio-backend", level="ERROR"} |= "timeout" != "retry"
func ParseLogQL(input string) (LogQLQuery, error) {
	var q LogQLQuery
	s := strings.TrimSpace(input)
	if s == "" {
		return q, nil
	}

	// 1. Optional label selector block: { ... }
	if strings.HasPrefix(s, "{") {
		end := strings.IndexByte(s, '}')
		if end == -1 {
			return q, fmt.Errorf("unclosed '{' in LogQL query")
		}
		inside := strings.TrimSpace(s[1:end])
		s = strings.TrimSpace(s[end+1:])

		if inside != "" {
			parts := strings.Split(inside, ",")
			for _, part := range parts {
				part = strings.TrimSpace(part)
				if part == "" {
					continue
				}
				var key, val string
				var neg bool
				if idx := strings.Index(part, "!="); idx != -1 {
					key = strings.TrimSpace(part[:idx])
					val = strings.TrimSpace(part[idx+2:])
					neg = true
				} else if idx := strings.IndexByte(part, '='); idx != -1 {
					key = strings.TrimSpace(part[:idx])
					val = strings.TrimSpace(part[idx+1:])
				} else {
					return q, fmt.Errorf("invalid label matcher: %q", part)
				}
				if key == "" {
					return q, fmt.Errorf("empty label key in: %q", part)
				}
				q.Labels = append(q.Labels, LabelMatcher{
					Key:   key,
					Value: strings.Trim(val, `"`),
					Neg:   neg,
				})
			}
		}
	}

	// 2. Line filters: |= "..." or != "..."
	for len(s) > 0 {
		var neg bool
		if strings.HasPrefix(s, "|=") {
			s = strings.TrimSpace(s[2:])
		} else if strings.HasPrefix(s, "!=") {
			neg = true
			s = strings.TrimSpace(s[2:])
		} else {
			return q, fmt.Errorf("expected '|=' or '!=' near %q", s)
		}

		if len(s) == 0 || s[0] != '"' {
			return q, fmt.Errorf("expected quoted string near %q", s)
		}
		s = s[1:]
		closeIdx := strings.IndexByte(s, '"')
		if closeIdx == -1 {
			return q, fmt.Errorf("unclosed quote in line filter")
		}
		q.Filters = append(q.Filters, LineFilter{
			Text: s[:closeIdx],
			Neg:  neg,
		})
		s = strings.TrimSpace(s[closeIdx+1:])
	}

	return q, nil
}

func (q LogQLQuery) MatchesLabels(labels map[string]string) bool {
	for _, m := range q.Labels {
		got := labels[m.Key]
		if m.Neg {
			if got == m.Value {
				return false
			}
		} else {
			if got != m.Value {
				return false
			}
		}
	}
	return true
}

func (q LogQLQuery) MatchesLine(msg string) bool {
	if len(q.Filters) == 0 {
		return true
	}
	lower := strings.ToLower(msg)
	for _, f := range q.Filters {
		has := strings.Contains(lower, strings.ToLower(f.Text))
		if f.Neg && has {
			return false
		}
		if !f.Neg && !has {
			return false
		}
	}
	return true
}

// PositiveTerms returns all |= filter texts joined with spaces so the
// inverted index can pre-filter candidates via SearchAll.
func (q LogQLQuery) PositiveTerms() string {
	var parts []string
	for _, f := range q.Filters {
		if !f.Neg && strings.TrimSpace(f.Text) != "" {
			parts = append(parts, f.Text)
		}
	}
	return strings.Join(parts, " ")
}