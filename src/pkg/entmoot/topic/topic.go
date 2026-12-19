// Package topic implements the MQTT-style topic pattern matcher used by
// Entmoot subscriber filters. The syntax below is the whole specification;
// ARCHITECTURE.md describes where filters sit in the delivery path, not the
// pattern grammar.
//
// Syntax rules (enforced by ValidPattern):
//
//   - Patterns and topics are slash-separated, non-empty, ASCII strings.
//     Every segment must be non-empty: a leading, trailing, or repeated
//     "/" is an invalid pattern / topic.
//   - Concrete segments match literally, case-sensitive.
//   - "+" is a single-segment wildcard; it must occupy the entire segment.
//     "foo+" or "+bar" is not a wildcard — patterns containing those are
//     rejected by ValidPattern. Matching against a literal such segment
//     compares it byte-for-byte with the topic.
//   - "#" is a multi-segment tail wildcard and matches zero or more trailing
//     segments. It must appear only in the final segment and alone in that
//     segment. "a/#" matches "a", "a/b", "a/b/c".
//   - An empty pattern or an empty topic never matches.
//
// Match is lenient: it never panics and returns false for invalid patterns
// or invalid topics. Callers that want strict rejection should call
// ValidPattern up-front. Topic well-formedness is enforced inline by Match
// (no separate ValidTopic helper is exported in v0).
package topic

import (
	"errors"
	"strings"
)

const (
	// segSep is the pattern/topic segment separator.
	segSep = "/"
	// wildSingle matches exactly one segment.
	wildSingle = "+"
	// wildMulti matches zero or more trailing segments.
	wildMulti = "#"
)

// ValidPattern reports nil if pattern is well-formed per the rules in the
// package godoc. It returns a descriptive error otherwise. The empty string
// is not a valid pattern.
func ValidPattern(pattern string) error {
	if pattern == "" {
		return errors.New("topic: empty pattern")
	}
	segs := strings.Split(pattern, segSep)
	for i, seg := range segs {
		if seg == "" {
			return errors.New("topic: empty segment in pattern")
		}
		// '#' must stand alone and only as the final segment.
		if strings.Contains(seg, wildMulti) {
			if seg != wildMulti {
				return errors.New("topic: '#' must occupy an entire segment")
			}
			if i != len(segs)-1 {
				return errors.New("topic: '#' must be the final segment")
			}
		}
		// '+' must stand alone in its segment.
		if strings.Contains(seg, wildSingle) && seg != wildSingle {
			return errors.New("topic: '+' must occupy an entire segment")
		}
	}
	return nil
}

// ValidTopic validates a concrete topic name. Unlike ValidPattern it rejects
// MQTT wildcards. Topic bytes must be printable ASCII so every peer applies
// identical byte-level length and matching rules.
func ValidTopic(s string) error {
	if s == "" {
		return errors.New("topic: empty topic")
	}
	for _, b := range []byte(s) {
		if b < 0x21 || b > 0x7e {
			return errors.New("topic: topic must be printable ASCII")
		}
	}
	for _, seg := range strings.Split(s, segSep) {
		if seg == "" {
			return errors.New("topic: empty segment in topic")
		}
		if strings.ContainsAny(seg, "+#") {
			return errors.New("topic: concrete topic contains wildcard")
		}
	}
	return nil
}

func validTopic(s string) bool {
	return ValidTopic(s) == nil
}

// Match reports whether topic matches pattern per MQTT-style semantics with
// '+' as a single-segment wildcard and '#' as a multi-segment tail wildcard.
//
// Match never panics. An invalid pattern or an invalid topic returns false;
// callers that want strictness should call ValidPattern first.
func Match(pattern, topic string) bool {
	if ValidPattern(pattern) != nil {
		return false
	}
	if !validTopic(topic) {
		return false
	}

	patSegs := strings.Split(pattern, segSep)
	topSegs := strings.Split(topic, segSep)

	for i, p := range patSegs {
		// Multi-segment wildcard: consume all remaining topic segments
		// (including zero). ValidPattern guarantees this is the final
		// pattern segment.
		if p == wildMulti {
			return true
		}
		// If the pattern still has segments but the topic is exhausted,
		// no match.
		if i >= len(topSegs) {
			return false
		}
		if p == wildSingle {
			// '+' matches exactly one segment; any non-empty segment
			// qualifies. validTopic has already guaranteed non-empty.
			continue
		}
		if p != topSegs[i] {
			return false
		}
	}
	// All pattern segments consumed; topic must be exhausted for a match.
	return len(patSegs) == len(topSegs)
}

// Set is a compiled list of patterns that reports whether a topic matches any
// of them. Patterns without wildcards are looked up in a map, so a long list
// of exact topics costs one lookup per topic.
type Set struct {
	patterns []string
	exact    map[string]struct{}
	wildcard [][]string
}

// NewSet compiles patterns, rejecting the first one ValidPattern rejects.
func NewSet(patterns []string) (*Set, error) {
	set := &Set{patterns: patterns, exact: make(map[string]struct{}, len(patterns))}
	for _, pattern := range patterns {
		if err := ValidPattern(pattern); err != nil {
			return nil, err
		}
		if strings.ContainsAny(pattern, wildSingle+wildMulti) {
			set.wildcard = append(set.wildcard, strings.Split(pattern, segSep))
		} else {
			set.exact[pattern] = struct{}{}
		}
	}
	return set, nil
}

// Patterns returns the patterns the set was compiled from.
func (s *Set) Patterns() []string { return s.patterns }

// Match reports whether a well-formed topic matches any pattern in the set.
// Unlike the package-level Match it does not validate topic: callers pass
// topics of messages that were validated on the way in.
func (s *Set) Match(topic string) bool {
	if _, ok := s.exact[topic]; ok {
		return true
	}
	for _, pattern := range s.wildcard {
		if matchSegments(pattern, topic) {
			return true
		}
	}
	return false
}

// MatchAny reports whether any of topics matches the set.
func (s *Set) MatchAny(topics []string) bool {
	for _, topic := range topics {
		if s.Match(topic) {
			return true
		}
	}
	return false
}

// matchSegments is Match over a pattern already split into segments, walking
// topic in place rather than splitting it.
func matchSegments(pattern []string, topic string) bool {
	remaining, exhausted := topic, false
	for _, segment := range pattern {
		if segment == wildMulti {
			return true
		}
		if exhausted {
			return false
		}
		current, rest, more := strings.Cut(remaining, segSep)
		if more {
			remaining = rest
		} else {
			exhausted = true
		}
		if segment != wildSingle && segment != current {
			return false
		}
	}
	return exhausted
}
