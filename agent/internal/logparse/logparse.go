// Package logparse turns raw container log lines into structured entries.
//
// It mirrors shared/log_utils.py, which the backend still uses to parse the
// logs it collects itself: both sides must classify a line the same way, so a
// change of rule here belongs there too (and the other way round).
package logparse

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

// LogLevels in their historical order of precedence for the free scan.
var LogLevels = []string{"CRITICAL", "FATAL", "ERROR", "WARN", "WARNING", "INFO", "DEBUG", "TRACE"}

var (
	ansiRE = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)

	// A bracketed level, tolerating the padding structlog's console renderer
	// emits ("[info     ]").
	bracketLevelRE = regexp.MustCompile(`\[\s*(\w+)\s*\]`)

	// A leading timestamp, removed before looking for a prefix level.
	leadingTimestampRE = regexp.MustCompile(`^\s*(?:\d{4}[-/]\d{2}[-/]\d{2}[T ]\S*\s+|\d{2}:\d{2}:\d{2}\S*\s+)?`)

	// A level printed as the line's prefix, followed by a separator. Longest
	// alternatives first so "WARN" never wins inside "WARNING".
	prefixLevelRE = regexp.MustCompile(`^(CRITICAL|WARNING|FATAL|ERROR|DEBUG|TRACE|WARN|INFO)\b\s*[:\-|]`)

	wordLevelRE = func() []*regexp.Regexp {
		out := make([]*regexp.Regexp, len(LogLevels))
		for i, level := range LogLevels {
			out[i] = regexp.MustCompile(`\b` + level + `\b`)
		}
		return out
	}()

	httpStatusREs = []*regexp.Regexp{
		regexp.MustCompile(`(?i)HTTP/\d\.\d["\s]+(\d{3})`),            // HTTP/1.1" 200 or HTTP/1.1 200
		regexp.MustCompile(`(?i)status[_\s]*(?:code)?[=:\s]+(\d{3})`), // status=200, status_code=200
		regexp.MustCompile(`(?i)\[(\d{3})\]`),                         // [200]
		regexp.MustCompile(`(?i)"\s+(\d{3})\s+\d+`),                   // nginx: " 200 1234"
		regexp.MustCompile(`(?i)\s(\d{3})\s+[-\d]+\s*$`),              // traefik: 200 123 at end
		regexp.MustCompile(`(?i)"status":\s*(\d{3})`),                 // JSON: "status": 200
	}

	dockerTimestampRE = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.?\d*Z?)\s+`)

	// Known noise from external libraries: every pattern of a group must match.
	noisePatterns = [][]*regexp.Regexp{
		// Go cgroup v2 parsing warning
		{regexp.MustCompile(`(?i)failed to parse CPU allowed micro secs`), regexp.MustCompile(`(?i)parsing.*"max"`)},
	}
)

// StripANSI removes ANSI colour/style escape codes, which otherwise sit next to
// the level word and defeat word-boundary matching.
func StripANSI(text string) string {
	return ansiRE.ReplaceAllString(text, "")
}

func normaliseLevel(level string) string {
	if level == "WARNING" {
		return "WARN"
	}
	return level
}

func isLevel(token string) bool {
	for _, level := range LogLevels {
		if token == level {
			return true
		}
	}
	return false
}

// DetectLogLevel returns the normalized level (WARNING -> WARN) or "".
//
// The level the emitter printed (bracketed, or as the line's prefix) outranks a
// level word that merely occurs in the text.
func DetectLogLevel(message string) string {
	upper := strings.ToUpper(StripANSI(message))

	for _, m := range bracketLevelRE.FindAllStringSubmatch(upper, -1) {
		if isLevel(m[1]) {
			return normaliseLevel(m[1])
		}
	}

	rest := leadingTimestampRE.ReplaceAllString(upper, "")
	if m := prefixLevelRE.FindStringSubmatch(rest); m != nil {
		return normaliseLevel(m[1])
	}

	for i, re := range wordLevelRE {
		if re.MatchString(upper) {
			return normaliseLevel(LogLevels[i])
		}
	}
	return ""
}

// DetectHTTPStatus returns the HTTP status found in an access-log style line, or 0.
func DetectHTTPStatus(message string) int {
	for _, re := range httpStatusREs {
		m := re.FindStringSubmatch(message)
		if m == nil {
			continue
		}
		status := atoi3(m[1])
		if status >= 100 && status < 600 {
			return status
		}
	}
	return 0
}

func atoi3(digits string) int {
	n := 0
	for _, c := range digits {
		n = n*10 + int(c-'0')
	}
	return n
}

// ParseDockerTimestamp parses a Docker log timestamp (always UTC); it falls
// back to now when the text is not a timestamp.
func ParseDockerTimestamp(text string, now func() time.Time) time.Time {
	text = strings.TrimRight(text, "Z")
	if t, err := time.ParseInLocation("2006-01-02T15:04:05.999999999", text, time.UTC); err == nil {
		return t
	}
	return now().UTC()
}

// ExtractTimestampAndMessage splits Docker's "<RFC3339Nano> <message>" prefix.
func ExtractTimestampAndMessage(line string, now func() time.Time) (time.Time, string) {
	if loc := dockerTimestampRE.FindStringSubmatchIndex(line); loc != nil {
		return ParseDockerTimestamp(line[loc[2]:loc[3]], now), line[loc[1]:]
	}
	return now().UTC(), line
}

// ShouldFilter reports whether a line is known noise.
func ShouldFilter(line string) bool {
	for _, group := range noisePatterns {
		all := true
		for _, re := range group {
			if !re.MatchString(line) {
				all = false
				break
			}
		}
		if all {
			return true
		}
	}
	return false
}

// ParseMessage returns the level, HTTP status and JSON fields of a message.
// Fields is nil unless the message is a JSON object.
func ParseMessage(message string) (level string, httpStatus int, fields map[string]any) {
	level = DetectLogLevel(message)
	httpStatus = DetectHTTPStatus(message)

	trimmed := strings.TrimSpace(message)
	if !strings.HasPrefix(trimmed, "{") {
		return level, httpStatus, nil
	}
	fields, ok := DecodeObject(trimmed)
	if !ok {
		return level, httpStatus, nil
	}
	if raw, ok := fields["level"].(string); ok {
		jsonLevel := strings.ToUpper(raw)
		if isLevel(jsonLevel) {
			level = normaliseLevel(jsonLevel)
		}
	}
	if n, ok := fields["status"].(json.Number); ok && IsIntegerLiteral(n) {
		if v, err := n.Int64(); err == nil {
			httpStatus = int(v)
		}
	}
	return level, httpStatus, fields
}

// DecodeObject decodes one JSON object, keeping numbers as json.Number so
// integers survive the round trip and "200" can be told apart from "200.0".
func DecodeObject(text string) (map[string]any, bool) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil || out == nil {
		return nil, false
	}
	// Trailing garbage makes the line plain text, as json.loads would.
	if strings.TrimSpace(text[dec.InputOffset():]) != "" {
		return nil, false
	}
	return out, true
}

// IsIntegerLiteral reports whether a JSON number was written as an integer.
func IsIntegerLiteral(n json.Number) bool {
	return !strings.ContainsAny(string(n), ".eE")
}

// Entry is one collected container log line.
type Entry struct {
	Timestamp      time.Time
	Host           string
	ContainerID    string
	ContainerName  string
	ComposeProject string
	ComposeService string
	Stream         string
	Message        string
	Level          string
	HTTPStatus     int
	ParsedFields   map[string]any
}

// ParseLine builds an Entry from a Docker log line ("<timestamp> <message>"),
// or returns false when the line is known noise.
func ParseLine(line string, base Entry, now func() time.Time) (Entry, bool) {
	if ShouldFilter(line) {
		return Entry{}, false
	}
	timestamp, message := ExtractTimestampAndMessage(line, now)
	message = StripANSI(message)
	level, status, fields := ParseMessage(message)

	entry := base
	entry.Timestamp = timestamp
	entry.Message = message
	entry.Level = level
	entry.HTTPStatus = status
	entry.ParsedFields = fields
	return entry, true
}

// Frame is one chunk of Docker's multiplexed stdout/stderr stream.
type Frame struct {
	Stream  byte // 1 stdout, 2 stderr
	Payload []byte
}

// SplitFrames decodes Docker's stream format (8-byte header: stream type,
// three zero bytes, big-endian payload size). It returns the complete frames
// and the offset where decoding stopped: a trailing partial frame, or data
// that is not multiplexed (a container with a TTY), is left to the caller.
func SplitFrames(raw []byte, stopOnEmpty bool) ([]Frame, int) {
	var frames []Frame
	offset := 0
	for offset+8 <= len(raw) {
		header := raw[offset : offset+8]
		size := int(uint32(header[4])<<24 | uint32(header[5])<<16 | uint32(header[6])<<8 | uint32(header[7]))
		if (stopOnEmpty && size == 0) || offset+8+size > len(raw) {
			break
		}
		frames = append(frames, Frame{Stream: header[0], Payload: raw[offset+8 : offset+8+size]})
		offset += 8 + size
	}
	return frames, offset
}

// ToText decodes bytes as UTF-8, replacing invalid sequences.
func ToText(b []byte) string {
	return string(bytes.ToValidUTF8(b, []byte("\uFFFD")))
}
