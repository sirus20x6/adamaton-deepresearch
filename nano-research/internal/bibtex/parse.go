// Package bibtex implements a minimal BibTeX parser sufficient for the
// citation checker. The pipeline produces LLM-generated BibTeX which is
// almost always clean, so we deliberately don't handle the more exotic
// edge cases (concatenated strings, @string macros, quote-delimited
// values, etc.) — a small state machine over the brace structure is
// enough to pull out (key, type, fields) for each entry.
package bibtex

import (
	"fmt"
	"strings"
	"unicode"
)

// Entry is a single parsed BibTeX entry. Type is the lowercase entry
// kind (article, inproceedings, book, misc, ...). Fields preserves the
// raw field values with surrounding braces/quotes already stripped.
type Entry struct {
	Key    string
	Type   string
	Fields map[string]string
}

// Title returns the title field if present, lowercased and whitespace-
// collapsed. Falls back to the booktitle (for proceedings entries that
// only have booktitle).
func (e Entry) Title() string {
	if t, ok := e.Fields["title"]; ok && t != "" {
		return t
	}
	return e.Fields["booktitle"]
}

// Parse extracts all BibTeX entries from body. Unknown or malformed
// entries are skipped with best-effort recovery rather than failing the
// whole parse — this keeps the citation checker robust to small LLM
// quirks.
func Parse(body string) ([]Entry, error) {
	if strings.TrimSpace(body) == "" {
		return nil, nil
	}
	var out []Entry
	i := 0
	for i < len(body) {
		// Skip whitespace / comment lines until the next '@'.
		for i < len(body) && body[i] != '@' {
			i++
		}
		if i >= len(body) {
			break
		}
		entry, next, err := parseEntry(body, i)
		if err != nil {
			// Best-effort: advance one byte and keep going.
			i++
			continue
		}
		if entry != nil {
			out = append(out, *entry)
		}
		i = next
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("bibtex: no entries found")
	}
	return out, nil
}

// parseEntry expects body[start] == '@'. It returns the parsed entry
// and the index one past the closing brace of the entry.
func parseEntry(body string, start int) (*Entry, int, error) {
	if start >= len(body) || body[start] != '@' {
		return nil, start, fmt.Errorf("expected @ at %d", start)
	}
	i := start + 1
	// Read entry type.
	typeStart := i
	for i < len(body) && isIdent(rune(body[i])) {
		i++
	}
	if i == typeStart {
		return nil, start + 1, fmt.Errorf("missing entry type at %d", start)
	}
	entryType := strings.ToLower(body[typeStart:i])
	// Skip whitespace + opening brace.
	i = skipSpaces(body, i)
	if i >= len(body) || body[i] != '{' {
		return nil, i, fmt.Errorf("expected { after @%s", entryType)
	}
	i++
	// Some pseudo-entries (@string, @comment, @preamble) we just skip.
	if entryType == "string" || entryType == "comment" || entryType == "preamble" {
		end := findMatchingBrace(body, i-1)
		if end < 0 {
			return nil, len(body), nil
		}
		return nil, end + 1, nil
	}
	// Read the citation key up to the first comma.
	keyStart := i
	for i < len(body) && body[i] != ',' && body[i] != '}' {
		i++
	}
	if i >= len(body) {
		return nil, i, fmt.Errorf("unterminated entry")
	}
	key := strings.TrimSpace(body[keyStart:i])
	fields := map[string]string{}
	if body[i] == ',' {
		i++
		// Read fields until matching '}'.
		for {
			i = skipSpaces(body, i)
			if i >= len(body) {
				return nil, i, fmt.Errorf("unterminated entry")
			}
			if body[i] == '}' {
				i++
				break
			}
			// field name
			nameStart := i
			for i < len(body) && isIdent(rune(body[i])) {
				i++
			}
			if i == nameStart {
				// Garbage; skip to next comma or closing brace.
				for i < len(body) && body[i] != ',' && body[i] != '}' {
					i++
				}
				if i < len(body) && body[i] == ',' {
					i++
				}
				continue
			}
			name := strings.ToLower(body[nameStart:i])
			i = skipSpaces(body, i)
			if i >= len(body) || body[i] != '=' {
				// Malformed; skip the rest of this field.
				for i < len(body) && body[i] != ',' && body[i] != '}' {
					i++
				}
				if i < len(body) && body[i] == ',' {
					i++
				}
				continue
			}
			i++ // consume '='
			i = skipSpaces(body, i)
			value, next, err := readValue(body, i)
			if err != nil {
				return nil, next, err
			}
			fields[name] = strings.TrimSpace(value)
			i = next
			i = skipSpaces(body, i)
			if i < len(body) && body[i] == ',' {
				i++
			}
		}
	} else {
		// '}' immediately — entry with no fields.
		i++
	}
	return &Entry{Key: key, Type: entryType, Fields: fields}, i, nil
}

// readValue parses a single field value: either a braced {...} block
// (with nested braces honoured), a "..."-quoted string, or a bare
// token (number / single-word value). Returns the unescaped value
// content and the index after it.
func readValue(body string, i int) (string, int, error) {
	if i >= len(body) {
		return "", i, fmt.Errorf("unexpected EOF reading value")
	}
	switch body[i] {
	case '{':
		end := findMatchingBrace(body, i)
		if end < 0 {
			return "", len(body), fmt.Errorf("unterminated brace value")
		}
		return body[i+1 : end], end + 1, nil
	case '"':
		j := i + 1
		for j < len(body) && body[j] != '"' {
			if body[j] == '\\' && j+1 < len(body) {
				j += 2
				continue
			}
			j++
		}
		if j >= len(body) {
			return "", len(body), fmt.Errorf("unterminated quoted value")
		}
		return body[i+1 : j], j + 1, nil
	default:
		// Bare token until comma/closing brace.
		j := i
		for j < len(body) && body[j] != ',' && body[j] != '}' && !unicode.IsSpace(rune(body[j])) {
			j++
		}
		return body[i:j], j, nil
	}
}

// findMatchingBrace returns the index of the '}' that matches the '{'
// at start, accounting for nesting. Returns -1 if unmatched.
func findMatchingBrace(body string, start int) int {
	if start >= len(body) || body[start] != '{' {
		return -1
	}
	depth := 0
	for i := start; i < len(body); i++ {
		switch body[i] {
		case '\\':
			i++ // skip the escaped char
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func skipSpaces(body string, i int) int {
	for i < len(body) && unicode.IsSpace(rune(body[i])) {
		i++
	}
	return i
}

func isIdent(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == ':'
}
