package nodeconfig

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"slices"
	"strings"

	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// carried is manifest as a node configuration carries it: stripped when every document Talos applies decodes to the
// same value stripped, and whole otherwise, since a comment costs a node only bytes.
func carried(manifest string, strip func(string) string) string {
	stripped := strip(manifest)
	want, err := applied(manifest)
	if err != nil {
		return manifest
	}
	got, err := applied(stripped)
	if err != nil || !slices.EqualFunc(want, got, bytes.Equal) {
		return manifest
	}
	return stripped
}

// applied is each document of manifest Talos applies, as JSON, read the way Talos v1.14.4's SetYAML reads it.
func applied(manifest string) ([][]byte, error) {
	reader := k8syaml.NewYAMLReader(bufio.NewReader(strings.NewReader(manifest)))
	var docs [][]byte
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return docs, nil
		}
		if err != nil {
			return nil, err
		}
		if doc = bytes.TrimSpace(doc); len(doc) == 0 {
			continue
		}
		data, err := k8syaml.ToJSON(doc)
		if err != nil {
			return nil, err
		}
		if string(data) != "null" && string(data) != "{}" {
			docs = append(docs, data)
		}
	}
}

// withoutComments is manifest without its YAML comments, every other byte as it was. A document whose block scalar a
// dropped comment kept whole ends with the document end marker instead, since Talos trims each document before it
// decodes it.
func withoutComments(manifest string) string {
	var out strings.Builder
	s := commentScanner{prev: -1}
	for line := range strings.Lines(manifest) {
		s.line(&out, line)
	}
	s.end(&out)
	return out.String()
}

type commentScanner struct {
	quote   byte // the quote an unclosed quoted scalar opened, or 0
	flow    int  // how many flow collections are open
	plain   bool // whether the last line kept ended inside a plain scalar
	prev    int  // the indentation the next line exceeds when it holds a block scalar's header alone or plain text
	block   bool // whether the lines that follow may belong to a block scalar
	parent  int  // the indentation a block scalar's lines exceed
	content int  // the indentation of a block scalar's lines, or -1 until its first line that is not blank
	keep    bool // whether that block scalar keeps its trailing line breaks
	inBlock bool // whether the last line kept that is not blank belongs to a block scalar or opens one
	dropped bool // whether a comment line was dropped after that line
}

func (s *commentScanner) line(out *strings.Builder, line string) {
	body := strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	text := strings.TrimLeft(body, " ")
	indent := len(body) - len(text)
	marker := isMarker(body)
	if s.block && !marker && text != "" && s.content < 0 && indent > s.parent {
		s.content = indent
	}
	if s.block && !marker && (text == "" || s.content >= 0 && indent >= s.content) {
		out.WriteString(line)
		if text != "" {
			s.inBlock, s.dropped = true, false
		}
		return
	}
	s.block = false
	if s.quote == 0 {
		switch {
		case text == "":
			// A blank line after a comment that ended a kept block scalar is no part of its value.
			if !s.inBlock || !s.dropped || !s.keep {
				out.WriteString(line)
			}
			return
		case text[0] == '#':
			s.dropped, s.plain = true, false
			return
		case marker && strings.HasPrefix(body, "---"):
			s.end(out)
		}
	}
	var cut int
	switch {
	case s.plain && s.quote == 0 && s.flow == 0 && indent > s.prev:
		cut = commentAt(body, indent)
		s.plain = cut == len(body)
	case marker:
		cut = s.scan(body, 3, -1)
	default:
		cut = s.scan(body, indent, indent)
	}
	if cut < len(body) {
		line = strings.TrimRight(body[:cut], " \t") + line[len(body):]
	}
	out.WriteString(line)
	s.inBlock, s.dropped = s.block, false
}

// end closes a document, with the end marker where a dropped comment kept its last block scalar whole.
func (s *commentScanner) end(out *strings.Builder) {
	if s.inBlock && s.dropped {
		out.WriteString("...\n")
	}
	*s = commentScanner{prev: -1}
}

// scan reads body from from on, parent being the indentation of the line's first node, and returns where a comment
// begins, or len(body).
func (s *commentScanner) scan(body string, from, parent int) int {
	token := s.quote == 0 // whether the next character starts a token
	set := false          // whether a node on this line set parent
	value := false        // whether a mapping's value indicator came before the next token
	props := -1           // where the next node's tag or anchor began
	closed := -1          // where a ':' may follow a quoted scalar or a flow collection with no space between
	owner := parent       // the indentation a plain scalar's next lines exceed
	s.plain = false
	start := func(i int) {
		if s.flow == 0 && !value {
			parent, set = i, true
			if props >= 0 {
				parent = props
			}
		}
		props = -1
	}
	for i := from; i < len(body); i++ {
		c := body[i]
		switch {
		case s.quote == '"':
			if c == '\\' {
				i++
			} else if c == '"' {
				s.quote, closed = 0, i+1
			}
		case s.quote == '\'':
			if c == '\'' && i+1 < len(body) && body[i+1] == '\'' {
				i++
			} else if c == '\'' {
				s.quote, closed = 0, i+1
			}
		case c == '#' && (i == 0 || body[i-1] == ' ' || body[i-1] == '\t'):
			s.prev, s.plain = parent, false
			return i
		case c == ' ' || c == '\t':
		case token && (c == '|' || c == '>'):
			indicators := body[i+1:]
			rest := strings.TrimLeft(indicators, "+-123456789")
			trimmed := strings.TrimLeft(rest, " \t")
			if trimmed == "" || trimmed[0] == '#' && len(trimmed) < len(rest) {
				if !set {
					parent = s.prev
				}
				s.open(parent, indicators[:len(indicators)-len(rest)])
				return len(body) - len(trimmed)
			}
			token = false
		case token && (c == '"' || c == '\''):
			start(i)
			s.quote, token = c, false
		case token && (c == '[' || c == '{'):
			s.flow++
		case token && (c == '-' || c == '?' || c == ':' && !set) && separated(body, i+1):
			if s.flow == 0 {
				parent, set, value = i, true, false
			}
		case token && (c == '&' || c == '!'):
			if props < 0 {
				props = i
			}
			for i+1 < len(body) && body[i+1] != ' ' && body[i+1] != '\t' {
				i++
			}
		case s.flow > 0 && (c == ']' || c == '}'):
			s.flow--
			token, closed = false, i+1
		case s.flow > 0 && c == ',':
			token = true
		case token:
			owner = parent
			start(i)
			token, s.plain = false, s.flow == 0
		case c == ':' && (separated(body, i+1) || i == closed || s.flow > 0 && strings.IndexByte(",]}", body[i+1]) >= 0):
			token, value, s.plain = true, s.flow == 0, false
		}
	}
	s.prev = parent
	if s.plain {
		s.prev = owner
	}
	return len(body)
}

// open starts a block scalar whose lines exceed parent, under the indicators that follow its '|' or '>'.
func (s *commentScanner) open(parent int, indicators string) {
	s.block, s.parent, s.content, s.keep = true, parent, -1, strings.Contains(indicators, "+")
	if digits := strings.Trim(indicators, "+-"); digits != "" {
		s.content = parent + int(digits[0]-'0')
	}
}

// commentAt is where a comment begins in body after from, or len(body).
func commentAt(body string, from int) int {
	for i := from + 1; i < len(body); i++ {
		if body[i] == '#' && (body[i-1] == ' ' || body[i-1] == '\t') {
			return i
		}
	}
	return len(body)
}

// separated reports whether body ends at i or holds a space or tab there, which ends an indicator.
func separated(body string, i int) bool {
	return i == len(body) || body[i] == ' ' || body[i] == '\t'
}

// isMarker reports whether line opens with a document's start or end marker.
func isMarker(line string) bool {
	return (strings.HasPrefix(line, "---") || strings.HasPrefix(line, "...")) && separated(line, 3)
}
