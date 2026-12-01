package nodeconfig

import "strings"

// withoutComments is manifest without its YAML comments, every other byte as it was. A document whose block scalar a
// dropped comment kept whole ends with the document end marker instead, since Talos trims each document before it
// decodes it.
func withoutComments(manifest string) string {
	var out strings.Builder
	var s commentScanner
	for line := range strings.Lines(manifest) {
		s.line(&out, line)
	}
	s.end(&out)
	return out.String()
}

type commentScanner struct {
	quote   byte // the quote an unclosed quoted scalar opened, or 0
	flow    int  // how many flow collections are open
	block   bool // whether the lines that follow may belong to a block scalar
	parent  int  // the indentation a block scalar's lines exceed
	inBlock bool // whether the last line kept that is not blank belongs to a block scalar
	dropped bool // whether a comment line was dropped after that line
}

func (s *commentScanner) line(out *strings.Builder, line string) {
	body := strings.TrimRight(line, "\n")
	text := strings.TrimLeft(body, " ")
	indent := len(body) - len(text)
	marker := isMarker(body)
	if s.block && !marker && (text == "" || indent > s.parent) {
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
			out.WriteString(line)
			return
		case text[0] == '#':
			s.dropped = true
			return
		case marker && strings.HasPrefix(body, "---"):
			s.end(out)
		}
	}
	from, parent := indent, indent
	if marker {
		from, parent = 3, -1
	}
	cut, header, parent := s.scan(body, from, parent)
	if cut < len(body) {
		line = strings.TrimRight(body[:cut], " \t") + line[len(body):]
	}
	out.WriteString(line)
	s.inBlock, s.dropped = false, false
	s.block, s.parent = header, parent
}

// end closes a document, with the end marker where a dropped comment kept its last block scalar whole.
func (s *commentScanner) end(out *strings.Builder) {
	if s.inBlock && s.dropped {
		out.WriteString("...\n")
	}
	*s = commentScanner{}
}

// scan reads body from from on, parent being the indentation of the node a block scalar opened there belongs to. It
// returns where a comment begins, or len(body), whether the line opens a block scalar and that scalar's parent.
func (s *commentScanner) scan(body string, from, parent int) (cut int, header bool, blockParent int) {
	token := s.quote == 0
	for i := from; i < len(body); i++ {
		c := body[i]
		switch {
		case s.quote == '"':
			if c == '\\' {
				i++
			} else if c == '"' {
				s.quote = 0
			}
		case s.quote == '\'':
			if c == '\'' && i+1 < len(body) && body[i+1] == '\'' {
				i++
			} else if c == '\'' {
				s.quote = 0
			}
		case c == '#' && (i == 0 || body[i-1] == ' ' || body[i-1] == '\t'):
			return i, false, parent
		case c == ' ' || c == '\t':
		case token && (c == '|' || c == '>'):
			rest := strings.TrimLeft(body[i+1:], "+-123456789")
			trimmed := strings.TrimLeft(rest, " \t")
			if trimmed == "" || trimmed[0] == '#' && len(trimmed) < len(rest) {
				return len(body) - len(trimmed), true, parent
			}
			token = false
		case token && (c == '"' || c == '\''):
			s.quote, token = c, false
			if s.flow == 0 {
				parent = i
			}
		case token && (c == '[' || c == '{'):
			s.flow++
		case token && (c == '-' || c == '?' || c == ':') && separated(body, i+1):
			if c == '-' {
				parent = i
			}
		case token && (c == '&' || c == '!'):
			for i+1 < len(body) && body[i+1] != ' ' && body[i+1] != '\t' {
				i++
			}
		case s.flow > 0 && (c == ']' || c == '}'):
			s.flow--
			token = false
		case s.flow > 0 && c == ',':
			token = true
		case token:
			token = false
			if s.flow == 0 {
				parent = i
			}
		case c == ':' && (separated(body, i+1) || s.flow > 0 && strings.IndexByte(",]}", body[i+1]) >= 0):
			token = true
		}
	}
	return len(body), false, parent
}

// separated reports whether body ends at i or holds a space or tab there, which ends an indicator.
func separated(body string, i int) bool {
	return i == len(body) || body[i] == ' ' || body[i] == '\t'
}

// isMarker reports whether line opens with a document's start or end marker.
func isMarker(line string) bool {
	return (strings.HasPrefix(line, "---") || strings.HasPrefix(line, "...")) && separated(line, 3)
}
