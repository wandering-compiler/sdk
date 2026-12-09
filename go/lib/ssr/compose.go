package ssr

import (
	"bytes"
	"errors"
	"regexp"
)

// The markers a scaffolded index.html carries where the render's head and
// body go.
const (
	HeadMarker = "<!--w17-ssr-head-->"
	BodyMarker = "<!--w17-ssr-body-->"
)

// NoIndexMeta is added to the head of a page a crawler must not index.
const NoIndexMeta = `<meta name="robots" content="noindex">`

var (
	headClose  = regexp.MustCompile(`(?i)</head\s*>`)
	shellTitle = regexp.MustCompile(`(?is)<title[\s>].*?</title\s*>`)
	headTitle  = regexp.MustCompile(`(?i)<title[\s>]`)
	// divTag is an opening <div> tag; mountID is an id attribute of value
	// exactly root or app (quoted or not) in its attributes.
	divTag  = regexp.MustCompile(`(?i)<div(?:\s[^>]*)?>`)
	mountID = regexp.MustCompile(`(?:^|\s)(?i:id)\s*=\s*(?:"(?:root|app)"|'(?:root|app)'|(?:root|app)(?:\s|/|$))`)
)

// errNoPlace: the shell has no place for the body (no marker, no root or app
// div) or for the head (no marker, no </head>).
var errNoPlace = errors.New("ssr: the index.html has no place for the render (add <!--w17-ssr-head--> and <!--w17-ssr-body-->, or a </head> and a <div id=\"root\"> or <div id=\"app\">)")

// mountEnd is the end of the first <div id="root"> or <div id="app"> tag,
// -1 when there is none.
func mountEnd(shell []byte) int {
	for _, loc := range divTag.FindAllIndex(shell, -1) {
		attrs := shell[loc[0]+len("<div") : loc[1]-1]
		if mountID.Match(attrs) {
			return loc[1]
		}
	}
	return -1
}

// splice is one replacement of shell[at:end] by text.
type splice struct {
	at, end int
	text    string
}

// Compose puts head and body into the shell (index.html). The head goes at
// HeadMarker, else before </head>; when the head has a <title>, the shell's
// own <title> is dropped wherever it is in the shell's head; the body at
// BodyMarker, else inside <div id="root"> or <div id="app">. Both places
// are found in the shell itself, so nothing the head carries can receive the
// body. A tag inside a comment or a script, style, template, noscript or
// textarea is not markup, for the shell and the head alike (opaque). An
// empty body places none (a preview's head-only page).
func Compose(shell []byte, head, body string, noindex bool) ([]byte, error) {
	if noindex {
		head = NoIndexMeta + head
	}
	view := opaque(shell)
	var edits []splice
	headAt := -1
	if head != "" {
		if i := bytes.Index(shell, []byte(HeadMarker)); i >= 0 {
			headAt = i
			edits = append(edits, splice{i, i + len(HeadMarker), head})
		} else if loc := headClose.FindIndex(view); loc != nil {
			headAt = loc[0]
			edits = append(edits, splice{loc[0], loc[0], head})
		} else {
			return nil, errNoPlace
		}
	}
	if body != "" {
		if i := bytes.Index(shell, []byte(BodyMarker)); i >= 0 {
			edits = append(edits, splice{i, i + len(BodyMarker), body})
		} else if i := mountEnd(view); i >= 0 {
			edits = append(edits, splice{i, i, body})
		} else {
			return nil, errNoPlace
		}
	}
	if len(edits) == 2 && edits[1].at < edits[0].at {
		edits[0], edits[1] = edits[1], edits[0]
	}
	if len(edits) == 2 && edits[0].end > edits[1].at {
		return nil, errNoPlace
	}
	if headAt >= 0 && headTitle.Match(opaque([]byte(head))) {
		edits = dropShellTitles(view, headAt, edits)
	}
	out := make([]byte, 0, len(shell)+len(head)+len(body))
	prev := 0
	for _, e := range edits {
		out = append(out, shell[prev:e.at]...)
		out = append(out, e.text...)
		prev = e.end
	}
	return append(out, shell[prev:]...), nil
}

// opaqueOpen is the start tag of an element whose content is not the
// page's markup (raw text, a template's inert fragment, what a scripting
// browser ignores); a <title>'s content is text too, kept as it is.
var opaqueOpen = regexp.MustCompile(`(?i)^<(script|style|template|noscript|textarea|title)[\s/>]`)

// opaque is html with every comment and the whole of every opaqueOpen
// element but <title> blanked (each byte a space), so a pattern finds the
// page's own tags only and every offset stays the shell's. A comment or an
// element left open blanks to the end. html itself when there is nothing
// to blank.
func opaque(html []byte) []byte {
	var out []byte
	blank := func(from, to int) {
		if out == nil {
			out = bytes.Clone(html)
		}
		for k := from; k < to; k++ {
			out[k] = ' '
		}
	}
	for i := 0; i < len(html); {
		j := bytes.IndexByte(html[i:], '<')
		if j < 0 {
			break
		}
		i += j
		if bytes.HasPrefix(html[i:], []byte("<!--")) {
			end := len(html)
			if k := bytes.Index(html[i+4:], []byte("-->")); k >= 0 {
				end = i + 4 + k + 3
			}
			blank(i, end)
			i = end
			continue
		}
		m := opaqueOpen.FindSubmatchIndex(html[i:min(len(html), i+16)])
		if m == nil {
			i++
			continue
		}
		name := html[i+m[2] : i+m[3]]
		end := len(html)
		if k := indexCloseTag(html[i+m[1]:], name); k >= 0 {
			end = i + m[1] + k
		}
		if !bytes.EqualFold(name, []byte("title")) {
			blank(i, end)
		}
		i = end
	}
	if out == nil {
		return html
	}
	return out
}

// indexCloseTag is the end of the first </name …> in b (ASCII case
// insensitive), -1 when there is none.
func indexCloseTag(b, name []byte) int {
	for i := 0; ; {
		k := bytes.Index(b[i:], []byte("</"))
		if k < 0 {
			return -1
		}
		i += k
		rest := b[i+2:]
		if len(rest) > len(name) && bytes.EqualFold(rest[:len(name)], name) {
			switch c := rest[len(name)]; c {
			case '>', ' ', '\t', '\n', '\r', '\f', '/':
				if e := bytes.IndexByte(rest[len(name):], '>'); e >= 0 {
					return i + 2 + len(name) + e + 1
				}
				return len(b)
			}
		}
		i += 2
	}
}

// dropShellTitles adds to edits (sorted, apart) the removal of every
// <title> of the shell's head — before the place the head goes or after it,
// up to </head> — so a page carries the render's title alone. A <title>
// past </head> (an SVG's in the body) stays, as does one an edit overlaps.
// shell is the opaque view: a <title> inside a comment or a script is no
// title.
func dropShellTitles(shell []byte, headAt int, edits []splice) []splice {
	limit := headAt
	if loc := headClose.FindIndex(shell[headAt:]); loc != nil {
		limit = headAt + loc[0]
	}
	var out []splice
	i := 0
	for _, t := range shellTitle.FindAllIndex(shell[:limit], -1) {
		for i < len(edits) && edits[i].end <= t[0] {
			out = append(out, edits[i])
			i++
		}
		if i < len(edits) && edits[i].at < t[1] {
			continue // an edit inside the title: leave it
		}
		out = append(out, splice{t[0], t[1], ""})
	}
	return append(out, edits[i:]...)
}

// CheckShell reports whether a shell has places for both head and body: the
// boot warns when it does not (bots then get the shell).
func CheckShell(shell []byte) error {
	_, err := Compose(shell, "<!---->", "<!---->", false)
	return err
}
