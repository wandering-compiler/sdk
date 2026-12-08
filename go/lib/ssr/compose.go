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
	mountDiv   = regexp.MustCompile(`(?i)<div\s+id\s*=\s*["']?(root|app)["']?[^>]*>`)
)

// errNoPlace: the shell has no place for the body (no marker, no root or app
// div) or for the head (no marker, no </head>).
var errNoPlace = errors.New("ssr: the index.html has no place for the render (add <!--w17-ssr-head--> and <!--w17-ssr-body-->, or a </head> and a <div id=\"root\"> or <div id=\"app\">)")

// Compose puts head and body into the shell (index.html). The head goes at
// HeadMarker, else before </head> (dropping the shell's own <title> when the
// head has one); the body at BodyMarker, else inside <div id="root"> or
// <div id="app">. An empty body places none (a preview's head-only page).
func Compose(shell []byte, head, body string, noindex bool) ([]byte, error) {
	if noindex {
		head = NoIndexMeta + head
	}
	out := shell
	if head != "" {
		switch {
		case bytes.Contains(out, []byte(HeadMarker)):
			before, after, _ := bytes.Cut(out, []byte(HeadMarker))
			if headTitle.MatchString(head) {
				before = shellTitle.ReplaceAll(before, nil)
			}
			n := make([]byte, 0, len(out)+len(head))
			n = append(n, before...)
			n = append(n, head...)
			n = append(n, after...)
			out = n
		default:
			loc := headClose.FindIndex(out)
			if loc == nil {
				return nil, errNoPlace
			}
			before := out[:loc[0]]
			if headTitle.MatchString(head) {
				before = shellTitle.ReplaceAll(before, nil)
			}
			n := make([]byte, 0, len(out)+len(head))
			n = append(n, before...)
			n = append(n, head...)
			n = append(n, out[loc[0]:]...)
			out = n
		}
	}
	if body == "" {
		return out, nil
	}
	if bytes.Contains(out, []byte(BodyMarker)) {
		return bytes.Replace(out, []byte(BodyMarker), []byte(body), 1), nil
	}
	loc := mountDiv.FindIndex(out)
	if loc == nil {
		return nil, errNoPlace
	}
	n := make([]byte, 0, len(out)+len(body))
	n = append(n, out[:loc[1]]...)
	n = append(n, body...)
	n = append(n, out[loc[1]:]...)
	return n, nil
}

// CheckShell reports whether a shell has places for both head and body: the
// boot warns when it does not (bots then get the shell).
func CheckShell(shell []byte) error {
	_, err := Compose(shell, "<!---->", "<!---->", false)
	return err
}
