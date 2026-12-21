package restgw

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"unicode/utf8"
)

// Upload content sniffing: the bytes of an upload must be what its
// extension — the one the field's allow-list admitted — says they are.
//
// The extension check alone trusted the client's filename: an HTML page, a
// script or an executable named `invoice.pdf` was stored as a PDF. The
// serving side never runs it (ServeDownload sets the type itself and sends
// nosniff), but every other reader of the bucket — a virus scanner keyed on
// the extension, a thumbnailer, a back-office user who opens the file, a
// later migration that trusts the name — inherits a file that lies. So the
// content is checked at the door, against the same allow-list:
//
//   - an extension with a known signature (png, jpg, pdf, zip, docx, mp4, …)
//     must start with one of that format's signatures;
//   - a text extension (txt, csv, json, md, xml, svg, …) must be text: no NUL
//     byte and valid UTF-8 in the sniffed window (a UTF-16 byte-order mark is
//     text too), no known binary signature, and — for a text type that is
//     not markup — no HTML document;
//   - an extension the table does not know is admitted unless its content is
//     an executable (PE, ELF, Mach-O) or a script with a `#!` line, which no
//     unknown document format starts with;
//   - the `*` wildcard declares no type, so nothing is checked.
//
// The sniffed window is the first sniffLen bytes: every signature in the
// table is inside it (tar's sits at offset 257).

// sniffLen is how much of an upload is read to judge it.
const sniffLen = 512

// ErrUploadContentMismatch surfaces when an upload's bytes are not the type
// its (admitted) extension names. It wraps ErrUploadBadExt, so it is answered
// like an extension the field does not take: 400 with the "this type of file
// is not accepted" sentence.
var ErrUploadContentMismatch = fmt.Errorf("%w: content does not match the extension", ErrUploadBadExt)

// signature is one magic-number check: the bytes at an offset.
type signature struct {
	off   int
	magic string
}

func sig(magic string) signature            { return signature{0, magic} }
func sigAt(off int, magic string) signature { return signature{off, magic} }

var (
	sigZip  = []signature{sig("PK\x03\x04"), sig("PK\x05\x06"), sig("PK\x07\x08")}
	sigOLE  = []signature{sig("\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1")}
	sigJPEG = []signature{sig("\xff\xd8\xff")}
	sigTIFF = []signature{sig("II*\x00"), sig("MM\x00*")}
	sigISO  = []signature{sigAt(4, "ftyp")}
	sigMOV  = []signature{sigAt(4, "ftyp"), sigAt(4, "moov"), sigAt(4, "mdat"), sigAt(4, "wide"), sigAt(4, "free"), sigAt(4, "skip"), sigAt(4, "pnot")}
	sigMKV  = []signature{sig("\x1a\x45\xdf\xa3")}
	sigOgg  = []signature{sig("OggS")}
	sigGzip = []signature{sig("\x1f\x8b")}
)

// binarySignatures maps a lower-case extension to the signatures its content
// may start with.
var binarySignatures = map[string][]signature{
	"png":  {sig("\x89PNG\r\n\x1a\n")},
	"apng": {sig("\x89PNG\r\n\x1a\n")},
	"jpg":  sigJPEG, "jpeg": sigJPEG, "jpe": sigJPEG, "jfif": sigJPEG,
	"gif":  {sig("GIF87a"), sig("GIF89a")},
	"webp": {sigAt(8, "WEBP")}, // RIFF....WEBP, RIFF checked with it below
	"bmp":  {sig("BM")},
	"ico":  {sig("\x00\x00\x01\x00")},
	"cur":  {sig("\x00\x00\x02\x00")},
	"tif":  sigTIFF, "tiff": sigTIFF,
	"avif": sigISO, "heic": sigISO, "heif": sigISO,
	"psd": {sig("8BPS")},
	"pdf": {sig("%PDF-")},
	"zip": sigZip, "docx": sigZip, "xlsx": sigZip, "pptx": sigZip,
	"odt": sigZip, "ods": sigZip, "odp": sigZip, "epub": sigZip,
	"jar": sigZip, "apk": sigZip, "kmz": sigZip,
	"doc": sigOLE, "xls": sigOLE, "ppt": sigOLE, "msg": sigOLE,
	"rtf": {sig("{\\rtf")},
	"gz":  sigGzip, "tgz": sigGzip,
	"bz2": {sig("BZh")},
	"xz":  {sig("\xfd7zXZ\x00")},
	"zst": {sig("\x28\xb5\x2f\xfd")},
	"7z":  {sig("7z\xbc\xaf\x27\x1c")},
	"rar": {sig("Rar!\x1a\x07")},
	"tar": {sigAt(257, "ustar")},
	"mp4": sigISO, "m4a": sigISO, "m4v": sigISO, "3gp": sigISO, "3g2": sigISO,
	"mov":  sigMOV,
	"webm": sigMKV, "mkv": sigMKV, "mka": sigMKV,
	"ogg": sigOgg, "oga": sigOgg, "ogv": sigOgg, "opus": sigOgg,
	"flac": {sig("fLaC")},
	"wav":  {sigAt(8, "WAVE")}, // RIFF....WAVE
	"avi":  {sigAt(8, "AVI ")}, // RIFF....AVI
	"mp3":  {sig("ID3"), sig("\xff\xfb"), sig("\xff\xf3"), sig("\xff\xf2"), sig("\xff\xe3")},
	"aac":  {sig("\xff\xf1"), sig("\xff\xf9")},
	"mid":  {sig("MThd")}, "midi": {sig("MThd")},
	"woff":   {sig("wOFF")},
	"woff2":  {sig("wOF2")},
	"ttf":    {sig("\x00\x01\x00\x00"), sig("true")},
	"otf":    {sig("OTTO")},
	"wasm":   {sig("\x00asm")},
	"sqlite": {sig("SQLite format 3\x00")},
	"exe":    {sig("MZ")}, "dll": {sig("MZ")},
}

// riffExt are the extensions whose signature at offset 8 also needs the
// RIFF container tag at offset 0.
var riffExt = map[string]bool{"webp": true, "wav": true, "avi": true}

// textExt are the extensions whose content must be text. markup marks the
// ones that are markup themselves, where an HTML document is the content
// rather than a disguise.
var textExt = map[string]struct{ markup bool }{
	"txt": {}, "text": {}, "csv": {}, "tsv": {}, "md": {}, "markdown": {},
	"json": {}, "ndjson": {}, "jsonl": {}, "geojson": {},
	"yaml": {}, "yml": {}, "toml": {}, "ini": {}, "log": {},
	"ics": {}, "vcf": {}, "srt": {}, "vtt": {}, "po": {}, "tex": {},
	"xml": {markup: true}, "svg": {markup: true}, "html": {markup: true},
	"htm": {markup: true}, "xhtml": {markup: true}, "gpx": {markup: true},
	"kml": {markup: true}, "rss": {markup: true}, "atom": {markup: true},
}

// executableSignatures are what no unknown document format starts with: a
// program the host or a browser would run.
var executableSignatures = []signature{
	sig("MZ"),               // PE (Windows)
	sig("\x7fELF"),          // ELF
	sig("\xfe\xed\xfa\xce"), // Mach-O 32
	sig("\xfe\xed\xfa\xcf"), // Mach-O 64
	sig("\xce\xfa\xed\xfe"), // Mach-O 32, little-endian
	sig("\xcf\xfa\xed\xfe"), // Mach-O 64, little-endian
	sig("#!"),               // a script for an interpreter
}

func match(head []byte, s signature) bool {
	return s.off+len(s.magic) <= len(head) && string(head[s.off:s.off+len(s.magic)]) == s.magic
}

func matchAny(head []byte, sigs []signature) bool {
	for _, s := range sigs {
		if match(head, s) {
			return true
		}
	}
	return false
}

// knownBinary reports a head that starts with the signature of a binary
// format in the table: content a text extension must not carry. Only the
// signatures with a non-printable byte count — a printable one ("BM",
// "true", "%PDF-", "MZ") is also how ordinary text can start, and a real
// file of that format is refused by its other bytes (looksLikeText).
func knownBinary(head []byte) bool {
	for _, sigs := range binarySignatures {
		for _, s := range sigs {
			if printable(s.magic) {
				continue
			}
			if match(head, s) {
				return true
			}
		}
	}
	return false
}

func printable(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] >= 0x7f {
			return false
		}
	}
	return true
}

// looksLikeText reports a head that is text: a UTF-16 byte-order mark, or no
// NUL byte and valid UTF-8 (a rune cut by the window's end is allowed).
func looksLikeText(head []byte, truncated bool) bool {
	if bytes.HasPrefix(head, []byte("\xfe\xff")) || bytes.HasPrefix(head, []byte("\xff\xfe")) {
		return true
	}
	if bytes.IndexByte(head, 0) >= 0 {
		return false
	}
	if utf8.Valid(head) {
		return true
	}
	if !truncated {
		return false
	}
	// The window may end inside a multi-byte rune: drop up to three trailing
	// bytes of an incomplete one and try again.
	for cut := 1; cut <= 3 && cut < len(head); cut++ {
		if utf8.Valid(head[:len(head)-cut]) {
			return true
		}
	}
	return false
}

// checkUploadContent judges the first bytes of an upload against the
// extension the allow-list admitted. ext is lower-case without the dot;
// truncated says the file is longer than head.
func checkUploadContent(ext string, head []byte, truncated bool) error {
	if sigs, ok := binarySignatures[ext]; ok {
		if !matchAny(head, sigs) || (riffExt[ext] && !bytes.HasPrefix(head, []byte("RIFF"))) {
			return fmt.Errorf("%w: a %q file does not start with a %s signature", ErrUploadContentMismatch, ext, ext)
		}
		return nil
	}
	if t, ok := textExt[ext]; ok {
		if len(head) == 0 {
			return nil // an empty text file is text
		}
		if !looksLikeText(head, truncated) || knownBinary(head) {
			return fmt.Errorf("%w: a %q file is not text", ErrUploadContentMismatch, ext)
		}
		if !t.markup && isHTMLDocument(head) {
			return fmt.Errorf("%w: a %q file is an HTML document", ErrUploadContentMismatch, ext)
		}
		return nil
	}
	if matchAny(head, executableSignatures) {
		return fmt.Errorf("%w: a %q file is an executable", ErrUploadContentMismatch, ext)
	}
	return nil
}

// isHTMLDocument reports a head the browser's own sniffing algorithm
// (http.DetectContentType, the WHATWG rules) takes for HTML.
func isHTMLDocument(head []byte) bool {
	ct := http.DetectContentType(head)
	return len(ct) >= 9 && ct[:9] == "text/html"
}

// sniffUpload reads the first sniffLen bytes of an upload and checks them
// against its extension. It reads with ReadAt, so the file's position — where
// the stream to storage starts — does not move.
func sniffUpload(f io.ReaderAt, ext string, allowed []string) error {
	for _, e := range allowed {
		if e == "*" {
			return nil // the field declares no type
		}
	}
	// One byte past the window says whether the file goes on.
	buf := make([]byte, sniffLen+1)
	n, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("restgw: sniff upload: %w", err)
	}
	truncated := n > sniffLen
	if truncated {
		n = sniffLen
	}
	return checkUploadContent(ext, buf[:n], truncated)
}
