package restgw

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
)

const (
	pngHead  = "\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"
	htmlDoc  = "<!doctype html><html><body><script>alert(document.domain)</script></body></html>"
	elfHead  = "\x7fELF\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00"
	peHead   = "MZ\x90\x00\x03\x00\x00\x00\x04\x00\x00\x00\xff\xff\x00\x00"
	zipHead  = "PK\x03\x04\x14\x00\x00\x00\x08\x00"
	pdfHead  = "%PDF-1.7\n%\xe2\xe3\xcf\xd3\n"
	webpHead = "RIFF\x24\x00\x00\x00WEBPVP8 "
)

// v7Tar is a header of the tar format before ustar: no magic, a checksum.
func v7Tar() string {
	h := make([]byte, 512)
	copy(h, "file.txt")
	copy(h[148:], "        ")
	sum := 0
	for _, b := range h {
		sum += int(b)
	}
	copy(h[148:], fmt.Sprintf("%06o\x00 ", sum))
	return string(h)
}

func tarHead() string {
	b := make([]byte, 512)
	copy(b, "file.txt")
	copy(b[257:], "ustar\x0000")
	return string(b)
}

// The content must be the type its admitted extension names: a disguised
// document, script or executable is refused at upload, whatever it is called.
func TestCheckUploadContent(t *testing.T) {
	for _, tc := range []struct {
		ext, head string
		ok        bool
	}{
		{"png", pngHead, true},
		{"png", htmlDoc, false},
		{"png", "GIF89a\x01\x00", false},
		{"jpg", "\xff\xd8\xff\xe0\x00\x10JFIF", true},
		{"jpeg", pngHead, false},
		{"gif", "GIF89a\x01\x00\x01\x00", true},
		{"webp", webpHead, true},
		{"webp", "XXXX\x24\x00\x00\x00WEBPVP8 ", false}, // WEBP without RIFF
		{"pdf", pdfHead, true},
		{"pdf", "w17pt test file\n", false},
		{"pdf", htmlDoc, false},
		{"docx", zipHead, true},
		{"xlsx", pdfHead, false},
		{"tar", tarHead(), true},
		{"tar", strings.Repeat("a", 600), false},
		{"mp4", "\x00\x00\x00\x18ftypmp42", true},
		{"wav", "RIFF\x24\x00\x00\x00WAVEfmt ", true},
		{"png", "", false}, // an empty file is no PNG

		{"txt", "hello, world\n", true},
		{"txt", "", true},
		{"txt", "MZ Corp,Prague\n", true}, // printable signatures are ordinary text
		{"csv", "name;city\nŽofie;Plzeň\n", true},
		{"csv", "\xff\xfen\x00a\x00m\x00e\x00", true}, // UTF-16 LE with BOM
		{"txt", htmlDoc, false},
		{"csv", "<html><script>x</script></html>", false},
		{"json", "{\"a\":1}", true},
		{"txt", elfHead, false},
		{"txt", pngHead, false},
		{"txt", "abc\x00def", false},
		{"csv", "jm\xe9no;m\xecsto\n\x8eofie;Plze\xf2\n", true}, // windows-1250, as Excel saves it
		{"txt", "a\x01\x02\xff\xfe", false},
		{"json", "{\"a\":\"\xe9\"}", false},                // JSON is UTF-8
		{"docx", "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", true}, // password-protected
		{"docx", elfHead, false},
		{"pdf", "\r\n\x00junk%PDF-1.4\n", true},
		{"pdf", "<!DOCTYPE html><html>%PDF-1.4", false},
		{"pdf", "MZ\x90\x00%PDF-1.4", false},
		{"tar", v7Tar(), true},
		{"mp3", "\xff\xfa\x90\x64", true},
		{"mp3", "\xff\xf1\x50\x80", false}, // AAC
		{"mp3", elfHead, false},
		{"sh", "#!/bin/sh\necho\n", true}, // a field that admits scripts takes one
		{"py", "#!/usr/bin/env python3\n", true},
		{"py", elfHead, false},
		{"xml", "<?xml version=\"1.0\"?><a/>", true},
		{"svg", "<svg xmlns=\"http://www.w3.org/2000/svg\"/>", true},
		{"html", htmlDoc, true}, // markup is what an html field is for
		{"svg", pngHead, false},

		{"stl", "solid cube\n", true}, // unknown to the table: admitted
		{"dwg", "AC1032\x00\x00", true},
		{"stl", elfHead, false}, // …unless it is an executable
		{"dat", peHead, false},
		{"dat", "#!/bin/sh\nrm -rf /\n", false},
		{"exe", peHead, true}, // a field that admits programs takes one
		{"exe", elfHead, false},
	} {
		err := checkUploadContent(tc.ext, []byte(tc.head), false)
		if (err == nil) != tc.ok {
			t.Errorf("checkUploadContent(%q, %q) = %v, want ok=%t", tc.ext, tc.head, err, tc.ok)
		}
		if err != nil && (!errors.Is(err, ErrUploadContentMismatch) || !errors.Is(err, ErrUploadBadExt)) {
			t.Errorf("checkUploadContent(%q) = %v, want ErrUploadContentMismatch wrapping ErrUploadBadExt", tc.ext, err)
		}
	}
}

// A multi-byte rune the window cuts in half is still text.
func TestCheckUploadContent_ARuneCutByTheWindowIsText(t *testing.T) {
	head := []byte(strings.Repeat("a", sniffLen-1) + "ž")[:sniffLen]
	if err := checkUploadContent("json", head, true); err != nil {
		t.Fatalf("a cut rune at the window's end: %v", err)
	}
	if err := checkUploadContent("json", head, false); err == nil {
		t.Fatalf("a file that ENDS in half a rune was taken for text")
	}
}

// The wildcard declares no type, so nothing is sniffed; otherwise the bytes
// are read in place (ReadAt), which leaves the stream to storage at 0.
func TestSniffUpload(t *testing.T) {
	if err := sniffUpload(bytes.NewReader([]byte(htmlDoc)), "png", []string{"*"}); err != nil {
		t.Fatalf("a * field was sniffed: %v", err)
	}
	if err := sniffUpload(bytes.NewReader([]byte(htmlDoc)), "png", []string{"png"}); !errors.Is(err, ErrUploadContentMismatch) {
		t.Fatalf("HTML named .png: %v, want ErrUploadContentMismatch", err)
	}
	big := pngHead + strings.Repeat("\x00", 4096)
	r := bytes.NewReader([]byte(big))
	if err := sniffUpload(r, "png", []string{"png"}); err != nil {
		t.Fatalf("a real PNG: %v", err)
	}
	if r.Len() != len(big) {
		t.Fatalf("sniffing moved the read position (%d bytes left of %d)", r.Len(), len(big))
	}
}
