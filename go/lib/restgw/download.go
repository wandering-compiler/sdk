package restgw

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/imagevariant"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/secheaders"
)

// DownloadConfig drives one Slice C download endpoint. The
// gateway generator emits one DownloadConfig per
// DownloadEndpoint declared on the surface and hands it to
// [ServeDownload] from inside the per-endpoint handler closure.
//
// Fields[].BucketPath is the URL prefix segment between
// `<URLPrefix>/` and the per-object key — uniqueness across
// the slice is parser-enforced.
type DownloadConfig struct {
	// URLPrefix is the composed `<api.prefix><group.prefix><download.path>`
	// — the same value Method.HTTPPath uses for unary endpoints.
	// No trailing slash; the handler strips
	// `URLPrefix + "/"` from r.URL.Path before dispatch.
	URLPrefix string

	// Fields is the resolved set of UPLOADED_* fields the
	// endpoint serves. Each entry pairs a BucketPath prefix
	// with the kvfs.Driver that actually reads the bytes. The
	// constructor (NewDownloadConfig) sorts the slice by
	// descending BucketPath length so longest-prefix match is
	// a single forward scan at request time.
	Fields []DownloadField

	// CacheControl is the verbatim Cache-Control header value.
	// Empty = no header emitted.
	CacheControl string

	// AsAttachment switches Content-Disposition from `inline`
	// to `attachment; filename="<object_key>"`. False (default)
	// = inline.
	AsAttachment bool

	// DisableETag suppresses the ETag header. The default
	// behaviour emits `ETag: "<object_key>"` because object
	// keys are sha256 hex (Slice A) — strong-validator for free.
	DisableETag bool

	// DisableRange suppresses Range-request handling — the
	// handler clears r.Header[httpheader.Range] before delegating to
	// http.ServeContent so partial responses never go out.
	DisableRange bool
}

// DownloadField is one resolved UPLOADED_* field served by a
// download endpoint. The BucketPath is the URL prefix segment
// between the endpoint's URLPrefix and the object key.
type DownloadField struct {
	// BucketPath is the URL prefix segment for this field's
	// bucket. Always starts with `/`, no trailing slash.
	BucketPath string

	// Driver is the kvfs.Driver backing this bucket. Resolved
	// at gateway boot from the field's `(w17.field).upload.connection`.
	Driver kvfs.Driver

	// Variants are the field's declared image variants
	// (`(w17.field).upload.variants`): `?variant=<name>` serves one,
	// rendered on first request (or by the variant workers right after the
	// upload) and stored beside the original. Empty = originals only.
	Variants []imagevariant.Spec

	// Image marks an UPLOADED_IMAGE field: its originals are served with the
	// raster type their bytes are (see imageType) instead of
	// application/octet-stream, so a browser renders them inline. Anything
	// that is not one of those types still goes out as octet-stream.
	Image bool

	// Gated marks a bucket that holds a scoped model's files: an object is
	// served only when a record the caller may read references it (see
	// [ServeDownloadGated]). False = any caller the route admits is served.
	Gated bool

	// DataScope is the range the gate reads the referencing record in
	// (`x-w17-data-scope`: "owner", "org", "all"): the audience's default,
	// widened as far as a method of the audience that returns this
	// bucket's files widens (`(w17.widen_scope)`) — the rows those files'
	// URLs are shown on. "" = none (a gateway that is not an audience's:
	// storage applies every scope, as for its reads).
	DataScope string
}

// RecordGate answers whether a record the caller may read references the
// object stored under key — the storage tier's read of the models whose
// files share the bucket, through the caller's own data scopes
// (fileref.Readable over the gateway's storage connection). An error is a
// failure to ask, not a "no".
type RecordGate func(ctx context.Context, key string) (bool, error)

// ScopedRecordGate is a [RecordGate] that builds its call's outgoing
// metadata itself, once: it is handed the request's context as it is (not
// yet carrying the request's metadata — lib/reqmd) and the range of rows
// the bucket's field declares (dataScope, principal.DataScopeMetadataKey;
// "" for none), and stamps both with its own keys on one build
// ([NewOutgoingStamp]).
type ScopedRecordGate func(ctx context.Context, key, dataScope string) (bool, error)

// NewDownloadConfig sorts the field list by descending bucket-
// path length and returns the result. Use when assembling a
// DownloadConfig in generated code so the handler doesn't pay
// the sort cost per request.
func NewDownloadConfig(prefix string, fields []DownloadField, cacheControl string, asAttachment, disableETag, disableRange bool) DownloadConfig {
	cp := append([]DownloadField(nil), fields...)
	sort.Slice(cp, func(i, j int) bool {
		return len(cp[i].BucketPath) > len(cp[j].BucketPath)
	})
	return DownloadConfig{
		URLPrefix:    prefix,
		Fields:       cp,
		CacheControl: cacheControl,
		AsAttachment: asAttachment,
		DisableETag:  disableETag,
		DisableRange: disableRange,
	}
}

// ServeDownload is the handler body of a download route with no record
// gate: a public route (`exclude_auth`), or one whose buckets hold no
// scoped model's files. A [DownloadField.Gated] field is refused here (404),
// as it would be to a caller no record admits; an authenticated route over
// one calls [ServeDownloadGated].
//
// Path resolution:
//   - Strip cfg.URLPrefix + "/" from r.URL.Path.
//   - Longest-prefix match against cfg.Fields[].BucketPath
//     (with leading "/" trimmed since the URL already
//     contributes the slash). Miss = 404.
//   - Reconstruct storage key as `<bucket_path>/<remainder>` —
//     the same shape Slice A's BuildKey uses, so
//     driver.Stat / driver.OpenSeekable hit the same key the
//     upload handler wrote.
//   - 404 (not 403) when no field matches: leaking which
//     buckets exist gives an attacker a directory listing for
//     free.
func ServeDownload(w http.ResponseWriter, r *http.Request, cfg DownloadConfig) {
	ServeDownloadGated(w, r, cfg, nil)
}

// ServeDownloadGated is [ServeDownload] behind the record gate. The
// generator emits a per-endpoint closure that authenticates the caller,
// threads its data scopes onto a context bound to the storage tier, and
// passes gate: an object of a [DownloadField.Gated] field is served only
// when gate reports that a record the caller may read references its key.
// So a file follows the record it belongs to — whoever stored it (the
// caller, a staff member, a job, a business tier in any language) and
// whenever (an object stored before the gate existed is served to its
// record's readers like any other). A nil gate serves no gated object.
func ServeDownloadGated(w http.ResponseWriter, r *http.Request, cfg DownloadConfig, gate RecordGate) {
	serveDownload(w, r, cfg, gate, nil)
}

// ServeDownloadScoped is [ServeDownloadGated] with a gate that builds its
// call's metadata once ([ScopedRecordGate]): what the generated gateway
// mounts.
func ServeDownloadScoped(w http.ResponseWriter, r *http.Request, cfg DownloadConfig, gate ScopedRecordGate) {
	serveDownload(w, r, cfg, nil, gate)
}

func serveDownload(w http.ResponseWriter, r *http.Request, cfg DownloadConfig, gate RecordGate, scoped ScopedRecordGate) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header()[httpheader.Allow] = []string{"GET, HEAD"}
		writeRefusalStatus(r.Context(), w, http.StatusMethodNotAllowed, codes.Unimplemented, "")
		return
	}
	// Every refusal from this handler is the standard JSON error
	// envelope, the same shape a client parses from any other route.
	notFound := func() { writeRefusalStatus(r.Context(), w, http.StatusNotFound, codes.NotFound, "") }
	prefix := cfg.URLPrefix + "/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		notFound()
		return
	}
	remainder := r.URL.Path[len(prefix):]
	if remainder == "" {
		notFound()
		return
	}
	// Reject path traversal before it reaches the driver. The router
	// (lib/httproute) redirects an unclean path before any handler runs,
	// but this handler does not rely on its caller for that, and the storage drivers resolve
	// keys via filepath.Join (which collapses `..`), so an un-sanitized
	// remainder like `avatars/../../../etc/passwd` would otherwise escape
	// the bucket root. 404 (not 403) keeps the existing no-leak posture.
	if hasDotSegment(remainder) {
		notFound()
		return
	}

	field, key, ok := matchBucket(cfg.Fields, remainder)
	if !ok {
		notFound()
		return
	}
	// The record gate. 404 like every other refusal here — a 403 would
	// confirm the key exists. A failure to ask is the operator's 500, not
	// a 404 that would read as "no such file".
	if field.Gated {
		var readable bool
		var err error
		switch {
		case scoped != nil:
			readable, err = scoped(r.Context(), key, field.DataScope)
		case gate != nil:
			// The gate asks the storage tier: its call carries the request's
			// metadata kept in its state (lib/reqmd).
			gctx := WithPropagatedMetadata(r.Context())
			if field.DataScope != "" {
				gctx = callmeta.WithOutgoing(gctx, callmeta.Outgoing(gctx).Edit().Append(callmeta.DataScope, field.DataScope).Meta())
			}
			readable, err = gate(gctx, key)
		default:
			notFound()
			return
		}
		switch {
		case err != nil && gateRefusal(err):
			notFound()
			return
		case err != nil:
			WriteInternal(r.Context(), w, "download: record gate: "+err.Error())
			return
		case !readable:
			notFound()
			return
		}
	}

	ctx := r.Context()
	if name, asked := r.URL.Query()["variant"]; asked {
		serveVariant(w, r, cfg, field, key, strings.Join(name, ","))
		return
	}
	info, err := field.Driver.Stat(ctx, key)
	if err != nil {
		if errors.Is(err, kvfs.ErrNotFound) {
			notFound()
			return
		}
		// Don't reflect the driver error (can carry FS paths / backing-
		// store internals) — the operator gets it, the client a generic 500.
		WriteInternal(ctx, w, "download: stat: "+err.Error())
		return
	}
	body, err := kvfs.OpenSeekableSized(ctx, field.Driver, key, info.Size)
	if err != nil {
		if errors.Is(err, kvfs.ErrNotFound) {
			notFound()
			return
		}
		WriteInternal(ctx, w, "download: open: "+err.Error())
		return
	}
	defer func() { _ = body.Close() }()

	objectKey := key[strings.LastIndex(key, "/")+1:]

	// An image field's original carries the type its bytes are, when they
	// are a raster image a browser renders and never executes; every other
	// upload — and an image field's upload that is not one — is
	// application/octet-stream (below).
	contentType, ext := "application/octet-stream", ""
	if field.Image {
		var err error
		if contentType, ext, err = sniffImageType(body); err != nil {
			WriteInternal(ctx, w, "download: sniff: "+err.Error())
			return
		}
	}

	header := w.Header()
	if !cfg.DisableETag {
		header[httpheader.ETag] = []string{`"` + objectKey + `"`}
	}
	if cfg.CacheControl != "" {
		header[httpheader.CacheControl] = []string{cfg.CacheControl}
	}
	if cfg.AsAttachment {
		header[httpheader.ContentDisposition] = []string{`attachment; filename="` + objectKey + ext + `"`}
	} else {
		header[httpheader.ContentDisposition] = []string{"inline"}
	}
	if cfg.DisableRange {
		// http.ServeContent honours Range when the request
		// carries the header; clearing the slot disables the
		// entire byte-range subsystem (no 206, no
		// If-Range comparison). We do this by mutating the
		// request's header map, which is safe — http.ServeMux
		// hands each handler a request struct it owns for the
		// duration of the call.
		delete(r.Header, httpheader.Range)
		delete(r.Header, httpheader.IfRange)
	}

	// These are user-UPLOADED bytes served same-origin. The upload
	// checks the content against its extension (upload_sniff.go), but a
	// field that admits markup (svg, html), a `*` field, an object the
	// business tier wrote, or one stored before that check existed can
	// still hold a document. Without an explicit Content-Type,
	// http.ServeContent sniffs the body (the empty `name` disables the
	// extension path), so an uploaded HTML / SVG / JS payload would be
	// served as `text/html` and, inline on the same origin, EXECUTED —
	// stored XSS. So the type is always set here, never left to sniffing:
	// application/octet-stream, or — on an image field — one of the raster
	// types sniffImageType admits, which a browser renders and never runs.
	// `nosniff` keeps the browser to the type it is given.
	// Setting Content-Type before ServeContent also stops it sniffing.
	header[httpheader.ContentType] = []string{contentType}
	header[httpheader.XContentTypeOptions] = []string{"nosniff"}
	// No other site embeds or opens the file into its own context.
	secheaders.ForFileBody(header, !credentialed(r))

	// http.ServeContent handles If-None-Match (against ETag) +
	// If-Modified-Since (against ModTime) automatically.
	liftForDownload(w, info.Size)
	http.ServeContent(w, r, "", info.ModTime, body)
}

// BuildDownloadURL composes the externally-visible URL for a
// stored object given the endpoint's URL prefix, the runtime
// public host, and the kvfs storage key.
//
//   - `urlForm` selects RELATIVE (path-only) or ABSOLUTE
//     (host-prefixed). The string matches what the parser
//     emits in `parser.Download.URLForm`.
//   - `prefix` is the endpoint's URLPrefix (`<api.prefix>
//     <group.prefix><download.path>`), no trailing slash.
//   - `host` is the runtime base URL (e.g. `https://files.example.com`)
//     read from `<PREFIX>_PUBLIC_HOST`. Required when urlForm
//     == "ABSOLUTE"; ignored when "RELATIVE". Trailing slash
//     is trimmed defensively.
//   - `storageKey` is the kvfs key the upload handler stored
//     (`<bucket>/<sub>/<object_key>`); used as-is — no
//     normalisation since the upload + download paths agree
//     on the shape.
//
// Empty `storageKey` returns "" — the gateway uses this as
// the "no file uploaded yet" sentinel and the FE renders a
// placeholder. Empty `prefix` is allowed (api may sit at the
// root). Empty `host` with urlForm="ABSOLUTE" is an
// operator misconfiguration that the main.go fail-fast
// boot check should catch; here we still emit the
// path-only URL so a request doesn't outright crash.
func BuildDownloadURL(urlForm, prefix, host, storageKey string) string {
	if storageKey == "" {
		return ""
	}
	// One slash, whatever the two sides bring. `kvfs.BuildKey` returns a
	// key that STARTS with the bucket path's leading `/`, so a plain
	// `prefix + "/" + key` yielded `…/files//task-attachments/…` — and
	// ServeDownload, which strips `prefix + "/"` and hands the rest to
	// matchBucket (which looks for a bucket WITHOUT a leading slash),
	// answered 404 to every URL this function produced. The write path
	// and the read path disagreed about one character, and both were
	// green because nothing ever fed one's output to the other.
	//
	// The empty path segment was not merely cosmetic either: a proxy
	// that merges slashes (nginx does, by default) rewrites the request
	// before the gateway sees it, so the same URL means different things
	// depending on what sits in front.
	path := prefix + "/" + strings.TrimPrefix(storageKey, "/")
	if urlForm == "ABSOLUTE" && host != "" {
		return strings.TrimRight(host, "/") + path
	}
	return path
}

// hasDotSegment reports whether any path segment of p is "." or
// ".." — the building blocks of a path-traversal attempt.
//
// Both separators are considered: a storage driver resolving keys
// via filepath.Join collapses ".." regardless of which slash the
// request used, and on a Windows host '\' is also a path
// separator. Splitting on '/' alone would let
// `avatars\..\..\etc\passwd` slip past the guard, so '\' is
// normalised to '/' before the segment scan.
func hasDotSegment(p string) bool {
	p = strings.ReplaceAll(p, "\\", "/")
	for _, seg := range strings.Split(p, "/") {
		if seg == "." || seg == ".." {
			return true
		}
	}
	return false
}

// matchBucket returns the field whose BucketPath is the longest
// prefix of `remainder` (after the leading `/` of BucketPath is
// trimmed — the URL already contributes that slash). Returns
// the resolved field, the full storage key, and ok=false when
// no field matches.
//
// `cfg.Fields` is expected to be sorted by descending
// BucketPath length (NewDownloadConfig does this); the first
// match is therefore the longest. Linear scan is fine for the
// expected N (≤ tens of fields per endpoint in practice).
func matchBucket(fields []DownloadField, remainder string) (DownloadField, string, bool) {
	for _, f := range fields {
		// Strip leading `/` from BucketPath: URL contributes
		// it. Empty BucketPath shouldn't reach here (parser
		// rejects), but guard anyway.
		bp := strings.TrimPrefix(f.BucketPath, "/")
		if bp == "" {
			continue
		}
		if !strings.HasPrefix(remainder, bp+"/") {
			continue
		}
		// Storage key as Slice A wrote it: `<bucket_path>/<rest>`
		// where bucket_path begins with `/`. Reconstruct.
		key := f.BucketPath + "/" + remainder[len(bp)+1:]
		// Trim the leading `/` because the kvfs callers
		// store keys without it.
		key = strings.TrimPrefix(key, "/")
		return f, key, true
	}
	return DownloadField{}, "", false
}

// serveVariant serves one declared image variant of the object at key.
//
// The variant is rendered the first time it is asked for and stored in the
// same store under `<key>~<name>`, so every later request — from this replica
// or another — reads it back instead of resizing again. Concurrent first
// requests in one process render it once and share the outcome; renders of
// different variants run at most SetMaxConcurrentVariantRenders at once, and a
// request that waits too long for a slot is answered 503 with Retry-After
// (variant_render.go). Replicas may each render it; the store's atomic put
// keeps one whole copy.
//
// Only declared names exist (400 for any other): a server that resized to
// whatever a URL asked for would render and store a new image per request.
// The bytes are this server's own re-encoding, never the upload's, so they are
// served as the image type they are rather than as an opaque download.
func serveVariant(w http.ResponseWriter, r *http.Request, cfg DownloadConfig, field DownloadField, key, name string) {
	ctx := r.Context()
	var spec imagevariant.Spec
	ok := false
	for _, v := range field.Variants {
		if v.Name == name {
			spec, ok = v, true
		}
	}
	if !ok {
		writeRefusalStatus(ctx, w, http.StatusBadRequest, codes.InvalidArgument, "")
		return
	}
	vkey := VariantKey(key, name)
	// A variant lives and dies with its original. Only the upload rollback
	// knows the variant names; a writer that deletes the original alone (the
	// business tier's file server) leaves the stored variants behind, and
	// serving one would keep a deleted image public. So the original is
	// asked first: gone means 404, and the orphan is removed (best effort;
	// object keys carry a random suffix, so the name is never reused).
	if _, err := field.Driver.Stat(ctx, key); err != nil {
		if errors.Is(err, kvfs.ErrNotFound) {
			_ = field.Driver.Delete(ctx, vkey)
			writeRefusalStatus(ctx, w, http.StatusNotFound, codes.NotFound, "")
			return
		}
		WriteInternal(ctx, w, "download variant: stat original: "+err.Error())
		return
	}
	info, err := field.Driver.Stat(ctx, vkey)
	if errors.Is(err, kvfs.ErrNotFound) {
		if status, rerr := renderVariantShared(ctx, field.Driver, key, vkey, spec, true); rerr != nil {
			if status == http.StatusServiceUnavailable {
				w.Header()[httpheader.RetryAfter] = []string{"1"}
				// Not reported: a burst would be a burst of reports, and the
				// refusal is the bound working, not a fault.
				writeRefusalStatus(ctx, w, status, codes.Unavailable, "")
				return
			}
			if status == http.StatusInternalServerError {
				WriteInternal(ctx, w, "download variant: "+rerr.Error())
			} else {
				writeRefusalStatus(ctx, w, status, codes.InvalidArgument, "")
			}
			return
		}
		info, err = field.Driver.Stat(ctx, vkey)
	}
	if err != nil {
		if errors.Is(err, kvfs.ErrNotFound) {
			writeRefusalStatus(ctx, w, http.StatusNotFound, codes.NotFound, "")
			return
		}
		WriteInternal(ctx, w, "download variant: stat: "+err.Error())
		return
	}
	body, err := kvfs.OpenSeekableSized(ctx, field.Driver, vkey, info.Size)
	if err != nil {
		WriteInternal(ctx, w, "download variant: open: "+err.Error())
		return
	}
	defer func() { _ = body.Close() }()
	contentType, ext, err := sniffImageType(body)
	if err != nil {
		WriteInternal(ctx, w, "download variant: sniff: "+err.Error())
		return
	}
	objectKey := vkey[strings.LastIndex(vkey, "/")+1:]
	header := w.Header()
	if !cfg.DisableETag {
		header[httpheader.ETag] = []string{`"` + objectKey + `"`}
	}
	if cfg.CacheControl != "" {
		header[httpheader.CacheControl] = []string{cfg.CacheControl}
	}
	if cfg.AsAttachment {
		header[httpheader.ContentDisposition] = []string{`attachment; filename="` + objectKey + ext + `"`}
	} else {
		header[httpheader.ContentDisposition] = []string{"inline"}
	}
	if cfg.DisableRange {
		delete(r.Header, httpheader.Range)
		delete(r.Header, httpheader.IfRange)
	}
	header[httpheader.ContentType] = []string{contentType}
	header[httpheader.XContentTypeOptions] = []string{"nosniff"}
	secheaders.ForFileBody(header, !credentialed(r))
	liftForDownload(w, info.Size)
	http.ServeContent(w, r, "", info.ModTime, body)
}

// gateRefusal reports a gate error that answers "not for this caller"
// rather than "could not ask": the storage tier refusing the caller's
// scopes, or naming nothing.
func gateRefusal(err error) bool {
	switch status.Code(err) {
	case codes.PermissionDenied, codes.NotFound, codes.Unauthenticated, codes.InvalidArgument:
		return true
	}
	return false
}

// VariantKey is where a variant of the object at key is stored: beside it,
// under a name no upload produces (object keys are hex digests).
func VariantKey(key, name string) string { return key + "~" + name }

// renderVariant renders and stores one variant. The status is the answer a
// failure deserves: 404 for a missing original, 415 for one that is not an
// image this server resizes, 500 for the store.
func renderVariant(ctx context.Context, d kvfs.Driver, key, vkey string, spec imagevariant.Spec) (int, error) {
	src, err := d.Open(ctx, key)
	if err != nil {
		if errors.Is(err, kvfs.ErrNotFound) {
			return http.StatusNotFound, err
		}
		return http.StatusInternalServerError, err
	}
	data, _, err := imagevariant.Render(src, spec)
	_ = src.Close()
	if errors.Is(err, imagevariant.ErrNotAnImage) || errors.Is(err, imagevariant.ErrTooLarge) {
		return http.StatusUnsupportedMediaType, err
	}
	if err != nil {
		return http.StatusInternalServerError, err
	}
	dir := ""
	if sp, ok := d.(kvfs.StagingDirProvider); ok {
		if dir, err = sp.StagingDir(); err != nil {
			return http.StatusInternalServerError, err
		}
	}
	tmp, err := os.CreateTemp(dir, "w17-variant-*")
	if err != nil {
		return http.StatusInternalServerError, err
	}
	tmpPath := tmp.Name()
	_, werr := tmp.Write(data)
	cerr := tmp.Close()
	if werr != nil || cerr != nil {
		_ = os.Remove(tmpPath)
		return http.StatusInternalServerError, errors.Join(werr, cerr)
	}
	if _, err := d.PutFromTempFile(ctx, vkey, tmpPath); err != nil {
		_ = os.Remove(tmpPath)
		return http.StatusInternalServerError, err
	}
	return 0, nil
}

// imageTypes are the content types an image field's bytes may be served as:
// raster formats a browser decodes and never executes, with the extension an
// attachment's filename gets. SVG is deliberately absent — it is a document
// that runs script — and http.DetectContentType reports it as XML anyway.
var imageTypes = map[string]string{
	"image/jpeg": ".jpg",
	"image/png":  ".png",
	"image/gif":  ".gif",
	"image/webp": ".webp",
}

// sniffImageType reads the head of body and rewinds it: the raster type the
// bytes are, with its extension, or application/octet-stream and no extension
// when they are anything else. The decision is the content's, never the
// uploaded filename's — the upload checked only that.
func sniffImageType(body io.ReadSeeker) (contentType, ext string, err error) {
	var head [512]byte
	n, err := io.ReadFull(body, head[:])
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return "", "", err
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return "", "", err
	}
	ct := http.DetectContentType(head[:n])
	if ext, ok := imageTypes[ct]; ok {
		return ct, ext, nil
	}
	return "application/octet-stream", "", nil
}
