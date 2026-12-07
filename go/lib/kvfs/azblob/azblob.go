// Package azblob is the kvfs driver for Azure Blob Storage: the S3 driver's
// peer for a deployment on Azure, whose object store does not speak S3. An
// upload connection's bytes live in one container, so every replica of the
// gateway and the storage tier reads the same objects.
//
// The DSN names the account, the container and an optional key prefix:
//
//	azblob://<account>/<container>[/<prefix>][?key=K | ?sas=T][&endpoint=URL][&client_id=ID]
//
// Authentication is chosen by what the DSN carries, never by a silent chain:
//
//   - key=<account key>: the storage account's shared key (base64, as the
//     portal shows it). The DSN's query, not its userinfo, carries it: the
//     account is already the host, and `account:key@account` would name it
//     twice.
//   - sas=<token>: a shared access signature — account- or container-scoped —
//     percent-encoded as one value (its own `&` and `=` included), with or
//     without the leading `?`.
//   - neither: an Entra ID token. Workload identity when the pod carries one
//     (AZURE_FEDERATED_TOKEN_FILE, set by the AKS webhook), the managed
//     identity of the VM / App Service / Container App otherwise. client_id
//     picks a user-assigned identity; without it the system-assigned one (or
//     AZURE_CLIENT_ID, for workload identity) applies. The identity needs a
//     data role on the container: Storage Blob Data Contributor for the
//     writer, Reader for the readers.
//
// key and sas are exclusive, and client_id goes only with neither. One DSN is
// one store, credentials included, the way the S3 DSN carries its key pair;
// the DSN is therefore a secret and nothing here prints it — no refusal echoes
// a value, and every store error has the key and the SAS signature cut out.
//
// `endpoint` replaces https://<account>.blob.core.windows.net: Azurite
// (http://azurite:10000/devstoreaccount1, path-style with the account in the
// path) or a sovereign cloud. A token is never sent over plain http, so an
// http endpoint needs a key or a SAS.
//
// Atomicity is the store's own: a block blob is replaced whole by one Put Blob
// or, past 32 MiB, by staged blocks made visible together by one Put Block
// List, so a reader sees the old object or the new one. The staging file is
// removed only after the store accepted it.
package azblob

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
)

// Config is a parsed DSN.
type Config struct {
	Account   string
	Container string
	Prefix    string // key prefix inside the container, without leading or trailing "/"
	// Endpoint is the blob service URL without a trailing "/" — the
	// default https://<account>.blob.core.windows.net unless the DSN gives one.
	Endpoint string
	// AccountKey / SAS are the DSN's credentials (the SAS without its "?");
	// both empty = an Entra ID token (workload or managed identity).
	AccountKey string
	SAS        string
	// ClientID is a user-assigned managed identity's client id.
	ClientID string
}

var (
	accountName   = regexp.MustCompile(`^[a-z0-9]{3,24}$`)
	containerName = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9]|-[a-z0-9]){2,62}$`)
)

// ParseDSN reads `azblob://<account>/<container>[/<prefix>]?…`. It refuses
// anything else rather than guessing, and never echoes a value of the DSN back
// (the key and the SAS live in it).
func ParseDSN(dsn string) (Config, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return Config{}, errors.New("kvfs azblob: the DSN is not a URL (expected azblob://<account>/<container>[/<prefix>]?…)")
	}
	if u.Scheme != "azblob" {
		return Config{}, fmt.Errorf("kvfs azblob: expected an azblob:// DSN, got scheme %q", u.Scheme)
	}
	if u.User != nil {
		return Config{}, errors.New("kvfs azblob: the DSN carries userinfo — the account is the host, and its key goes in key=… (percent-encoded)")
	}
	cfg := Config{Account: u.Host}
	if !accountName.MatchString(cfg.Account) {
		return Config{}, errors.New("kvfs azblob: the DSN names no valid storage account (expected azblob://<account>/<container>: 3–24 lowercase letters and digits)")
	}
	path := strings.Trim(u.Path, "/")
	cfg.Container, cfg.Prefix, _ = strings.Cut(path, "/")
	cfg.Prefix = strings.Trim(cfg.Prefix, "/")
	if cfg.Container == "" {
		return Config{}, errors.New("kvfs azblob: the DSN names no container (expected azblob://<account>/<container>)")
	}
	if !containerName.MatchString(cfg.Container) {
		return Config{}, fmt.Errorf("kvfs azblob: %q is not a container name (3–63 lowercase letters, digits and single hyphens, starting and ending with a letter or digit)", cfg.Container)
	}
	q, err := parseQuery(u.RawQuery)
	if err != nil {
		return Config{}, err
	}
	cfg.AccountKey, cfg.ClientID = q["key"], q["client_id"]
	cfg.SAS = strings.TrimPrefix(q["sas"], "?")
	if cfg.AccountKey != "" {
		if _, err := base64.StdEncoding.DecodeString(cfg.AccountKey); err != nil {
			return Config{}, errors.New("kvfs azblob: key is not a base64 account key (a + in it must stay a +, or be written %2B)")
		}
	}
	if cfg.SAS != "" {
		sas, err := url.ParseQuery(cfg.SAS)
		if err != nil || sas.Get("sig") == "" || sas.Get("sv") == "" {
			return Config{}, errors.New("kvfs azblob: sas is not a SAS token (expected sv=…&…&sig=…, percent-encoded as one value)")
		}
	}
	switch {
	case cfg.AccountKey != "" && cfg.SAS != "":
		return Config{}, errors.New("kvfs azblob: the DSN carries both key and sas — give one")
	case cfg.ClientID != "" && (cfg.AccountKey != "" || cfg.SAS != ""):
		return Config{}, errors.New("kvfs azblob: client_id names a managed identity, which a DSN with key or sas does not use")
	}
	cfg.Endpoint = "https://" + cfg.Account + ".blob.core.windows.net"
	if ep := q["endpoint"]; ep != "" {
		eu, err := url.Parse(ep)
		if err != nil || (eu.Scheme != "https" && eu.Scheme != "http") || eu.Host == "" || eu.RawQuery != "" || eu.User != nil {
			return Config{}, errors.New("kvfs azblob: endpoint is not an http(s) URL without a query (e.g. http://azurite:10000/devstoreaccount1)")
		}
		if eu.Scheme == "http" && cfg.AccountKey == "" && cfg.SAS == "" {
			return Config{}, errors.New("kvfs azblob: an http endpoint needs key or sas — a managed identity's token is never sent over plain http")
		}
		cfg.Endpoint = strings.TrimRight(ep, "/")
	}
	return cfg, nil
}

// parseQuery splits the DSN's query by hand: url.ParseQuery would read a "+"
// as a space, and an account key or a SAS signature is base64 — a key pasted
// as-is must keep its "+". Values are percent-decoded otherwise. An unknown
// parameter is refused by name only; the usual cause is a SAS written without
// encoding, whose own sv=, sig=, … then look like the DSN's parameters.
func parseQuery(raw string) (map[string]string, error) {
	out := map[string]string{}
	if raw == "" {
		return out, nil
	}
	for _, pair := range strings.Split(raw, "&") {
		if pair == "" {
			continue
		}
		k, v, _ := strings.Cut(pair, "=")
		switch k {
		case "key", "sas", "endpoint", "client_id":
		default:
			return nil, fmt.Errorf("kvfs azblob: unknown DSN parameter %q (key, sas, endpoint, client_id; a SAS token is one sas=… value, percent-encoded)", k)
		}
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("kvfs azblob: the DSN gives %s twice", k)
		}
		dec, err := url.PathUnescape(v)
		if err != nil {
			return nil, fmt.Errorf("kvfs azblob: %s is not percent-encoded correctly", k)
		}
		out[k] = dec
	}
	return out, nil
}

// Driver is a kvfs.Driver over one container (and prefix).
type Driver struct {
	cli       *container.Client
	container string
	prefix    string
	// secrets are cut out of every error the driver returns: a transport
	// error carries the request URL, and with a SAS that URL is the token.
	secrets []string
}

var _ kvfs.Driver = (*Driver)(nil)

// New parses dsn and builds the client for its credential. Nothing is dialled
// here (an identity's token included); the first call reaches the store.
func New(_ context.Context, dsn string) (*Driver, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	containerURL := cfg.Endpoint + "/" + cfg.Container
	d := &Driver{container: cfg.Container, prefix: cfg.Prefix}
	switch {
	case cfg.AccountKey != "":
		d.secrets = []string{cfg.AccountKey}
		cred, err := container.NewSharedKeyCredential(cfg.Account, cfg.AccountKey)
		if err != nil {
			return nil, errors.New("kvfs azblob: key is not a usable account key")
		}
		d.cli, err = container.NewClientWithSharedKeyCredential(containerURL, cred, nil)
		if err != nil {
			return nil, d.clean(fmt.Errorf("kvfs azblob: client: %w", err))
		}
	case cfg.SAS != "":
		d.secrets = sasSecrets(cfg.SAS)
		d.cli, err = container.NewClientWithNoCredential(containerURL+"?"+cfg.SAS, nil)
		if err != nil {
			return nil, d.clean(fmt.Errorf("kvfs azblob: client: %w", err))
		}
	default:
		cred, err := identity(cfg.ClientID)
		if err != nil {
			return nil, fmt.Errorf("kvfs azblob: identity: %w", err)
		}
		d.cli, err = container.NewClient(containerURL, cred, nil)
		if err != nil {
			return nil, fmt.Errorf("kvfs azblob: client: %w", err)
		}
	}
	return d, nil
}

// identity is the Entra ID credential for a DSN without key or SAS: workload
// identity where the pod has a federated token, the managed identity
// otherwise. Chosen, not chained: a chain that falls through to the next
// source on failure turns a misconfigured identity into a slow, misleading
// one.
func identity(clientID string) (azcore.TokenCredential, error) {
	if os.Getenv("AZURE_FEDERATED_TOKEN_FILE") != "" {
		return azidentity.NewWorkloadIdentityCredential(&azidentity.WorkloadIdentityCredentialOptions{ClientID: clientID})
	}
	opts := &azidentity.ManagedIdentityCredentialOptions{}
	if clientID != "" {
		opts.ID = azidentity.ClientID(clientID)
	}
	return azidentity.NewManagedIdentityCredential(opts)
}

// sasSecrets is what of a SAS must not reach a log: the whole token, and its
// signature in every encoding a URL may carry it in.
func sasSecrets(sas string) []string {
	out := []string{sas}
	if q, err := url.ParseQuery(sas); err == nil {
		if sig := q.Get("sig"); sig != "" {
			out = append(out, sig, url.QueryEscape(sig), url.PathEscape(sig))
		}
	}
	return out
}

// EnsureContainer makes the driver's container exist: a read, and a Create
// only when the store answers that there is none. It is the counterpart of
// s3.EnsureBucket, called by the gateway — a connection's only writer — at
// boot, so a fresh Azurite works without a provisioning step. Where
// infrastructure owns the container the read finds it and nothing is created;
// a store that refuses the read for any other reason (no role, wrong
// endpoint) is an error, not a reason to try creating it.
//
// The read is of a blob that is never written (ensureProbe), not of the
// container's properties: a container SAS may not read those, while any
// credential that reads blobs gets BlobNotFound in a container that exists
// and ContainerNotFound in one that does not.
func (d *Driver) EnsureContainer(ctx context.Context) error {
	_, err := d.cli.NewBlobClient(ensureProbe).GetProperties(ctx, nil)
	if err == nil || bloberror.HasCode(err, bloberror.BlobNotFound) {
		return nil
	}
	if !bloberror.HasCode(err, bloberror.ContainerNotFound) {
		return d.clean(fmt.Errorf("kvfs azblob: container %s: %w", d.container, err))
	}
	if _, err := d.cli.Create(ctx, nil); err != nil {
		if bloberror.HasCode(err, bloberror.ContainerAlreadyExists) {
			return nil // another replica created it between the read and here
		}
		return d.clean(fmt.Errorf("kvfs azblob: create container %s: %w", d.container, err))
	}
	return nil
}

// ensureProbe is the blob EnsureContainer asks for; nothing writes it.
const ensureProbe = ".w17-container-probe"

func (d *Driver) blobName(key string) string {
	key = strings.TrimLeft(key, "/")
	if d.prefix == "" {
		return key
	}
	return d.prefix + "/" + key
}

func (d *Driver) blob(key string) *blob.Client { return d.cli.NewBlobClient(d.blobName(key)) }

// Open streams the object.
func (d *Driver) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := d.blob(key).DownloadStream(ctx, nil)
	if err != nil {
		return nil, d.wrap("open", key, err)
	}
	return out.Body, nil
}

// Stat reports size and last modification.
func (d *Driver) Stat(ctx context.Context, key string) (kvfs.Info, error) {
	out, err := d.blob(key).GetProperties(ctx, nil)
	if err != nil {
		return kvfs.Info{}, d.wrap("stat", key, err)
	}
	info := kvfs.Info{}
	if out.ContentLength != nil {
		info.Size = *out.ContentLength
	}
	if out.LastModified != nil {
		info.ModTime = *out.LastModified
	}
	return info, nil
}

// OpenSeekable returns a reader that fetches ranges on demand: a Range request
// served through http.ServeContent downloads the requested bytes, not the
// whole object.
func (d *Driver) OpenSeekable(ctx context.Context, key string) (io.ReadSeekCloser, error) {
	info, err := d.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	return &rangeReader{ctx: ctx, d: d, key: key, size: info.Size}, nil
}

// OpenSeekableSized is OpenSeekable without the properties read, for a caller
// that has the size from Stat already (kvfs.SizedSeekableOpener).
func (d *Driver) OpenSeekableSized(ctx context.Context, key string, size int64) (io.ReadSeekCloser, error) {
	return &rangeReader{ctx: ctx, d: d, key: key, size: size}, nil
}

// removeStaging removes the staging file after a successful put (a seam for
// the test that makes it fail).
var removeStaging = os.Remove

// PutFromTempFile uploads tmpPath as key — one Put Blob up to singlePutMax,
// staged blocks committed by one Put Block List past it — and removes the
// file once the store has it. On failure the file is left for the caller. A
// staging file that cannot be removed after the store accepted the object is
// reported through observx and the put still succeeds: the object IS stored,
// and an error would make the caller treat it as missing.
func (d *Driver) PutFromTempFile(ctx context.Context, key, tmpPath string) (string, error) {
	f, err := os.Open(tmpPath) // #nosec G304 -- the caller's own staging file
	if err != nil {
		return "", fmt.Errorf("kvfs azblob: put %s: %w", key, err)
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return "", fmt.Errorf("kvfs azblob: put %s: %w", key, err)
	}
	err = d.upload(ctx, d.blobName(key), f, st.Size())
	_ = f.Close()
	if err != nil {
		return "", d.wrap("put", key, err)
	}
	if err := removeStaging(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		obscore.ReportError(context.WithoutCancel(ctx), fmt.Errorf("kvfs azblob: put %s: stored, but the staging file %s stays: %w", key, tmpPath, err))
	}
	return key, nil
}

// The upload's shape: a file up to singlePutMax is one Put Blob; a larger one
// goes in blocks of blockSize (larger when the file would need more than
// maxBlocks), stageParallel at a time. One request then carries at most a
// block, so a retry resends a block rather than the file. Variables, so a
// test can push a small file through the block path.
var (
	singlePutMax  int64 = 32 << 20
	blockSize     int64 = 8 << 20
	stageParallel       = 4
)

// maxBlocks is the service's limit of blocks in one blob.
const maxBlocks = 50000

// upload writes size bytes of f as the block blob name. The blocks of one
// upload carry ids no other upload uses — a random tag and the block's index
// — so two writers of one key at once cannot commit each other's uncommitted
// blocks: each commit names only its own, and the later commit wins whole.
func (d *Driver) upload(ctx context.Context, name string, f *os.File, size int64) error {
	bb := d.cli.NewBlockBlobClient(name)
	if size <= singlePutMax {
		_, err := bb.Upload(ctx, streaming.NopCloser(io.NewSectionReader(f, 0, size)), nil)
		return err
	}
	bs := blockSize
	if (size+bs-1)/bs > maxBlocks {
		bs = (size + maxBlocks - 1) / maxBlocks
	}
	n := int((size + bs - 1) / bs)
	var tag [12]byte
	if _, err := rand.Read(tag[:]); err != nil {
		return err
	}
	ids := make([]string, n)
	for i := range ids {
		ids[i] = base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "%x-%06d", tag, i))
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	sem := make(chan struct{}, stageParallel)
	for i := range ids {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(i int) {
			defer func() { <-sem; wg.Done() }()
			off := int64(i) * bs
			body := io.NewSectionReader(f, off, min(bs, size-off))
			if _, err := bb.StageBlock(ctx, ids[i], streaming.NopCloser(body), nil); err != nil {
				cancel(err)
			}
		}(i)
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	_, err := bb.CommitBlockList(ctx, ids, nil)
	return err
}

// Delete removes the object (with any snapshots of it); a missing one is not
// an error, as on S3.
func (d *Driver) Delete(ctx context.Context, key string) error {
	include := blob.DeleteSnapshotsOptionTypeInclude
	if _, err := d.blob(key).Delete(ctx, &blob.DeleteOptions{DeleteSnapshots: &include}); err != nil {
		if isNotFound(err) {
			return nil
		}
		return d.wrap("delete", key, err)
	}
	return nil
}

func (d *Driver) wrap(op, key string, err error) error {
	if isNotFound(err) {
		return kvfs.ErrNotFound
	}
	return d.clean(fmt.Errorf("kvfs azblob: %s %s in container %s: %w", op, key, d.container, err))
}

// isNotFound recognises a missing blob: the BlobNotFound code the service
// sets on every answer about one, a HEAD included (x-ms-error-code). A 404
// without it — or with ContainerNotFound — names a wrong endpoint, account or
// container, which is a misconfigured store, not a missing file; unlike S3
// there is no bare-404 HEAD to allow for.
func isNotFound(err error) bool {
	return bloberror.HasCode(err, bloberror.BlobNotFound)
}

// clean is err with the DSN's secrets cut out of its text, and a service
// answer shortened to its status and error code (azcore's rendering repeats
// the whole response). errors.Is / As still see the original.
func (d *Driver) clean(err error) error {
	var resp *azcore.ResponseError
	msg := err.Error()
	if errors.As(err, &resp) {
		code := resp.ErrorCode
		if code == "" {
			code = "no error code"
		}
		full := resp.Error()
		short := fmt.Sprintf("HTTP %d %s (%s)", resp.StatusCode, http.StatusText(resp.StatusCode), code)
		msg = strings.Replace(msg, full, short, 1)
	}
	for _, s := range d.secrets {
		if s != "" {
			msg = strings.ReplaceAll(msg, s, "REDACTED")
		}
	}
	msg = sigParam.ReplaceAllString(msg, "${1}REDACTED")
	return &cleanError{msg: msg, err: err}
}

// sigParam is a SAS signature in any URL a message quotes, whatever produced
// the token.
var sigParam = regexp.MustCompile(`(?i)([?&]sig=)[^&\s"']+`)

type cleanError struct {
	msg string
	err error
}

func (e *cleanError) Error() string { return e.msg }
func (e *cleanError) Unwrap() error { return e.err }

// rangeReader reads one blob through ranged downloads, opened lazily from the
// current offset. A seek only moves the offset; the open body is dropped at
// the next read when that read does not continue where the body is. The
// first rangeHeadCap bytes of a body opened at the start are kept, so the
// common sniff-then-rewind (read the head, Seek(0), serve the whole object)
// replays them instead of fetching the object a second time. It is the S3
// driver's reader over Azure's range downloads.
type rangeReader struct {
	ctx  context.Context
	d    *Driver
	key  string
	size int64
	off  int64

	body      io.ReadCloser
	bodyStart int64  // offset the open body was requested from
	bodyPos   int64  // offset of the next byte the open body yields
	head      []byte // bytes [0, len(head)) of a body opened at 0
}

// rangeHeadCap bounds the replayed head: what a content-type sniff reads.
const rangeHeadCap = 512

func (r *rangeReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	if r.body != nil && r.off != r.bodyPos {
		if r.bodyStart == 0 && r.off < r.bodyPos && r.bodyPos <= int64(len(r.head)) {
			// Everything between here and the body is in the head.
			n := copy(p, r.head[r.off:r.bodyPos])
			r.off += int64(n)
			return n, nil
		}
		_ = r.body.Close()
		r.body = nil
	}
	if r.body == nil {
		out, err := r.d.blob(r.key).DownloadStream(r.ctx, &blob.DownloadStreamOptions{
			Range: blob.HTTPRange{Offset: r.off}, // Count 0 = to the end
		})
		if err != nil {
			return 0, r.d.wrap("read", r.key, err)
		}
		r.body, r.bodyStart, r.bodyPos, r.head = out.Body, r.off, r.off, nil
	}
	n, err := r.body.Read(p)
	if r.bodyStart == 0 && r.bodyPos == int64(len(r.head)) && r.bodyPos < rangeHeadCap {
		keep := n
		if room := rangeHeadCap - int(r.bodyPos); keep > room {
			keep = room
		}
		r.head = append(r.head, p[:keep]...)
	}
	r.bodyPos += int64(n)
	r.off += int64(n)
	if errors.Is(err, io.EOF) && r.off < r.size {
		// The object shrank under us, or the store cut the body short.
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (r *rangeReader) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.off + offset
	case io.SeekEnd:
		next = r.size + offset
	default:
		return r.off, fmt.Errorf("kvfs azblob: seek: whence %d", whence)
	}
	if next < 0 {
		return r.off, errors.New("kvfs azblob: seek before the start")
	}
	r.off = next
	return next, nil
}

func (r *rangeReader) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	return err
}
