package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/ipld/go-car/v2"
	"github.com/ipld/go-ipld-prime"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	selectorparse "github.com/ipld/go-ipld-prime/traversal/selector/parse"
	"github.com/ipni/go-libipni/dagsync/ipnisync"
	"github.com/ipni/storetheindex/carstore"
	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/filestore"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Sources an advertisement can come from.
const (
	sourceMirror    = "mirror"
	sourcePublisher = "publisher"
)

// carMirror reads advertisement blocks from a CAR mirror. read returns an
// error matching fs.ErrNotExist when the mirror doesn't have the
// advertisement.
type carMirror interface {
	read(ctx context.Context, adCid cid.Cid) ([]byte, error)
}

// localMirror reads advertisement blocks from the CAR mirror of an indexer's
// own configuration, as the indexer does: on an indexer box, from its local
// files.
type localMirror struct {
	cr *carstore.CarReader
}

func newLocalMirror(configPath string) (*localMirror, error) {
	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, err
	}
	m := cfg.Ingest.AdvertisementMirror
	m.PopulateUnset()
	if m.Main.Type == "" || m.Main.Type == "none" {
		return nil, errors.New("the configuration has no main CAR mirror")
	}
	fileStore, err := filestore.MakeFilestore(m.Main.Config)
	if err != nil {
		return nil, err
	}
	if fileStore == nil {
		return nil, errors.New("the configuration has no main CAR mirror")
	}
	cr, err := carstore.NewReader(fileStore, carstore.WithCompress(m.Main.Compress))
	if err != nil {
		return nil, err
	}
	return &localMirror{cr: cr}, nil
}

func (m *localMirror) read(ctx context.Context, adCid cid.Cid) ([]byte, error) {
	blk, err := m.cr.Read(ctx, adCid, true)
	if err != nil {
		return nil, err
	}
	defer blk.Close()
	return blk.Data, nil
}

// mirrorReader reads advertisement blocks from a CAR mirror over HTTP, without
// their entries. It reads the files itself, with one HTTP client that keeps its
// connections, rather than through storetheindex's carstore reader, which
// closes each response after the first block and so opens a new connection,
// with a TLS handshake, for every advertisement.
type mirrorReader struct {
	baseURL string
	cr      *carstore.CarReader // for the file names only
	gzip    bool
	client  *http.Client
}

// drainLimit is how much of the rest of a mirror file is read after the
// advertisement block, so that its connection can be reused. A larger rest,
// with entries, is dropped with its connection.
const drainLimit = 256 << 10

func newMirrorReader(baseURL, compress string, conns int) (*mirrorReader, error) {
	fileStore, err := filestore.NewHTTP(baseURL)
	if err != nil {
		return nil, err
	}
	cr, err := carstore.NewReader(fileStore, carstore.WithCompress(compress))
	if err != nil {
		return nil, err
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = conns
	return &mirrorReader{
		baseURL: strings.TrimSuffix(baseURL, "/"),
		cr:      cr,
		gzip:    compress == carstore.Gzip,
		client:  &http.Client{Transport: tr, Timeout: time.Minute},
	}, nil
}

// read returns the block of the advertisement adCid, or an error matching
// fs.ErrNotExist when the mirror doesn't have it.
func (m *mirrorReader) read(ctx context.Context, adCid cid.Cid) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.baseURL+"/"+m.cr.CarPath(adCid), nil)
	if err != nil {
		return nil, err
	}
	rsp, err := m.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.CopyN(io.Discard, rsp.Body, drainLimit)
		_ = rsp.Body.Close()
	}()
	switch rsp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, fs.ErrNotExist
	default:
		return nil, fmt.Errorf("mirror returned %s", rsp.Status)
	}

	var r io.Reader = rsp.Body
	if m.gzip {
		gzr, err := gzip.NewReader(rsp.Body)
		if err != nil {
			return nil, fmt.Errorf("unusable mirror file: %w", err)
		}
		defer gzr.Close()
		r = gzr
	}
	cbr, err := car.NewBlockReader(r)
	if err != nil {
		return nil, fmt.Errorf("unusable mirror file: %w", err)
	}
	if len(cbr.Roots) == 0 || cbr.Roots[0] != adCid {
		return nil, errors.New("unusable mirror file: wrong root")
	}
	blk, err := cbr.Next()
	if err != nil {
		return nil, fmt.Errorf("unusable mirror file: %w", err)
	}
	// The block must hash to the advertisement CID, whatever the file says.
	got, err := adCid.Prefix().Sum(blk.RawData())
	if err != nil || !got.Equals(adCid) {
		return nil, errors.New("unusable mirror file: block does not match the advertisement CID")
	}
	return blk.RawData(), nil
}

// publisherFetcher fetches single advertisement blocks from their publishers
// over ipnisync, plain HTTP or libp2p HTTP. It keeps fetched blocks only until
// they are taken.
type publisherFetcher struct {
	host    host.Host
	sync    *ipnisync.Sync
	timeout time.Duration

	// mu guards pubs only; it is never held during network I/O, so that
	// setting up one publisher, which can take until the timeout, doesn't
	// hold up the others.
	mu           sync.Mutex
	pubs         map[peer.ID]*pubEntry
	perPublisher int

	blocksMu sync.Mutex
	blocks   map[cid.Cid][]byte
}

// pubEntry is one publisher: its syncer, set up on first use, and the
// semaphore that limits fetches at once from it.
type pubEntry struct {
	sem    chan struct{}
	mu     sync.Mutex
	syncer *ipnisync.Syncer
}

func newPublisherFetcher(timeout time.Duration, perPublisher int) (*publisherFetcher, error) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		return nil, err
	}
	f := &publisherFetcher{
		host:         h,
		timeout:      timeout,
		pubs:         make(map[peer.ID]*pubEntry),
		perPublisher: perPublisher,
		blocks:       make(map[cid.Cid][]byte),
	}
	lsys := cidlink.DefaultLinkSystem()
	lsys.StorageReadOpener = func(_ ipld.LinkContext, l ipld.Link) (io.Reader, error) {
		f.blocksMu.Lock()
		data, ok := f.blocks[l.(cidlink.Link).Cid]
		f.blocksMu.Unlock()
		if !ok {
			return nil, errors.New("not fetched yet")
		}
		return bytes.NewReader(data), nil
	}
	lsys.StorageWriteOpener = func(ipld.LinkContext) (io.Writer, ipld.BlockWriteCommitter, error) {
		buf := new(bytes.Buffer)
		return buf, func(l ipld.Link) error {
			f.blocksMu.Lock()
			f.blocks[l.(cidlink.Link).Cid] = buf.Bytes()
			f.blocksMu.Unlock()
			return nil
		}, nil
	}
	f.sync = ipnisync.NewSync(lsys, nil, ipnisync.ClientStreamHost(h), ipnisync.ClientHTTPTimeout(timeout))
	return f, nil
}

func (f *publisherFetcher) close() {
	f.sync.Close()
	_ = f.host.Close()
}

func (f *publisherFetcher) entry(id peer.ID) *pubEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.pubs[id]
	if !ok {
		e = &pubEntry{sem: make(chan struct{}, f.perPublisher)}
		f.pubs[id] = e
	}
	return e
}

// syncer returns the publisher's syncer, setting it up on first use. A failed
// setup is tried again on the next fetch.
func (f *publisherFetcher) syncer(e *pubEntry, pub peer.AddrInfo) (*ipnisync.Syncer, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.syncer != nil {
		return e.syncer, nil
	}
	s, err := f.sync.NewSyncer(pub)
	if err != nil {
		return nil, err
	}
	e.syncer = s
	return s, nil
}

// fetch returns the block of the advertisement adCid from the publisher pub.
func (f *publisherFetcher) fetch(ctx context.Context, pub peer.AddrInfo, adCid cid.Cid) ([]byte, error) {
	e := f.entry(pub.ID)
	select {
	case e.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-e.sem }()

	s, err := f.syncer(e, pub)
	if err != nil {
		return nil, fmt.Errorf("cannot reach publisher: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*f.timeout)
	defer cancel()
	ctx, err = ipnisync.CtxWithCidSchema(ctx, ipnisync.CidSchemaAdvertisement)
	if err != nil {
		return nil, err
	}
	if err = s.Sync(ctx, adCid, selectorparse.CommonSelector_MatchPoint); err != nil {
		return nil, err
	}
	f.blocksMu.Lock()
	data, ok := f.blocks[adCid]
	delete(f.blocks, adCid)
	f.blocksMu.Unlock()
	if !ok {
		return nil, errors.New("publisher returned no block")
	}
	return data, nil
}

// fetcher reads an advertisement from the CAR mirror first, and from its
// publisher only when the mirror doesn't have it.
type fetcher struct {
	mirror carMirror // nil without a mirror
	pubs   *publisherFetcher
}

func (f *fetcher) fetch(ctx context.Context, pub *peer.AddrInfo, adCid cid.Cid) ([]byte, string, error) {
	var mirrorErr error
	if f.mirror != nil {
		data, err := f.mirror.read(ctx, adCid)
		if err == nil {
			return data, sourceMirror, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			// An unusable mirror file: try the publisher, and report both
			// errors if that fails too.
			mirrorErr = err
		}
	}
	if pub == nil || len(pub.Addrs) == 0 {
		if mirrorErr != nil {
			return nil, "", fmt.Errorf("mirror: %w; no publisher address", mirrorErr)
		}
		return nil, "", errors.New("not in mirror, and no publisher address")
	}
	data, err := f.pubs.fetch(ctx, *pub, adCid)
	if err != nil {
		if mirrorErr != nil {
			return nil, "", fmt.Errorf("mirror: %v; publisher: %w", mirrorErr, err)
		}
		return nil, "", fmt.Errorf("publisher: %w", err)
	}
	return data, sourcePublisher, nil
}
