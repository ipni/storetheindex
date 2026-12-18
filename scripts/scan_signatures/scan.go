package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ipfs/go-cid"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipni/go-libipni/ingest/schema"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/record"
	"github.com/multiformats/go-multiaddr"
)

// Statuses of a provider's scan.
const (
	// statusPending: more advertisements to read.
	statusPending = "pending"
	// statusGenesis: the chain was read down to its first advertisement.
	statusGenesis = "genesis"
	// statusJoined: the chain reached an advertisement already read while
	// scanning another provider, so the rest of it is checked there (see
	// joinEnd).
	statusJoined = "joined"
	// statusUnavailable: the last advertisement could not be read; it is
	// tried again in the next round.
	statusUnavailable = "unavailable"
	// statusFailed: the advertisement could not be read in maxAttempts
	// rounds; the provider is not scanned further in this run, and is tried
	// again when the scan is resumed.
	statusFailed = "failed"
	// statusUndecodable: an advertisement could not be decoded, so its link
	// to the previous one is unknown.
	statusUndecodable = "undecodable"
	// statusNoHead: the indexer knows no advertisement for the provider.
	statusNoHead = "no_head"
)

// Kinds of findings.
const (
	// kindForeignSigner: the advertisement is validly signed, by a key other
	// than its provider's.
	kindForeignSigner = "foreign_signer"
	// kindInvalidSignature: the advertisement's signature doesn't verify.
	kindInvalidSignature = "invalid_signature"
	// kindEPForeignSigner: an extended provider record is signed by a key
	// other than that extended provider's. The record of the advertisement's
	// own provider may be signed by the advertisement's signer.
	kindEPForeignSigner = "ep_foreign_signer"
	// kindEPBadRecord: an extended provider record's signature can't be read.
	kindEPBadRecord = "ep_bad_record"
	// kindUndecodable: the block isn't a valid advertisement.
	kindUndecodable = "undecodable"
)

const maxAttempts = 3

// provState is the scan state of one provider: where its chain walk is.
type provState struct {
	Provider       string
	Publisher      string   `json:",omitempty"`
	PublisherAddrs []string `json:",omitempty"`
	Head           string   `json:",omitempty"`
	// Next is the next advertisement to read; empty once the walk ended.
	Next          string
	Scanned       int
	Status        string
	JoinedWith    string         `json:",omitempty"`
	Err           string         `json:",omitempty"`
	Attempts      int            `json:",omitempty"`
	FromMirror    int            `json:",omitempty"`
	FromPublisher int            `json:",omitempty"`
	Findings      map[string]int `json:",omitempty"`
}

func (p *provState) publisher() *peer.AddrInfo {
	if p.Publisher == "" {
		return nil
	}
	id, err := peer.Decode(p.Publisher)
	if err != nil {
		return nil
	}
	info := &peer.AddrInfo{ID: id}
	for _, a := range p.PublisherAddrs {
		if ma, err := multiaddr.NewMultiaddr(a); err == nil {
			info.Addrs = append(info.Addrs, ma)
		}
	}
	return info
}

// workerInfo is what one worker is doing.
type workerInfo struct {
	Provider  string
	Publisher string
	// BatchStart and BatchRead: when the worker started this chain in this
	// round, and how many advertisements it read since.
	BatchStart time.Time
	BatchRead  int
	Scanned    int
	Source     string
	// FetchStart is when the current fetch started; zero between fetches.
	FetchStart time.Time
	Idle       bool
}

const recentFindings = 200

// finding is one problem found in an advertisement, written to
// findings.jsonl as it is found.
type finding struct {
	Time          string
	Kind          string
	ChainProvider string
	AdProvider    string
	Signer        string `json:",omitempty"`
	Record        string `json:",omitempty"`
	AdCid         string
	Depth         int
	Source        string
	Publisher     string `json:",omitempty"`
	Err           string `json:",omitempty"`
}

type scanner struct {
	outDir  string
	fetcher *fetcher
	workers int

	mu    sync.Mutex
	provs []*provState
	// seen maps each advertisement read to the provider whose walk read it.
	seen     map[string]string
	seenFile *os.File
	seenW    *bufio.Writer
	findFile *os.File
	// findCount and findProvs count findings by kind, and distinct chain
	// providers with each kind.
	findCount map[string]int
	findProvs map[string]map[string]struct{}

	// workerInfo is what each worker is doing, for the live view.
	workerInfo []workerInfo
	// recent holds the latest findings, newest last, for the live view.
	recent []finding

	round      int
	rounds     int // 0 with -step: rounds go on until every chain is done
	roundLimit int
	started    time.Time
	adsRead    atomic.Int64
	fromMirror atomic.Int64
	fromPub    atomic.Int64
	fetchErrs  atomic.Int64
}

func newScanner(outDir string, f *fetcher, workers int) (*scanner, error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}
	s := &scanner{
		outDir:    outDir,
		fetcher:   f,
		workers:   workers,
		seen:      make(map[string]string),
		findCount: make(map[string]int),
		findProvs: make(map[string]map[string]struct{}),
	}
	if err := s.loadSeen(); err != nil {
		return nil, err
	}
	if err := s.loadFindings(); err != nil {
		return nil, err
	}
	var err error
	s.seenFile, err = os.OpenFile(filepath.Join(outDir, "seen.txt"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	s.seenW = bufio.NewWriter(s.seenFile)
	s.findFile, err = os.OpenFile(filepath.Join(outDir, "findings.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *scanner) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.seenW.Flush()
	_ = s.seenFile.Close()
	_ = s.findFile.Close()
}

func (s *scanner) loadSeen() error {
	f, err := os.Open(filepath.Join(s.outDir, "seen.txt"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if adCid, prov, ok := strings.Cut(sc.Text(), " "); ok {
			s.seen[adCid] = prov
		}
	}
	return sc.Err()
}

func (s *scanner) loadFindings() error {
	fs, err := readFindings(s.outDir)
	if err != nil {
		return err
	}
	for _, f := range fs {
		s.countFinding(f)
	}
	return nil
}

func (s *scanner) countFinding(f finding) {
	s.findCount[f.Kind]++
	if s.findProvs[f.Kind] == nil {
		s.findProvs[f.Kind] = make(map[string]struct{})
	}
	s.findProvs[f.Kind][f.ChainProvider] = struct{}{}
}

// report records a finding: in findings.jsonl at once, and in the counts.
func (s *scanner) report(p *provState, f finding) {
	f.Time = time.Now().UTC().Format(time.RFC3339)
	f.ChainProvider = p.Provider
	f.Publisher = p.Publisher
	line, _ := json.Marshal(f)
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.findFile.Write(append(line, '\n'))
	s.countFinding(f)
	s.recent = append(s.recent, f)
	if len(s.recent) > recentFindings {
		s.recent = s.recent[len(s.recent)-recentFindings:]
	}
	if p.Findings == nil {
		p.Findings = make(map[string]int)
	}
	p.Findings[f.Kind]++
}

// isPeer reports whether s names peer id. A peer ID can be written as a base58
// multihash (Qm..., 12D3KooW...) or as a CIDv1 with the libp2p-key codec
// (bafz...), so compare decoded IDs rather than strings.
func isPeer(s string, id peer.ID) bool {
	decoded, err := peer.Decode(s)
	return err == nil && decoded == id
}

// samePeer reports whether a and b name the same peer, in whatever form each
// is written.
func samePeer(a, b string) bool {
	id, err := peer.Decode(b)
	return err == nil && isPeer(a, id)
}

// check verifies the signature of the advertisement and of its extended
// provider records.
func (s *scanner) check(p *provState, adCid cid.Cid, ad *schema.Advertisement, source string) {
	base := finding{AdProvider: ad.Provider, AdCid: adCid.String(), Depth: p.Scanned, Source: source}
	signer, err := ad.VerifySignature()
	if err != nil {
		f := base
		f.Kind, f.Err = kindInvalidSignature, err.Error()
		s.report(p, f)
		return
	}
	if !isPeer(ad.Provider, signer) {
		f := base
		f.Kind, f.Signer = kindForeignSigner, signer.String()
		s.report(p, f)
	}
	if ad.ExtendedProvider == nil {
		return
	}
	for _, rec := range ad.ExtendedProvider.Providers {
		env, err := record.UnmarshalEnvelope(rec.Signature)
		var recSigner peer.ID
		if err == nil {
			recSigner, err = peer.IDFromPublicKey(env.PublicKey)
		}
		if err != nil {
			f := base
			f.Kind, f.Record, f.Err = kindEPBadRecord, rec.ID, err.Error()
			s.report(p, f)
			continue
		}
		if isPeer(rec.ID, recSigner) || (samePeer(rec.ID, ad.Provider) && recSigner == signer) {
			continue
		}
		f := base
		f.Kind, f.Record, f.Signer = kindEPForeignSigner, rec.ID, recSigner.String()
		s.report(p, f)
	}
}

// scanProvider reads the provider's chain from where it stopped until it has
// read limit advertisements from its head (0: no limit), reaches its first
// advertisement, or reaches one already read for another provider.
func (s *scanner) scanProvider(ctx context.Context, w int, p *provState, limit int) {
	pub := p.publisher()
	s.mu.Lock()
	s.workerInfo[w] = workerInfo{Provider: p.Provider, Publisher: p.Publisher, BatchStart: time.Now(), Scanned: p.Scanned}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.workerInfo[w].Idle = true
		s.workerInfo[w].FetchStart = time.Time{}
		s.mu.Unlock()
	}()
	for limit == 0 || p.Scanned < limit {
		if ctx.Err() != nil {
			return
		}
		s.mu.Lock()
		if p.Next == "" {
			p.Status = statusGenesis
			s.mu.Unlock()
			return
		}
		// An advertisement this provider read itself before a hard stop can be
		// in seen while state.json still points at it: read it again.
		if other, ok := s.seen[p.Next]; ok && other != p.Provider {
			p.Status, p.JoinedWith, p.Next = statusJoined, other, ""
			s.mu.Unlock()
			return
		}
		next := p.Next
		s.mu.Unlock()

		adCid, err := cid.Decode(next)
		if err != nil {
			s.mu.Lock()
			p.Status, p.Err = statusFailed, "invalid advertisement CID: "+err.Error()
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		s.workerInfo[w].FetchStart = time.Now()
		s.mu.Unlock()
		data, source, err := s.fetcher.fetch(ctx, pub, adCid)
		s.mu.Lock()
		s.workerInfo[w].FetchStart = time.Time{}
		s.mu.Unlock()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.fetchErrs.Add(1)
			s.mu.Lock()
			p.Attempts++
			p.Err = err.Error()
			p.Status = statusUnavailable
			if p.Attempts >= maxAttempts {
				p.Status = statusFailed
			}
			s.mu.Unlock()
			return
		}
		s.adsRead.Add(1)
		if source == sourceMirror {
			s.fromMirror.Add(1)
		} else {
			s.fromPub.Add(1)
		}

		ad, err := schema.BytesToAdvertisement(adCid, data)
		if err != nil {
			s.report(p, finding{Kind: kindUndecodable, AdCid: next, Depth: p.Scanned, Source: source, Err: err.Error()})
			s.mu.Lock()
			p.Status, p.Next = statusUndecodable, ""
			s.markSeenLocked(next, p.Provider)
			s.mu.Unlock()
			return
		}
		s.check(p, adCid, &ad, source)

		s.mu.Lock()
		s.markSeenLocked(next, p.Provider)
		p.Scanned++
		p.Attempts, p.Err, p.Status = 0, "", statusPending
		wi := &s.workerInfo[w]
		wi.BatchRead++
		wi.Scanned = p.Scanned
		wi.Source = source
		if source == sourceMirror {
			p.FromMirror++
		} else {
			p.FromPublisher++
		}
		if ad.PreviousID == nil {
			p.Status, p.Next = statusGenesis, ""
			s.mu.Unlock()
			return
		}
		p.Next = ad.PreviousID.(cidlink.Link).Cid.String()
		s.mu.Unlock()
	}
}

func (s *scanner) markSeenLocked(adCid, prov string) {
	s.seen[adCid] = prov
	_, _ = fmt.Fprintf(s.seenW, "%s %s\n", adCid, prov)
}

// run scans in rounds: in each round, every provider still to scan is read
// down to that round's depth limit, counted from its chain's head. The limits
// are depths, or with step > 0 step, 2*step, 3*step, ... until every chain is
// done. A limit of 0 means no limit. With a live view, it is redrawn every
// refresh; otherwise a progress line is printed every progress.
func (s *scanner) run(ctx context.Context, depths []int, step int, progress, refresh time.Duration, view *liveView) {
	s.started = time.Now()
	s.rounds = len(depths)
	if step > 0 {
		s.rounds = 0
	}
	s.workerInfo = make([]workerInfo, s.workers)
	for i := range s.workerInfo {
		s.workerInfo[i].Idle = true
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		cp := time.NewTicker(progress)
		defer cp.Stop()
		var redraw <-chan time.Time
		if view != nil {
			t := time.NewTicker(refresh)
			defer t.Stop()
			redraw = t.C
			view.draw(s)
		}
		for {
			select {
			case <-cp.C:
				s.checkpoint()
				if view == nil {
					fmt.Fprintln(os.Stderr, s.progressLine())
				}
			case <-redraw:
				view.draw(s)
			case <-stop:
				return
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
		s.checkpoint()
	}()

	// A resumed scan tries again the chains that failed in an earlier run.
	s.mu.Lock()
	for _, p := range s.provs {
		if p.Status == statusFailed {
			p.Status, p.Attempts = statusPending, 0
		}
	}
	s.mu.Unlock()

	for i := 0; ; i++ {
		var limit int
		if step > 0 {
			limit = step * (i + 1)
		} else if i < len(depths) {
			limit = depths[i]
		} else {
			break
		}
		s.mu.Lock()
		s.round, s.roundLimit = i+1, limit
		var todo []*provState
		for _, p := range s.provs {
			if p.Status == statusPending || p.Status == statusUnavailable {
				todo = append(todo, p)
			}
		}
		s.mu.Unlock()
		if len(todo) == 0 {
			break
		}
		if view == nil {
			fmt.Fprintf(os.Stderr, "round %s: depth limit %s, %d providers to scan\n", s.roundString(), limitString(limit), len(todo))
		}

		work := make(chan *provState)
		var wg sync.WaitGroup
		for w := range s.workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for p := range work {
					s.scanProvider(ctx, w, p, limit)
				}
			}()
		}
	feed:
		for _, p := range todo {
			select {
			case work <- p:
			case <-ctx.Done():
				break feed
			}
		}
		close(work)
		wg.Wait()
		s.checkpoint()
		if view == nil {
			fmt.Fprintln(os.Stderr, s.progressLine())
		}
		if ctx.Err() != nil {
			return
		}
	}
}

// roundString is "3/6", or "3" when rounds go on until every chain is done.
func (s *scanner) roundString() string {
	if s.rounds == 0 {
		return fmt.Sprint(s.round)
	}
	return fmt.Sprintf("%d/%d", s.round, s.rounds)
}

// checkpoint writes the state and the summary, so that results can be read
// while the scan runs, and the scan resumed after it stops.
func (s *scanner) checkpoint() {
	s.mu.Lock()
	_ = s.seenW.Flush()
	state, _ := json.MarshalIndent(s.provs, "", " ")
	sum := s.summaryLocked()
	s.mu.Unlock()
	_ = writeFileAtomic(filepath.Join(s.outDir, "state.json"), state)
	_ = writeFileAtomic(filepath.Join(s.outDir, "summary.txt"), []byte(sum))
}

func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func limitString(limit int) string {
	if limit == 0 {
		return "none (to genesis)"
	}
	return fmt.Sprint(limit)
}
