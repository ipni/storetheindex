// scan_signatures walks the advertisement chains of the providers an indexer knows
// and reports advertisements that are not signed by their provider.
//
// It is an example scanner for a one-off check, not a tool for daily use.
//
// The scan goes in rounds of increasing depth: first every provider's chain is
// read down to the first depth limit from its head, then every chain not yet
// finished down to the next limit, and so on. A chain is finished when it
// reaches its first advertisement, or an advertisement already read for
// another provider. Each advertisement is read from the CAR mirror first, and
// from its publisher only when the mirror doesn't have it.
//
// Results are written as the scan goes, into the output directory:
//   - findings.jsonl: one JSON line per problem found;
//   - summary.txt: counts, and the chains with findings;
//   - state.json: where each provider's walk is, to resume the scan;
//   - seen.txt: the advertisements read, so shared chains are read once.
//
// Run it again with the same output directory to resume. Run it with -report
// to print the summary of a scan, running or stopped.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ipfs/go-cid"
	logging "github.com/ipfs/go-log/v2"
	"github.com/ipni/go-libipni/find/client"
	"github.com/ipni/go-libipni/find/model"
)

func main() {
	indexer := flag.String("indexer", "", "base URL of an indexer's find API; providers are listed from <indexer>/providers")
	providersFile := flag.String("providers-file", "", "JSON file with the output of /providers, instead of -indexer")
	mirror := flag.String("mirror", "", "base URL of a CAR mirror, read before any publisher (optional)")
	mirrorCompress := flag.String("mirror-compress", "gzip", "compression of the CAR mirror files")
	mirrorConfig := flag.String("mirror-config", "", "storetheindex config file whose CAR mirror to read, from local disk on an indexer box; instead of -mirror")
	outDir := flag.String("out", "scan-signatures-out", "output directory; an existing scan in it is resumed")
	depths := flag.String("depths", "10,100,1000,10000,100000,0", "depth limit of each round, counted from each chain's head; 0 means no limit")
	step := flag.Int("step", 0, "instead of -depths, rounds of step more advertisements each (step, 2*step, ...) until every chain is done")
	workers := flag.Int("workers", 64, "providers scanned at once")
	perPublisher := flag.Int("per-publisher", 1, "fetches at once from one publisher; only matters for a publisher that serves several chains, since a chain is read one advertisement at a time")
	timeout := flag.Duration("timeout", 30*time.Second, "timeout of one fetch from a publisher")
	progress := flag.Duration("progress", 30*time.Second, "how often to write the summary and state, and to print progress without the live view")
	live := flag.Bool("live", true, "show a live full-screen view when stdout is a terminal")
	refresh := flag.Duration("refresh", time.Second, "how often to redraw the live view")
	only := flag.String("only", "", "comma-separated provider IDs to scan, for a test run")
	report := flag.Bool("report", false, "print the summary of the scan in -out, and exit")
	flag.Parse()

	if *report {
		if err := reportFromDir(*outDir); err != nil {
			fatal(err)
		}
		return
	}
	var view *liveView
	if *live {
		view = newLiveView()
	}
	if view != nil {
		// Library logs would scribble over the live view: write them to a
		// file instead.
		if err := os.MkdirAll(*outDir, 0o755); err != nil {
			fatal(err)
		}
		logging.SetupLogging(logging.Config{Format: logging.PlaintextOutput, Level: logging.LevelError, File: filepath.Join(*outDir, "scan.log")})
	} else {
		logging.SetAllLoggers(logging.LevelError)
	}

	limits, err := parseDepths(*depths)
	if err != nil {
		fatal(err)
	}

	f := &fetcher{}
	if *mirror != "" && *mirrorConfig != "" {
		fatal(errors.New("give -mirror or -mirror-config, not both"))
	}
	if *mirrorConfig != "" {
		if f.mirror, err = newLocalMirror(*mirrorConfig); err != nil {
			fatal(fmt.Errorf("mirror: %w", err))
		}
	}
	if *mirror != "" {
		var hm *mirrorReader
		if hm, err = newMirrorReader(*mirror, *mirrorCompress, *workers); err != nil {
			fatal(fmt.Errorf("mirror: %w", err))
		}
		f.mirror = hm
	}
	if f.pubs, err = newPublisherFetcher(*timeout, *perPublisher); err != nil {
		fatal(err)
	}
	defer f.pubs.close()

	s, err := newScanner(*outDir, f, *workers)
	if err != nil {
		fatal(err)
	}
	defer s.close()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	s.provs, err = loadState(*outDir)
	if err != nil {
		fatal(err)
	}
	if s.provs == nil {
		infos, err := listProviders(ctx, *indexer, *providersFile)
		if err != nil {
			fatal(err)
		}
		s.provs = newStates(infos, *only)
		fmt.Fprintf(os.Stderr, "starting a new scan of %d providers into %s\n", len(s.provs), *outDir)
	} else {
		fmt.Fprintf(os.Stderr, "resuming the scan in %s: %d providers, %d advertisements already read\n", *outDir, len(s.provs), len(s.seen))
	}

	if view != nil {
		view.open()
	}
	s.run(ctx, limits, *step, *progress, *refresh, view)
	if view != nil {
		view.close()
	}
	if ctx.Err() != nil {
		fmt.Fprintln(os.Stderr, "stopped; run again with the same -out to resume")
	}
	if err := reportFromDir(*outDir); err != nil {
		fatal(err)
	}
}

func parseDepths(s string) ([]int, error) {
	var out []int
	for _, part := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n < 0 {
			return nil, fmt.Errorf("invalid depth %q", part)
		}
		out = append(out, n)
	}
	return out, nil
}

func loadState(outDir string) ([]*provState, error) {
	data, err := os.ReadFile(filepath.Join(outDir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var provs []*provState
	return provs, json.Unmarshal(data, &provs)
}

func listProviders(ctx context.Context, indexer, file string) ([]*model.ProviderInfo, error) {
	switch {
	case file != "":
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		var infos []*model.ProviderInfo
		return infos, json.Unmarshal(data, &infos)
	case indexer != "":
		c, err := client.New(indexer)
		if err != nil {
			return nil, err
		}
		return c.ListProviders(ctx)
	default:
		return nil, errors.New("give -indexer or -providers-file")
	}
}

func newStates(infos []*model.ProviderInfo, only string) []*provState {
	want := map[string]bool{}
	for _, id := range strings.Split(only, ",") {
		if id = strings.TrimSpace(id); id != "" {
			want[id] = true
		}
	}
	var provs []*provState
	for _, info := range infos {
		id := info.AddrInfo.ID.String()
		if len(want) > 0 && !want[id] {
			continue
		}
		p := &provState{Provider: id, Status: statusPending}
		if info.Publisher != nil {
			p.Publisher = info.Publisher.ID.String()
			for _, a := range info.Publisher.Addrs {
				p.PublisherAddrs = append(p.PublisherAddrs, a.String())
			}
		}
		if info.LastAdvertisement == cid.Undef {
			p.Status = statusNoHead
		} else {
			p.Head = info.LastAdvertisement.String()
			p.Next = p.Head
		}
		provs = append(provs, p)
	}
	return provs
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "scan_signatures:", err)
	os.Exit(1)
}
