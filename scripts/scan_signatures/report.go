package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// readFindings reads the findings written so far.
func readFindings(outDir string) ([]finding, error) {
	f, err := os.Open(filepath.Join(outDir, "findings.jsonl"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []finding
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var fd finding
		if err := json.Unmarshal(sc.Bytes(), &fd); err == nil {
			out = append(out, fd)
		}
	}
	return out, sc.Err()
}

// progressLine is the one-line progress report printed while scanning.
func (s *scanner) progressLine() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	statuses := map[string]int{}
	for _, p := range s.provs {
		statuses[p.Status]++
	}
	elapsed := time.Since(s.started).Round(time.Second)
	rate := float64(s.adsRead.Load()) / time.Since(s.started).Seconds()
	var finds []string
	for _, k := range sortedKeys(s.findCount) {
		finds = append(finds, fmt.Sprintf("%s=%d (%d providers)", k, s.findCount[k], len(s.findProvs[k])))
	}
	if len(finds) == 0 {
		finds = []string{"none"}
	}
	return fmt.Sprintf("%s round %s (limit %s) | providers %d: %s | ads read %d (mirror %d, publisher %d, %.1f/s), fetch errors %d | findings: %s",
		elapsed, s.roundString(), limitString(s.roundLimit), len(s.provs), mapString(statuses),
		s.adsRead.Load(), s.fromMirror.Load(), s.fromPub.Load(), rate, s.fetchErrs.Load(), strings.Join(finds, ", "))
}

// summaryLocked is the full report written to summary.txt.
func (s *scanner) summaryLocked() string {
	return summarize(s.provs, s.findCount, s.findProvs, fmt.Sprintf("round %s, depth limit %s", s.roundString(), limitString(s.roundLimit)))
}

func summarize(provs []*provState, findCount map[string]int, findProvs map[string]map[string]struct{}, header string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "scan_signatures summary, %s, at %s\n\n", header, time.Now().UTC().Format(time.RFC3339))

	statuses := map[string]int{}
	var scanned, mirror, pub int
	for _, p := range provs {
		statuses[p.Status]++
		scanned += p.Scanned
		mirror += p.FromMirror
		pub += p.FromPublisher
	}
	fmt.Fprintf(&b, "Providers: %d (%s)\n", len(provs), mapString(statuses))
	fmt.Fprintf(&b, "Advertisements read: %d (mirror %d, publisher %d)\n\n", scanned, mirror, pub)

	fmt.Fprintln(&b, "Findings:")
	if len(findCount) == 0 {
		fmt.Fprintln(&b, "  none")
	}
	for _, k := range sortedKeys(findCount) {
		fmt.Fprintf(&b, "  %-18s %d advertisements, %d chains\n", k, findCount[k], len(findProvs[k]))
	}

	var withFindings []*provState
	for _, p := range provs {
		if len(p.Findings) > 0 {
			withFindings = append(withFindings, p)
		}
	}
	sort.Slice(withFindings, func(i, j int) bool { return total(withFindings[i].Findings) > total(withFindings[j].Findings) })
	if len(withFindings) > 0 {
		fmt.Fprintln(&b, "\nChains with findings (details in findings.jsonl):")
		for _, p := range withFindings {
			fmt.Fprintf(&b, "  %s publisher=%s scanned=%d status=%s findings: %s\n", p.Provider, p.Publisher, p.Scanned, p.Status, mapString(p.Findings))
		}
	}

	var failed []*provState
	for _, p := range provs {
		if p.Status == statusFailed || p.Status == statusUnavailable {
			failed = append(failed, p)
		}
	}
	if len(failed) > 0 {
		fmt.Fprintf(&b, "\nNot readable (%d), scanned this far:\n", len(failed))
		for _, p := range failed {
			fmt.Fprintf(&b, "  %s scanned=%d status=%s next=%s err=%s\n", p.Provider, p.Scanned, p.Status, p.Next, p.Err)
		}
	}

	// A joined chain is only as complete as the chain it joined.
	byProvider := make(map[string]*provState, len(provs))
	for _, p := range provs {
		byProvider[p.Provider] = p
	}
	var joinedOpen []string
	for _, p := range provs {
		if p.Status != statusJoined {
			continue
		}
		if end := joinEnd(p, byProvider); end.Status != statusGenesis {
			joinedOpen = append(joinedOpen, fmt.Sprintf("  %s joined %s, which ends at %s (status=%s)\n", p.Provider, p.JoinedWith, end.Provider, end.Status))
		}
	}
	if len(joinedOpen) > 0 {
		fmt.Fprintf(&b, "\nJoined chains not read to genesis (%d):\n", len(joinedOpen))
		for _, l := range joinedOpen {
			b.WriteString(l)
		}
	}
	return b.String()
}

// reportFromDir prints the summary of a scan from its output directory, while
// it runs or after it stopped.
func reportFromDir(outDir string) error {
	data, err := os.ReadFile(filepath.Join(outDir, "state.json"))
	if err != nil {
		return err
	}
	var provs []*provState
	if err = json.Unmarshal(data, &provs); err != nil {
		return err
	}
	fs, err := readFindings(outDir)
	if err != nil {
		return err
	}
	count := map[string]int{}
	provsByKind := map[string]map[string]struct{}{}
	for _, f := range fs {
		count[f.Kind]++
		if provsByKind[f.Kind] == nil {
			provsByKind[f.Kind] = map[string]struct{}{}
		}
		provsByKind[f.Kind][f.ChainProvider] = struct{}{}
	}
	fmt.Print(summarize(provs, count, provsByKind, "from "+outDir))
	return nil
}

func total(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

func sortedKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func mapString(m map[string]int) string {
	var parts []string
	for _, k := range sortedKeys(m) {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
}

// joinEnd follows a joined chain through the chains it joined and returns the
// last one: the chain whose status says whether the shared tail was read to
// genesis.
func joinEnd(p *provState, byProvider map[string]*provState) *provState {
	for i := 0; p.Status == statusJoined && i < len(byProvider); i++ {
		next, ok := byProvider[p.JoinedWith]
		if !ok {
			break
		}
		p = next
	}
	return p
}
