package main

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// liveView redraws a full-screen view of the scan in the terminal: overall
// progress, what each worker is reading, and the findings as they come.
type liveView struct {
	out *os.File
}

// newLiveView returns a live view on stdout, or nil when stdout is not a
// terminal.
func newLiveView() *liveView {
	if _, _, ok := termSize(os.Stdout); !ok {
		return nil
	}
	return &liveView{out: os.Stdout}
}

// open switches to the terminal's alternate screen, and close back, so the
// shell's screen is left as it was.
func (v *liveView) open()  { _, _ = v.out.WriteString("\x1b[?1049h\x1b[?25l") }
func (v *liveView) close() { _, _ = v.out.WriteString("\x1b[?25h\x1b[?1049l") }

func (v *liveView) size() (int, int) {
	width, height, ok := termSize(v.out)
	if !ok || width == 0 || height == 0 {
		return 120, 40
	}
	return width, height
}

func (v *liveView) draw(s *scanner) {
	width, height := v.size()
	lines := s.screen(width, height)
	var b strings.Builder
	b.WriteString("\x1b[H")
	for i, l := range lines {
		b.WriteString(fit(l, width))
		b.WriteString("\x1b[K")
		if i < len(lines)-1 {
			b.WriteString("\r\n")
		}
	}
	b.WriteString("\x1b[J")
	_, _ = v.out.WriteString(b.String())
}

// screen lays out the live view in at most height lines.
func (s *scanner) screen(width, height int) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()

	statuses := map[string]int{}
	for _, p := range s.provs {
		statuses[p.Status]++
	}
	ads := s.adsRead.Load()
	rate := float64(ads) / now.Sub(s.started).Seconds()

	var top []string
	depth := "to genesis"
	if s.roundLimit > 0 {
		depth = "≤ " + num(s.roundLimit)
	}
	top = append(top, fmt.Sprintf("%s   running %s   round %s, depth %s   %.1f ads/s",
		bold("scan_signatures"), now.Sub(s.started).Round(time.Second), s.roundString(), depth, rate))
	top = append(top, fmt.Sprintf("ads read %s: mirror %s, publisher %s   fetch errors %s",
		num(int(ads)), num(int(s.fromMirror.Load())), num(int(s.fromPub.Load())), num(int(s.fetchErrs.Load()))))
	top = append(top, "chains "+num(len(s.provs))+": "+statusLine(statuses))
	top = append(top, "findings: "+s.findingsLine())

	// Busy workers, in worker order.
	var busy []int
	for w, wi := range s.workerInfo {
		if !wi.Idle {
			busy = append(busy, w)
		}
	}
	workerRows := []string{dim(fmt.Sprintf("%4s  %-14s %-14s %10s %10s %8s  %-9s  %s", "#", "chain", "publisher", "depth", "this round", "rate", "source", "fetch"))}
	for _, w := range busy {
		wi := s.workerInfo[w]
		r := float64(wi.BatchRead) / now.Sub(wi.BatchStart).Seconds()
		fetch := ""
		if !wi.FetchStart.IsZero() {
			if d := now.Sub(wi.FetchStart); d > 2*time.Second {
				fetch = yellow(fmt.Sprintf("waiting %s", d.Round(time.Second)))
			}
		}
		workerRows = append(workerRows, fmt.Sprintf("%4d  %-14s %-14s %10s %10s %6.1f/s  %-9s  %s",
			w, short(wi.Provider), short(wi.Publisher), num(wi.Scanned), num(wi.BatchRead), r, wi.Source, fetch))
	}

	// Chains with findings, most findings first.
	var withFindings []*provState
	for _, p := range s.provs {
		if len(p.Findings) > 0 {
			withFindings = append(withFindings, p)
		}
	}
	sort.Slice(withFindings, func(i, j int) bool { return total(withFindings[i].Findings) > total(withFindings[j].Findings) })
	chainRows := []string{dim(fmt.Sprintf("%-14s %-14s %10s  %-11s  %s", "chain", "publisher", "depth", "status", "findings"))}
	for _, p := range withFindings {
		chainRows = append(chainRows, fmt.Sprintf("%-14s %-14s %10s  %-11s  %s", short(p.Provider), short(p.Publisher), num(p.Scanned), p.Status, red(mapString(p.Findings))))
	}
	if len(withFindings) == 0 {
		chainRows = append(chainRows, green("none so far"))
	}

	findingRows := []string{dim(fmt.Sprintf("%-8s  %-17s  %-14s %-14s %-14s %10s  %-9s  %s", "time", "kind", "chain", "ad provider", "signer", "depth", "source", "advertisement"))}
	for i := len(s.recent) - 1; i >= 0; i-- {
		f := s.recent[i]
		adProv := short(f.AdProvider)
		if f.AdProvider == f.ChainProvider {
			adProv = "same"
		}
		t := f.Time
		if parsed, err := time.Parse(time.RFC3339, f.Time); err == nil {
			t = parsed.Local().Format("15:04:05")
		}
		signer := short(f.Signer)
		if f.Record != "" {
			signer = short(f.Signer) + " for " + short(f.Record)
		}
		findingRows = append(findingRows, fmt.Sprintf("%-8s  %s  %-14s %-14s %-14s %10s  %-9s  %s",
			t, red(fmt.Sprintf("%-17s", f.Kind)), short(f.ChainProvider), adProv, signer, num(f.Depth), f.Source, shortCid(f.AdCid)))
	}
	if len(s.recent) == 0 {
		findingRows = append(findingRows, green("none so far"))
	}

	footer := dim("Ctrl-C stops and saves; the same command resumes. Results in " + s.outDir + ": findings.jsonl, summary.txt")

	// Fit the sections into the screen: the top lines and the footer always,
	// then workers and chains with findings up to a share of the rest, and the
	// latest findings in what remains.
	free := height - len(top) - 1 - 3*2 // three section titles with a blank line each
	workerRows = clip(workerRows, max(3, free*2/5))
	free -= len(workerRows)
	chainRows = clip(chainRows, max(3, free/3))
	free -= len(chainRows)
	findingRows = clip(findingRows, max(2, free))

	lines := append([]string{}, top...)
	lines = append(lines, "", section(fmt.Sprintf("workers: %d busy of %d", len(busy), s.workers), width))
	lines = append(lines, workerRows...)
	lines = append(lines, "", section(fmt.Sprintf("chains with findings: %d", len(withFindings)), width))
	lines = append(lines, chainRows...)
	lines = append(lines, "", section("latest findings, newest first", width))
	lines = append(lines, findingRows...)
	if len(lines) > height-1 {
		lines = lines[:height-1]
	}
	return append(lines, footer)
}

func (s *scanner) findingsLine() string {
	if len(s.findCount) == 0 {
		return green("none so far")
	}
	var parts []string
	for _, k := range sortedKeys(s.findCount) {
		parts = append(parts, red(fmt.Sprintf("%s %s in %d chains", k, num(s.findCount[k]), len(s.findProvs[k]))))
	}
	return strings.Join(parts, "   ")
}

func statusLine(statuses map[string]int) string {
	order := []string{statusPending, statusGenesis, statusJoined, statusUnavailable, statusFailed, statusUndecodable, statusNoHead}
	var parts []string
	for _, st := range order {
		n, ok := statuses[st]
		if !ok {
			continue
		}
		part := fmt.Sprintf("%s %s", st, num(n))
		switch st {
		case statusGenesis, statusJoined:
			part = green(part)
		case statusUnavailable:
			part = yellow(part)
		case statusFailed, statusUndecodable:
			part = red(part)
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, "   ")
}

// clip keeps at most n rows; the last one says how many were left out.
func clip(rows []string, n int) []string {
	if len(rows) <= n {
		return rows
	}
	if n < 2 {
		return rows[:n]
	}
	return append(rows[:n-1], dim(fmt.Sprintf("… %d more", len(rows)-n+1)))
}

func section(title string, width int) string {
	line := "── " + title + " "
	if pad := width - utf8.RuneCountInString(line); pad > 0 {
		line += strings.Repeat("─", pad)
	}
	return bold(line)
}

// short abbreviates a peer ID to its last 12 characters.
func short(id string) string {
	if len(id) <= 14 {
		return id
	}
	return "…" + id[len(id)-12:]
}

// shortCid abbreviates a CID to its last 20 characters.
func shortCid(c string) string {
	if len(c) <= 21 {
		return c
	}
	return "…" + c[len(c)-20:]
}

// num formats n with thousands separators.
func num(n int) string {
	s := fmt.Sprint(n)
	if n < 0 {
		return s
	}
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	return b.String()
}

func bold(s string) string   { return "\x1b[1m" + s + "\x1b[0m" }
func dim(s string) string    { return "\x1b[2m" + s + "\x1b[0m" }
func red(s string) string    { return "\x1b[31m" + s + "\x1b[0m" }
func green(s string) string  { return "\x1b[32m" + s + "\x1b[0m" }
func yellow(s string) string { return "\x1b[33m" + s + "\x1b[0m" }

// fit cuts a line to width visible characters, not counting escape
// sequences.
func fit(s string, width int) string {
	var b strings.Builder
	visible := 0
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			j := strings.IndexByte(s[i:], 'm')
			if j < 0 {
				break
			}
			b.WriteString(s[i : i+j+1])
			i += j + 1
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if visible >= width {
			i += size
			continue
		}
		b.WriteRune(r)
		visible++
		i += size
	}
	b.WriteString("\x1b[0m")
	return b.String()
}
