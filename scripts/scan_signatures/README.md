# scan_signatures

An example scanner, for a one-off check rather than daily use. It walks the
advertisement chains of every provider an indexer knows, and reports
advertisements that are not signed by their provider.

This tool was written entirely by AI (Claude Code, with Claude Opus 5.5) and
was not reviewed line by line by a human. Check its results before relying on
them.

## What it checks

For each advertisement:

- `foreign_signer`: validly signed, but by a key other than its provider's;
- `invalid_signature`: the signature doesn't verify;
- `ep_foreign_signer`: an extended provider record signed by a key other than
  that extended provider's (the record of the advertisement's own provider may
  be signed by the advertisement's signer);
- `ep_bad_record`: an extended provider record whose signature can't be read;
- `undecodable`: the block isn't a valid advertisement.

## How it scans

- **Rounds of increasing depth** (`-depths`, default `10,100,1000,10000,100000,0`):
  first every chain is read down to 10 advertisements from its head, then every
  chain not finished yet down to 100, and so on; `0` means to the end.
- **Fixed batches:** `-step 10000` instead runs rounds of 10000 more
  advertisements each (10000, 20000, ...) until every chain is done.
- **Finished chains** are left out of later rounds: a chain is finished when it
  reaches its first advertisement (`genesis`), or an advertisement already read
  for another provider (`joined`).
- **Mirror first:** each advertisement is read from the CAR mirror (`-mirror`)
  when it has it, and from the provider's publisher only otherwise.
- **Parallelism:** `-workers` chains are read at once. Within a chain the reads
  are sequential, since each advertisement gives the CID of the one before it.
  `-per-publisher` limits the fetches at once from a publisher that serves
  several chains.
- **Unreadable advertisements** are tried again in the next rounds, and the
  chain is marked `failed` after 3 attempts. Running the same command again
  resumes the scan and tries failed chains again.

## Results

Written into `-out` as the scan goes, so they can be read at any time:

- `findings.jsonl`: one JSON line per finding, with the chain's provider, the
  advertisement's provider and CID, its depth, its signer, and where it was read;
- `summary.txt`: counts, the chains with findings, and the chains that could
  not be read;
- `state.json`: where each chain's walk is;
- `seen.txt`: the advertisements read.

In a terminal, a live full-screen view shows the overall progress, what each
worker is reading (chain, depth, rate, a slow fetch), the chains with findings,
and the latest findings as they are found; library logs then go to `scan.log`.
Without a terminal, or with `-live=false`, a progress line is printed every
`-progress` instead. Stop with Ctrl-C and run the same
command again to resume. `-report` prints the summary of a scan in `-out`,
running or stopped.

## Example

```
go build -o scan_signatures ./scripts/scan_signatures
./scan_signatures -indexer https://<indexer> -mirror https://<indexer>/carmirror -out scan1
./scan_signatures -report -out scan1
```

`-only <provider IDs>` limits a run to some providers, for a test.

## Running on an indexer box

A chain is read one advertisement at a time, so the scan is bound by the round
trip of each read. Run it close to the data, on an indexer box:

- `-mirror-config <file>` reads the CAR mirror of a storetheindex config from
  local disk, as the indexer does, instead of over HTTP. A config with only
  `Version` and `Ingest.AdvertisementMirror` is enough, for example
  `{"Version": 2, "Ingest": {"AdvertisementMirror": {"MainMode": "read",
  "Main": {"Type": "local", "Local": {"BasePath": "<mirror dir>"},
  "Compress": "gzip"}}}}`. Read mode keeps the scanner from writing to the
  mirror.
  Mirror files may be readable by root only; run the scan as the user the
  indexer runs as.
- Advertisements not in the mirror (removals and advertisements without
  entries are not mirrored) come from their publishers, which are also closer
  from there.
- With at least as many `-workers` as chains, use `-depths 0`: one round with
  no limit. Rounds only make chains wait for the slowest one.

```
./scan_signatures -indexer https://<indexer> -mirror-config mirror-config.json \
  -out scan1 -depths 0 -workers 100
```

## Limits

- A chain is read one advertisement at a time, so a very long chain takes a
  long time at the end of the last round.
- Publishers that serve only the legacy libp2p protocol, without HTTP, can't be
  read; their advertisements are found only if the mirror has them.
- The walk starts at the last advertisement the indexer ingested. Since
  v0.15.0 an indexer stops ingesting a chain at an advertisement whose signer
  is not allowed, so such advertisements sit above that head and are not
  scanned. Watch the `not_allowed` value of the `ingest/adsigner` metric for
  them.
- A chain that joins another one (`joined`) is only as complete as that one;
  the summary lists joined chains whose shared part was not read to genesis.
