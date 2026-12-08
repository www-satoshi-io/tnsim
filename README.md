# tnsim — a simulated Teranode transaction feed

![The built-in control page during a four-step run: target, generated and fetched transactions per second, the run's progress and the latest blocks](docs/control-page.png)

`tnsim` produces what an indexer reads from a [Teranode](https://github.com/bsv-blockchain/teranode) v0.16.1, for a
synthetic regtest chain, at a transaction rate you choose. It was written to load-test an Electrum indexer
beyond what a real test node could deliver, and has been verified on its own to 1,000,000 transactions per second.

It is one static Go binary. It skips everything a node does that an indexer never sees: validation, the UTXO store and
block assembly.

**What it produces**

| Interface | As on a Teranode v0.16.1 |
|---|---|
| Kafka topic `txmeta` | the validator's ADD records (v1 batches of up to 1,024, key = first txid) |
| Websocket `/connection/websocket` | Centrifuge channels `subtree` and `block` (same library and channel layout as the asset server) |
| Asset HTTP API `/api/v1/…` | `bestblockheader[/json]`, `service/heights`, `header/:hash[/json]`, `headers_from_common_ancestor/:hash[/json]`, `blockstats`, `subtree/:hash`, `POST subtree/:hash/txs`, `tx/:hash`, `block/:hash`, `subtree_data/:hash`; also `/v1/policy`, `/health`, `/alive` |
| Archive files | the block persister's `blockstore/<last 2 hex>/<hash>.block` (+ `.sha256`) and `subtreestore/<first 2 hex>/<hash>.subtree` / `.subtreeData` |

**What it is not.** It is not a node. The transactions are well-formed and chained (real txids, real previous outputs),
but their unlocking scripts are filler: an indexer that executes no scripts cannot tell them from signed ones, and any
real node rejects them. The chain is regtest. Neither port has authentication. Run it on a private network only.

**Give it a Kafka broker of its own.** With `-kafka` it creates the topic `txmeta` if missing and writes its synthetic
records there. Pointed at a broker that a real Teranode uses, it would feed that node's consumers transactions that do
not exist. The compose example starts a separate broker for this reason.

## Quick start

Build (Go 1.24 or newer) and check, or install with `go install github.com/www-satoshi-io/tnsim@latest`:

```sh
make build        # ./tnsim
make test         # golden checks against captures from a real Teranode, unit tests
make selftest     # short loads on 127.0.0.1 (sets A and D), every transaction and block verified
make usedup-test  # chains running out of value: worn ones are retired, a load ends itself cleanly
```

Run a simulator without Kafka and send it a load:

```sh
./tnsim -data /tmp/tnsim/archive -state /tmp/tnsim/state        # listens on 127.0.0.1:8090
curl -X POST 'http://127.0.0.1:8090/sim/run?ramp=50000:60&set=A'     # 50,000 tx/s for 60 s
curl http://127.0.0.1:8090/sim/phase                                 # counters; "phase": "idle" when done
```

With its own Kafka broker, in containers (needs only Docker):

```sh
docker compose -f deploy/docker-compose.yml up -d --build
curl -X POST 'http://127.0.0.1:8090/sim/run?ramp=100000:240,200000:240,300000:240&set=B'
```

The comments in `deploy/docker-compose.yml` say what to point the indexer at and how to open the ports to another host.

## Control page

Open `http://127.0.0.1:8090/sim/` in a browser (the root address redirects there). The page is built into the binary and
loads nothing from anywhere else, so it works on a network without internet access.

- **New run**: pick the workload, list the steps, set the block interval and, if wanted, the node behaviour after each
  block; the page shows how many transactions and how much archive the run will produce before you start it.
  "Stop the load" ends a run early.
- **Live view**: the target rate, the rate generated and the rate the client under test fetched, as tiles and as a chart
  of the last 5, 15 or 60 minutes, the progress of the run, and the latest blocks. The simulator keeps one sample per
  second for the last hour, so the chart survives a reload and every viewer sees the same.

The page has no login, like the rest of the port: anyone who can reach it can start a load. That is why the simulator
listens on `127.0.0.1` unless told otherwise; with `-listen <address>:8090` on a private network it logs a warning at
start. Two checks keep web pages of other sites from starting a load through a browser that can reach the simulator:
a request to change something (`POST /sim/…`) is refused when it comes from another site's page, and it is accepted
only at an IP address or `localhost`. To send such requests to a host name, start the simulator with
`-allow-host <name>`.

## A run

A run is a ramp: a list of `<tx/s>:<seconds>` steps. During the run a block is cut every block interval (60 s by
default); after the last step the simulator closes the open block, waits until the archive is complete, saves its state
and returns to `idle`. Start a run with `POST /sim/run` or with `-ramp` on the command line.

Four workloads are available as chain sets, chosen per run with `set`:

| Set | Flag | Shape |
|---|---|---|
| A | `-chains-a` (default 64,000) | all chains pay to `-addresses-a` addresses (default 2): two very busy addresses, the shape of a transaction blaster |
| B | `-chains-b` (default 0) | one address per chain |
| C | `-chains-c` (default 0) | a new address for every transaction |
| D | `-chains-d` (default 0) | one address per chain, and every transaction leaves a second output of 1 satoshi unspent at a new address: the unspent set grows by one output per transaction |

Every transaction has one input and one P2PKH output, is 192 bytes long and pays a fee of 22 satoshis; each spends the
previous transaction of its chain. In sets A, B and C the unspent set therefore stays as small as the number of
chains. Set D is the workload that grows it: its transactions have a second P2PKH output that nothing ever spends
(226 bytes, the same fee). The number of chains in use follows the rate: `-chains-per-ktps` chains per 1,000 tx/s
(default 640), bounded by the set. All chains are funded once, in blocks 1 and 2 of a new chain.

## Control API

All on the asset port.

| Route | Purpose |
|---|---|
| `POST /sim/run?ramp=…` | start a run; 409 while another is in progress |
| `POST /sim/stop` | end the load now: the open block is closed and the simulator goes idle |
| `GET /sim/` | the control page |
| `GET /sim/phase` | the counters below plus `phase` (`start`, `idle`, `load` or `flush`), the server's time `now`, and `run`: the run in progress or the last one (set, steps, step in progress, start, and at the end its transactions and seconds) |
| `GET /sim/info` | version, settings and chain sets of this simulator |
| `GET /sim/history?since=<unix seconds>` | one row per second of the last hour: time, target, generated, fetched by `POST subtree/:hash/txs`, height |
| `GET /sim/blocks?n=20` | the latest blocks: height, hash, transactions, size, subtrees, time, archive written or not |
| `GET /sim/stats` | the counters without the phase |
| `POST /sim/cut` | cut a block now |
| `GET /sim/tx/:hash/hex` | a transaction still held in memory, as hex |

Parameters of `/sim/run`:

| Parameter | Meaning | Default |
|---|---|---|
| `ramp` | `<tx/s>:<seconds>[,…]`; a rate of 0 is a pause | required |
| `set` | `A`, `B`, `C` or `D` | `A` |
| `interval` | block interval, at least `1s` | `-block-interval` |
| `persist_base`, `persist_per_mtx` | the archive becomes visible (`block_persister_height` rises) this long after a block's header: fixed part plus a part per million transactions | `3s`, `700ms` |
| `dip_secs`, `dip_frac` | after each block the feed runs at `dip_frac` of the rate for `dip_secs` seconds | off, `0.28` |
| `slow_secs`, `slow_min`, `slow_max` | after each block `POST subtree/:hash/txs` answers take `slow_min`…`slow_max` for `slow_secs` seconds | off, `600ms`, `1500ms` |
| `post_std=1` | `POST subtree/:hash/txs` always answers standard format | off |

A setting given on one run stays in force for later runs until it is given again; `post_std` applies to its own run only.

Counters (`/sim/phase`): `rate_target`, `active_chains`, `generated`, `subtrees`, `blocks`, `height`, `persisted`,
`behind` (times a generator fell more than a second behind its schedule and dropped the gap), `topups` (block cuts
that had to complete the subtree in progress with extra transactions), `chains_retired` (chains that got down to
their reserve and were taken out of use), `kafka_records`,
`kafka_errors`, `post_requests`, `post_txs`, `post_missing`, `post_seconds`, `get_tx`, `get_tx_missing`,
`get_subtree`, `polls`, `bytes_out`, `queue_in`, `queue_index`, `uptime_s`. While something moves, the log has one
line every 10 seconds.

## Flags

`tnsim -h` prints the full list. The ones that shape a deployment:

| Flag | Default | Meaning |
|---|---|---|
| `-listen` | `127.0.0.1:8090`, or `$TNSIM_LISTEN` | asset HTTP, websocket and control page address (no login: open it only to a private network). The container image sets `TNSIM_LISTEN=0.0.0.0:8090`: there the port mapping decides who gets in |
| `-allow-host` | none | host names at which `POST /sim/…` is accepted, comma-separated; IP addresses and `localhost` always are |
| `-kafka` | empty = no Kafka | brokers for the `txmeta` topic (created with `-kafka-partitions` 32 and `-kafka-retention-ms` 900000 if missing); a broker of its own, never one a real node uses |
| `-data` | empty = no files | archive root |
| `-state` | empty = not saved | chain state file; with it a restart continues the same chain |
| `-chains-a`, `-chains-b`, `-chains-c`, `-chains-d`, `-addresses-a` | 64000, 0, 0, 0, 2 | the chain sets; they are fixed once a chain exists, except that the last set can grow: set C while there is no set D, set D afterwards. Set D can be added to an existing chain |
| `-chain-value` | 10,000,000 | satoshis per chain at funding; must be more than a chain's reserve (see Known limits) |
| `-subtree-size` | 32768 | leaves per subtree, a power of two |
| `-block-interval` | `60s` | block interval during a run |
| `-keep-blocks` | 3 | persisted blocks whose transactions stay in memory |
| `-workers` | half the CPUs | generator goroutines |
| `-ramp`, `-set`, `-exit-after-run` | | start one run at once, and optionally exit after it: exit code 0 when the run ran to its end, 1 when it was cut short |

## How it models a node, and where it differs

- A block holds whole subtrees; the first carries the coinbase placeholder. A subtree still filling at the cut moves to
  the next block; if it sits behind complete ones it is given up to a second to fill, then completed with extra
  transactions. A block smaller than one
  subtree is a single incomplete subtree, as the node writes it.
- `.subtree` and `.subtreeData` files are written when a subtree completes, the `.block` file at the block;
  `block_persister_height` rises after the delay set by `persist_base` and `persist_per_mtx`.
- `POST subtree/:hash/txs` answers Extended Format while the subtree's block is not persisted and standard format
  afterwards, as the node does. `GET tx/:hash` answers Extended Format.
- Transactions are served from memory: the mempool and the last `-keep-blocks` persisted blocks; older ones answer 404.
- By default the feed is ideal: no dip in the feed and no slow answers after a block. `dip_*` and `slow_*` switch on what
  was measured on a real node under load (the feed at about 28 % for 15 to 20 seconds, answers of 0.6 to 1.5 seconds).
- Not produced: the RPC interface, `rejectedtx` records (the topic exists and stays empty), `.subtreeMeta` and `.utxo-*`
  files, reorganisations. Coinbase amounts are not consensus-valid.

## Checks

- `tnsim golden testdata/golden` (also run by `make test`): the program's readers and writers reproduce a real
  Teranode v0.16.1's files byte for byte — `.subtree`, `.subtreeData`, `.block`, the merkle rule over subtree roots,
  the block-size formula, and the answers of `POST subtree/:hash/txs` and `GET tx/:hash`. The captures in
  `testdata/golden` are from a regtest bench node (block 258 = 184 full subtrees, block 259 = one incomplete subtree).
- `tnsim probe` is a stand-in for an indexer's intake, for checking a feed end to end without an indexer. It counts
  the `txmeta` ADDs, follows the websocket, fetches every announced subtree's transactions and re-hashes each body,
  follows the headers, and verifies each persisted block's merkle root from the archive files. It works against a
  real node too (with an `https` asset address it uses `wss` for the websocket).

  ```sh
  tnsim probe -asset http://127.0.0.1:8090 -kafka 127.0.0.1:9094 -archive /path/to/archive -secs 300
  ```

  It ends with one line, `SUMMARY kafka_adds=… fetched_verified=… subtrees=… blocks=… block_txs=… bad=… errors=…`,
  and exit code 1 if anything was bad. SIGINT or SIGTERM ends it the same way as `-secs`.
- `make usedup-test` runs loads on chains with too little value and expects worn chains to be retired and the
  simulator to end a load cleanly when too few are left;
  `make fmt vet` are the static checks.

## Capacity and cost

Measured on a 56-vCPU virtual machine (AMD EPYC 7573X) with the probe on the same machine and 30-second blocks:
200,000, 500,000 and 1,000,000 tx/s were delivered and verified in full (Kafka ADDs = fetched = generated, nothing
bad); the simulator itself used about 2.5 cores at 500,000 tx/s. With an indexer under test it has run ramps to
300,000 tx/s in workloads A, B and C.

- Disk: the archive grows by about 240 bytes per transaction (192 in `.subtreeData`, 48 in `.subtree`), so about
  260 GB per hour at 300,000 tx/s; 274 bytes per transaction of set D. Nothing is pruned.
- Memory: every transaction of the open block and of the last `-keep-blocks` persisted blocks is held (192 bytes plus
  index entries each).
- Redpanda needs room under the kernel's `fs.aio-max-nr`; a second broker on one host can fail at start with
  "Could not setup Async I/O" until it is raised (`sysctl fs.aio-max-nr=1048576`).

## State and restarts

With `-state` the simulator saves the chain's headers and every chain's tip after funding, after every run and at
SIGTERM or SIGINT, and a restart continues the same chain. At the signal it first ends the load and closes the open
block; a second signal makes it exit at once, without that. A crash or such an exit in the middle of a run loses the
state of that run: start a
new chain (empty archive, state and Kafka topic) and give the indexer a fresh database. The chain sets and
`-chain-value` must be the same at every start of one chain.

## Known limits

- A chain lasts `-chain-value` / 22 transactions (about 454,000 at the default; / 23 in set D). The last part of it is a reserve for
  the transactions that complete a subtree at a block cut: 4,096 transactions, more on a set that has few chains per
  generator thread (two chains on two threads keep about 49,000 each). A run spends a chain only down to its reserve;
  the chain is then retired and the next one of the set takes its place (`chains_retired` counts them). The chains at
  the start of a set are used first, so a set is used from its start to its end. It is used up for a rate when a
  generator thread has fewer chains left than nine tenths of what that rate asks of it: the load is then ended (the
  run closes its blocks as usual and says why), and a run whose highest rate would meet that at once is refused. Ask
  for a lower rate, use another set or start a new chain. A `-chain-value` that is not above the reserve is refused at
  start, and so is a run on a set with fewer chains than generator threads.
- Blocks hold whole subtrees, so a block cut that finds a subtree still filling after a second completes it with extra
  transactions. Below about one subtree per second the delivered rate is therefore above the target (20,000 tx/s asked
  with 5-second blocks gave 21,300; 100,000 asked gave 100,064). `generated` is the truth; a smaller `-subtree-size`
  narrows the gap.
- One chain per archive and state file, no reorganisations, no authentication.
- The transactions that complete a subtree at a block cut are shared out among the generator threads and go round all
  chains of the set that are above their reserve, not only the ones in use at the current rate.

## Status

Built for one bench and used there for two days; the interfaces cover what one indexer reads.

## License

MIT; see [LICENSE](LICENSE).
