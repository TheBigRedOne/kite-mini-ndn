# Stage I Abilene Mini-NDN harness: original KITE vs KITE-NR

This directory is the version-controlled home of the Stage I Abilene pilot
harness inside `TheBigRedOne/kite-mini-ndn`, branch `reboot`. The harness
remains standalone: it uses the already installed Mini-NDN 0.7.0 runtime
and does not install or activate this repository's legacy Mini-NDN fork
under `ndn/` or `bin/minindn`.

The authoritative research reference is the original ndnSIM Abilene
scenario, not the later PrefixAnnouncement/RIB Mini-NDN experiment in
`ndn/experiments/kite/simple.py`.

Authoritative original sources:

- `KITE-2018/ndnSIM` commit `a97ff1ada6f0fa3ed9ec1c0e1719609562d9643b`
- `examples/kite-pull-abilene-real.cpp`
- `examples/topo-abilene-mod.txt`
- `apps/kite-pull-consumer.cpp`
- `apps/kite-pull-mobile.cpp`
- `apps/ndn-consumer.cpp`

This harness does not modify `kite-NFD`, `kite-ndn-cxx`, `kite-ndn-tools`,
legacy `ndn/experiments/kite/simple.py`, existing topologies, or OptoFlood.

Validated protocol versions expected by this harness:

- `kite-NFD/reboot` `6c9218c8`
- `kite-ndn-tools/reboot` `b97a48e`

## Original-to-modern mapping

| Original ndnSIM | This harness |
|---|---|
| 11 Abilene routers and 14 backbone links from `topo-abilene-mod.txt` | Same numbering and link list. Mini-NDN operational names keep the original city names except three aliases required by the 15-byte Linux ifname limit: `Los-Angeles`→`LosAngeles`, `Kansas-City`→`KansasCity`, `Indianapolis`→`Indnapolis`. The original-to-operational mapping is recorded in run metadata. |
| Point-to-point 1 Gbps / 10 ms, queue 10000 | Mini-NDN `TCLink` `bw=1000`, `delay=10ms`, `max_queue_size=10000` |
| Consumer on node 11 attached to configurable backbone node | Host `consumer` attached to the selected backbone router; pilot uses node 0 `Seattle` |
| RV on node 12 attached to node 5 `Kansas-City` | Host `rv` attached to operational node `KansasCity` (original node 5) |
| One mobile producer with Wi-Fi STA | Host `producer` with explicit links to every AP; only one attachment is up |
| `RandomWalk2d` + 802.11 association, range 100 m | Seeded RandomWalk2d-style walk over the original AP coordinates and 100 m range; association is a documented adaptation |
| `StaAssoc` calls `OnAssociation()` | After the new link, UDP faces, and `/rv` route are ready, the harness sends `SIGUSR1` to the existing `kiteproducer` process |
| `doPull=true/false` | Same isolated NFD binary; `forwarder.kite_iir yes/no` |
| TraceForwarding strategy | `nfdc strategy set / /localhost/nfd/strategy/trace-forwarding` |
| Global routing for `/rv` only | Static shortest-path routes for `/rv`; no `/rv/alice/photo` RIB routes and no PrefixAnnouncement |
| `KitePullConsumer` CBR + `Consumer` retransmission | Standalone `apps/kite-pull-consumer.cpp` |
| Producer payload 1024 bytes | Not reproduced: validated `kiteproducer` still echo-backs the Interest. See deviations |

## Pilot configuration

Only one deterministic short pilot is implemented:

- variant pair: KITE and KITE-NR
- consumer attachment: node 0
- one producer
- Trace lifetime 2 s, refresh interval 2 s
- consumer frequency 1 Interest/s
- consumer InterestLifetime 2 s
- seed/run 1
- identical mobility and workload schedule for both variants

The original scenario default `stopTime` is 100 s and default speed is 30 m/s.
This pilot uses 40 s and 5 m/s so the harness can be checked without starting
the full speed × consumer-node × seed matrix.

## Mobility adaptation

Original mobility is ns-3 `RandomWalk2d` plus 802.11 association:

- default `real=false` AP layout from `kite-pull-abilene-real.cpp`
- walk bounds `Rectangle(-30, 230, -230, 230)`
- walk distance 200 m
- constant speed
- `RangePropagationLossModel` `MaxRange=100`
- association and deassociation traces drive `OnAssociation()`

Mini-NDN has no equivalent Wi-Fi association process. This harness therefore:

1. Places APs at the original default coordinates.
2. Generates a seeded walk with the original bounds, distance, and speed.
3. Treats an AP as reachable when Euclidean distance is `<= 100`.
4. Selects the nearest reachable AP, breaking ties by lowest node id.
5. Records the resulting association timeline and reuses it for KITE and KITE-NR.

This is **not** bit-identical to ns-3 RNG, 802.11 probing, or beacon timing.
It is also **not** an arbitrary handoff list. If a recorded original ndnSIM
association trace is later provided, the harness can replay that file instead
of generating a walk.

`SIGUSR1` is sent only after the new attachment and forwarding path are ready.
The producer process is not restarted.

## Workload

Original consumer behaviour preserved as closely as practical:

- Interest name `/rv/alice/photo/<SequenceNumber>`
- sequence starts at 0
- first Interest immediately at application start
- subsequent Interests every `1/frequency` seconds
- InterestLifetime 2 s
- retransmission checked every 50 ms
- scenario sets RTT `InitialEstimation` to 2 s
- original `Consumer::OnData()` resets the RTT estimator after each Data, and
  `OnTimeout()` does not double the RTO, so the effective RTO remains about 2 s
- timed-out sequences are retransmitted before new sequences
- every transmission, retransmission, timeout, and Data reception is logged
  with a monotonic timestamp and sequence number

Original producer behaviour that cannot be reproduced without modifying the
validated tools:

- 1024-byte payload
- Data name suffix carrying the current AP id, used only by the original
  hop-count metric

Repeated `ndnpeek` is not used.

## Metrics: comparable vs different instrumentation

Comparable in meaning, after the documented adaptations:

- consumer Interest transmission count
- consumer Data reception count
- unique Interest sequences vs actual transmissions
- KITE Request/Ack occurrence
- TIB update occurrence
- IIR pull occurrence when `kite_iir=yes`

Not comparable without different instrumentation:

- original hop-count and best-hop-count metrics, which depend on ndnSIM
  `HopCountTag`, CS hits, and the AP-id Data suffix
- original Wi-Fi association timestamps
- original 1024-byte payload size and on-wire Data length
- producer-side Data transmission log: validated `kiteproducer` does not emit
  a dedicated Data-send record; consumer reception is the available evidence

## Required isolated binaries

Do not use `/usr/local/bin/nfd`. Export absolute paths to the isolated builds:

```bash
export KITE_NFD_BIN=/path/to/isolated/nfd
export KITE_NFDC_BIN=/path/to/isolated/nfdc
export KITEPRODUCER_BIN=/path/to/isolated/kiteproducer
export KITERV_BIN=/path/to/isolated/kiterv
```

`nfd`, `nfdc`, `kiteproducer`, and `kiterv` must come from the validated
isolated builds. The installed Mini-NDN 0.7.0 package, `ndnsec`, and a C++
toolchain with `ndn-cxx` are required on the VM. Do not run this harness
through the legacy `minindn --experiment kite-simple` entry point.

## Pilot launch

```bash
cd /path/to/kite-mini-ndn/experiments/stage1/abilene
./apps/build-consumer.sh
sudo -E ./run-pilot.sh
```

`run-pilot.sh` generates one shared mobility timeline, then runs KITE and
KITE-NR with that same timeline. It does not pass `--scenario` to Mini-NDN.

Dry-run of topology and mobility generation, without Mini-NDN:

```bash
KITE_DRY_RUN=1 python3 run_pilot.py
```

Results are written under `results/<timestamp>/`.

Do not treat a successful harness launch as performance reproduction. The
pilot must be executed and its logs validated first.
