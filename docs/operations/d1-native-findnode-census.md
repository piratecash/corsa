# Closed FIND_NODE candidate with census and N-in

The `d1_o1a_native_responder` entry shares RuntimeDomain/Ready preparation with
the closed FullResponder constructor. Original census and the `loadedInbound` /
`ensureUnknownInbound` options are selected before the first Service. The
existing installer confirms the Unknown journal and attaches the original N-in
producer before Ready checks, statistic installation and Seal.

Original identity, Service, ConnID, exporter and lifetime bindings remain.
The two-Full fixture seeds 10,000 routes at the dialer and 0 at the listener;
outgoing slots remain 1/0. P0 keeps its 512/512/1024 bounds and existing timing
and signing parameters. Ordinary products remain Off, K2/R1b/R2 are unselected,
and the separate small2 diagnostic constructor is unchanged.

Initial journal state is **Unknown, with no earned priority**. The new test
requires original producer/store/wake, Ready/census bindings, zero earned quota
and an ordinary-Off control. [N-in startup QA](d1-nin-ready-startup.md) covers
fresh/format2/3 and class earning with explicit logical fixture time. It proves
neither physical 24-hour history nor mature-N-in resource cost.

## Checks on November 20

Subject: `a73cfe9f0dc8ce68e39b8fb74b57c6e291a39675` plus 15 posts from
MANIFEST `4cf0133e0de4117c12415c3d1865c120d39acf0f7406236118f59b1a2ac0ecba`.
A separate RED reproduced the missing original N-in producer in the old Native
factory, despite its returned Ready and census.

| Check | Outer tests / child passes |
| --- | --- |
| Node: Native, N-in and source guards | 69 / 150 |
| findnode source guards | 5 / 2 |
| Selected Native and N-in race tests | 15 / 37 |

No FAIL, SKIP or missing unique test occurred. Four commands exited 0;
276,962 RAW bytes and empty stderr were retained. All 2,111 source records
matched across Root and clean trees before and after testing. Processes ended
and the lock was released. Tests used macOS arm64, CGO0 for ordinary tests and
CGO1 for race, with loopback-only test networking. No application, VM or resource
workload executed.

The original controller summary incorrectly reports 10 findnode tests: five
selector names were duplicated. RAW proves five unique executions, each once.
The intermediate RED MANIFEST `ceaa9a5e…` is also retained: only selector prose
and a review reference differ from the final version; all 15 posts, base and RED
definition match. Original results remain unchanged; neither metadata issue
triggered a rerun.

[Portable evidence](evidence/d1-native-nin-unification-2026-11-20/README.md).
The census guard still checks genuine F1 for the same Ready Service; a TLS unit
checks advertised F1/R. R on every future runtime session remains UNKNOWN. The
quiet O1a scenario does not exercise FIND_NODE forwarding.

This subject still needs resource measurement. Historical SG512 measured a
different entry, so its peak does not transfer to this composition. These checks
do not close O1a, full D1 under 512 MB, physical P0/G2 bounds, public activation
or release.

## Earlier role/census slice

The isolated `2188dfb8fcb74174fa4d1df2084784bd07d436bf` plus exact26-post snapshot
passed **164 named executions and353 child cases**, without FAIL/SKIP.
All20 commands exited0, all2642 source files remained unchanged, own processes
were absent and the lock was released. Node/App test ELF and FullNode main were
compiled Linux arm64/CGO0 with Go1.27.4, verified by SHA/static/BuildInfo, and not
executed. Two earlier finite-inventory failures are preserved. Corrections only
updated an exact raw-body pin, an exact tagged importer case and the driver's
existing Service pin; scanners and negative controls remain enabled.

[Portable evidence](evidence/d1-native-responder-2026-11-20/README.md).
Current-candidate runtime measurement remains pending. The [baseline census
failure](d1-o1a-baseline-census.md) remains separate. This QA closes neither
O1a, standalone512MB, remaining13b-D1, G2, public activation nor release.
