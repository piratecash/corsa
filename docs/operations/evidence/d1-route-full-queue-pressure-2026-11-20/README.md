# Full route sender: finite queue-pressure evidence

Base `87528c0974497234235fa62df666cc8cc04cdeb5`, two private new test files; production unchanged. Original 10000-route table and sorted snapshot produce 100 full chunks. With capacity 64 and a consumer paused only until each sender invocation returns, three attempts repeat the same 6400 identities. A controlled consume-before-next-offer schedule admits all 10000. The original queue/chunker/decoder and each ordered seed entry are checked; sockets and remote delivery are NOT exercised.

The ordinary characterization is one outer/two child PASS. A separately tagged design claim is one expected FAIL at 6400/10000. This is not an existing three-retry API guarantee or a D1 acceptance gate. Command exits 0/0/1 expected and complete 7037-byte RAW remain intact.

Pinned source also shows synchronous outbound connect-fullsync before servePeerSession, its upper queue's only consumer. This makes the finite pause relevant to a real initialization boundary. It establishes neither a chosen repair nor the cause of saved periodic 31/95; that cause remains UNKNOWN. No O1a useful-work or budget PASS is claimed.

`RAW.tar.xz` retains all six original command streams. `SOURCE.tar.xz` retains the complete frozen private source inventory (two posts, eleven original references, exact 2111 source map and original hashes), runner/common/readback, all four actual2111/2113 source maps, result and step metadata. `REVIEWER-DATA.json` is the unchanged original independent receipt. `RESULTS.json` preserves the original result. `MEMBERS.json` lists every exact member byte count, hash and origin. Canonical USTAR metadata is uid/gid/mtime0, mode0644, no PAX. `SHA256SUMS` covers the eight other outer files. No full Git archive, binaries, cache, live private keys or new runtime pipeline are included.

`prepare_evidence.py` is a finite local-data collector; it invokes no Git, Go, Docker or application. Both archives are fully decoded and compared with the collected bytes after assembly. Reproduction requires the retained local origin files; portable members themselves include all test/reference/runner inputs.
