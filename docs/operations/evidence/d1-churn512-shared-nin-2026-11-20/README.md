# SG512: shared Ready and original Unknown N-in

The closed subject is signed commit `87528c0974497234235fa62df666cc8cc04cdeb5` plus exactly five private diagnostic posts, CLI SHA `77a15ad10d300cda03d059bb45bcc1dc30298568429365f94f9895016ced1466`. It completed the unchanged 512→256→512→0 workload: 768 identities, 896 verified signed answers and 512 distinct targets. The qualified final service-group peak was 246,235,136 bytes; inclusive CPU was 8,928,569 µs. This selects the original fresh Unknown N-in startup; it does not establish mature N-in, physical 24-hour history or public activation.

`RESULTS.json` keeps the complete runtime, build and QA receipts. `RAW.tar.xz` contains every original runtime stream (140 members / 24,329,943 bytes), plus all QA/build streams and the retained Root preflight/launch/pure controls. `SOURCE.tar.xz` contains the five artifact posts and preimages, 13 separately identified QA guard posts and one semantic test, controllers, current source maps, actual static BuildInfo, unchanged v7 runtime support, all bindings/staging/claim/readiness records and independent reviews. No ELF, cache or whole Git archive is copied. The CLI artifact excludes the QA overlays and new test. The tracked ordinary small2/default-Off controls ran on a separate unoverlaid base.

`MEMBERS.json` records every archive member's size, SHA-256 and retained origin. Members are sorted regular USTAR files, mode 0644, uid/gid/mtime zero, with no pax headers. `prepare_evidence.py` performs deterministic retained-file collection only; it launches no Git, Go, Docker, daemon or driver. Some source records describe earlier pending/prepared states and remain verbatim; final runtime success is a separate receipt, not a relabeling of those states.

Verify outer files with `shasum -a 256 -c SHA256SUMS`. Archive payloads can be verified without extracting them:

```python
import hashlib, json, tarfile
from pathlib import Path
p = Path('.')
for archive, ledger in json.loads((p / 'MEMBERS.json').read_text()).items():
    seen = set()
    with tarfile.open(p / archive, 'r:xz') as t:
        for m in t:
            assert m.isfile() and m.uid == m.gid == m.mtime == 0 and m.mode == 0o644
            assert not m.pax_headers and m.name not in seen
            b = t.extractfile(m).read()
            row = ledger['members'][m.name]
            assert len(b) == row['bytes'] and hashlib.sha256(b).hexdigest() == row['sha256']
            seen.add(m.name)
    assert seen == set(ledger['members'])
```

The unchanged replay lives in `SOURCE/unchanged-runtime/host.py` and `verify_churn.py`; it joins original live identities/ConnIDs, checks complete zero tails, target history, reciprocal resource/network facts, sampling coverage and normal reaps. All 202 samples were retained (maximum gap 542,368,334 ns); final Offered/Committed/Taken/Answered were 896 and refusals/violations zero. Both service and driver streams reached EOF/normal exit0. Root freshly confirmed all four exact container IDs and three volume names absent. Historical host PID/PGID were not recorded by the reused Engine; child numbers are stream indices. Root's terminal-session48434/exit0 attestation and exact resource-absence receipt are retained without inventing PID evidence.

Service peak includes corsad, keeper and sampler with no deductions. Process RSS, preparation costs, late keeper/driver exit tails and shared-page attribution remain UNKNOWN. The previous 210,948,096-byte peak belongs to the separate old `08c3c5e`/CLI `4010d590…` artifact. Its difference from this single observation establishes no causal N-in cost or statistical change. O1a and whole-D1/public acceptance are not claimed.
