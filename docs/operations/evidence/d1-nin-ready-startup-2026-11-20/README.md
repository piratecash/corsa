# Closed N-in Ready startup

This packet records the closed FullResponder Ready composition with the existing Unknown inbound journal. It contains the expected fresh/format2 RED, the first failed fixture run and the corrected normal/race PASS. The original N-in installer, age predicate and ordinary public defaults are preserved. This is logical-history and host integration evidence, not physical 24-hour uptime, a 512-load measurement, P0 admission or public activation. The separate tagged NativeR entry has not been unified with this factory.

`RESULTS.json` retains all three full result receipts. `RAW.tar.xz` contains every stdout/stderr stream, including empty streams. `SOURCE.tar.xz` retains V1/V2/V3 frozen metadata, posts and diffs; all 14 final posts and 13 base preimages; the RED test; three actual controllers and their shared helper; selected tests, full source maps and step receipts; and ROOT/TESTER/REVIEWER/ARCHITECT reviews. V3 changes only two assumptions in one V2 test file: preserve the prior Ready role, and establish/read back the unsafe file mode after umask. The two production files are byte-identical between V2 and V3.

The final source subject is signed seed commit `0203ffb83d94f0f98294eef658c240bdde8edf86` plus the 14 V3 posts. All four Root/clean before/after maps contain the same 2,111 Go/module entries and bytes. The first failed run has no source-after maps and did not start findnode/race; those absences remain explicit. The original frozen source metadata is retained verbatim, including its historical SOURCE_ONLY status. Actual outcomes are recorded separately.

`MEMBERS.json` lists every archive member, byte count, SHA-256 and retained origin. The archives use sorted USTAR regular files, mode 0644, uid/gid/mtime zero, with no pax headers. The full commit archive, ELF artifacts and caches are excluded. `prepare_evidence.py` collects only retained data and launches no Git, Go, Docker or application. Its three version directories preserve the historical revisions rather than relabeling earlier failures.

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

Final normal and race counts are independent executions: Node 68 outer / 150 child, findnode 5 / 2, N-in race 8 / 15. The earned-class test advances the original observed-uptime fixture clock, then uses genuine TLS, the original Run producer and a signed local answer. It does not demonstrate physical 24-hour history or public traffic. No NativeR application/VM/resource qualification is claimed.
