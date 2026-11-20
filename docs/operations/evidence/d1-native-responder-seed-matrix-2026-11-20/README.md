# Native Responder: original seed matrix

This packet records a closed entry correction and host tests, including the expected RED and the first failed working-tree guard run. The original workload seeds only the dialer (10,000 routes); the listener starts empty. NativeR application/runtime execution has not started. No memory, O1a, D1 or release qualification follows from these tests.

`RESULTS.json` retains the three full result receipts. `RAW.tar.xz` contains every stdout/stderr stream, including empty stderr. `SOURCE.tar.xz` contains all six posts and preimages, the original frozen source metadata/diff, three actual controllers and their shared helper, step receipts, full 2,110-entry source maps, workload-contract references and ROOT/TESTER/REVIEWER data reviews. The original source metadata is unchanged, so its then-pending archive field is historical; `SUMMARY.json` and `runs/clean` give the actual clean commit archive hash.

The archive ledgers in `MEMBERS.json` record every member's size, SHA-256 and retained origin. All members are sorted USTAR regular files, uid/gid/mtime zero, mode 0644. The whole commit archive, ELF files and caches are excluded. `prepare_evidence.py` deterministically collects the retained local files and six preimages from the already existing commit archive; it launches no Git, Go, Docker or applications.

Verify outer files with `shasum -a 256 -c SHA256SUMS`. To verify archive payloads without extracting them:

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

Normal and race test counts are independent executions: Node 11 outer / 43 child; findnode 5 / 2; Native race 7 / 22. No guard was disabled to obtain the clean result. The first working-tree failure has no global source-after snapshot; this absence remains explicit. The unchanged Linux binder reference is source evidence here, not an additional Linux test execution.
