#!/usr/bin/env python3
"""Finite retained queue-pressure evidence collector; no Git/Go/Docker/app calls."""
from pathlib import Path, PurePosixPath
import hashlib
import io
import json
import lzma
import stat
import tarfile

REPO = Path('/Users/hades/Documents/repos/corsa')
OUT = Path(__file__).resolve().parent
PRIVATE = REPO / 'docs/_internal/d1-artifacts/2026-11-20'
PACKAGE = PRIVATE / 'd1-o1a-full-send-queue-pressure-unit-v1'
WORK = Path('/private/tmp/corsa-d1-o1a-queue-pressure-characterization-301bce4bbc91466b929f73e15f2012ec')
BASE = '87528c0974497234235fa62df666cc8cc04cdeb5'
SOURCE_SHA = '25a0a1468a8c6229420486e20a8296fa252da5a8ec90228c28683f1ad3b733d7'
MANIFEST_SHA = '76b30e381063eeef035c500313887e63210bc096b5b97bb90975ef9ab2977033'
REVIEWER_SHA = '27f1caab9ec46743b70167ac51239e4d92b68eec0f5e015f0c6aad9e1fe86631'
STEPS = ['01-clean-base', '02-characterization', '03-design-claim-red']
MAPS = ['ROOT-SOURCE-BEFORE.json', 'ROOT-SOURCE-AFTER.json',
        'CLEAN-SOURCE-BEFORE.json', 'CLEAN-SOURCE-AFTER.json']

def sha(data):
    return hashlib.sha256(data).hexdigest()


def json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()


def bounded(path):
    s = path.lstat()
    assert stat.S_ISREG(s.st_mode) and s.st_size <= 16 * 1024 * 1024, str(path)
    data = path.read_bytes()
    assert len(data) == s.st_size and not data.startswith(b'\x7fELF'), str(path)
    return data


def file_sha(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        while data := f.read(1024 * 1024):
            h.update(data)
    return h.hexdigest()


def safe_name(name):
    p = PurePosixPath(name)
    assert not p.is_absolute() and '..' not in p.parts and str(p) == name


def pack(path, records):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w', format=tarfile.USTAR_FORMAT) as tar:
        for name, (data, _) in sorted(records.items()):
            safe_name(name)
            info = tarfile.TarInfo(name)
            info.size = len(data)
            info.mode = 0o644
            info.uid = info.gid = info.mtime = 0
            info.uname = info.gname = ''
            tar.addfile(info, io.BytesIO(data))
    path.write_bytes(lzma.compress(buf.getvalue(), format=lzma.FORMAT_XZ, preset=9))
    actual = {}
    with tarfile.open(path, 'r:xz') as tar:
        for m in tar:
            safe_name(m.name)
            assert m.isfile() and m.mode == 0o644 and m.uid == m.gid == m.mtime == 0
            assert m.uname == m.gname == '' and not m.pax_headers and m.name not in actual
            actual[m.name] = tar.extractfile(m).read()
    assert actual == {n: d for n, (d, _) in records.items()}
    return {
        'sha256': file_sha(path), 'bytes': path.stat().st_size,
        'payload_bytes': sum(len(d) for d, _ in records.values()),
        'members': {n: {'sha256': sha(d), 'bytes': len(d), 'origin': o}
                    for n, (d, o) in sorted(records.items())},
    }


def main():
    raw, source = {}, {}

    def add(target, name, path):
        assert name not in target
        data = bounded(path)
        target[name] = (data, {'kind': 'file', 'path': str(path), 'sha256': sha(data)})
        return data

    original_source = json.loads(bounded(PACKAGE / 'SOURCE.json'))
    assert sha(bounded(PACKAGE / 'SOURCE.json')) == SOURCE_SHA
    assert sha(bounded(PACKAGE / 'MANIFEST.json')) == MANIFEST_SHA
    manifest = json.loads(bounded(PACKAGE / 'MANIFEST.json'))
    assert manifest['base_commit'] == BASE and len(manifest['files']) == 2
    assert len(manifest['reference_files']) == 11
    for name, row in sorted(original_source['files'].items()):
        data = add(source, 'frozen/' + name, PACKAGE / name)
        assert sha(data) == row['sha256'] and len(data) == row['bytes']
    for name in ['SOURCE.json', 'SHA256SUMS']:
        add(source, 'frozen/' + name, PACKAGE / name)
    result_data = add(source, 'actual/RESULT.json', WORK / 'RESULT.json')
    result = json.loads(result_data)
    assert result['base_commit'] == BASE and result['manifest_sha256'] == MANIFEST_SHA
    assert result['status'] == 'QUEUE_PRESSURE_CHARACTERIZED_AND_DESIGN_CLAIM_RED'
    assert result['error'] is None and not result['unknown'] and not result['lock_retained']
    assert [step['exit'] for step in result['steps']] == [0, 0, 1]
    assert all(step['reason'] is None and step['owned_group_absent'] and step['pipe_threads_finished'] for step in result['steps'])
    for prefix in STEPS:
        add(source, 'actual/' + prefix + '.json', WORK / (prefix + '.json'))
        for stream in ['stdout', 'stderr']:
            add(raw, 'actual/' + prefix + '.' + stream, WORK / (prefix + '.' + stream))
    assert sum(len(data) for data, _ in raw.values()) == result['raw_bytes'] == 7037
    maps = {}
    for name in MAPS:
        maps[name] = json.loads(add(source, 'actual/' + name, WORK / name))
    root = maps[MAPS[0]]
    assert root == maps[MAPS[1]] == json.loads(bounded(PACKAGE / 'BASE-GO-SOURCE.json')) and len(root) == 2111
    expected = dict(root)
    expected.update({name: row['after_sha256'] for name, row in manifest['files'].items()})
    assert maps[MAPS[2]] == maps[MAPS[3]] == expected and len(expected) == 2113
    add(source, 'controllers/corsa-queue-pressure-unit.py', Path('/private/tmp/corsa-queue-pressure-unit.py'))
    add(source, 'controllers/common.py', PRIVATE / 'd1-o1a-capexec-seccomp-build-v1/common.py')
    add(source, 'readback/corsa-critic-queue-pressure-data-review.py', Path('/private/tmp/corsa-critic-queue-pressure-data-review.py'))
    reviewer = bounded(WORK / 'REVIEWER-DATA.json')
    assert sha(reviewer) == REVIEWER_SHA
    (OUT / 'REVIEWER-DATA.json').write_bytes(reviewer)
    (OUT / 'RESULTS.json').write_bytes(json_bytes({'queue-pressure': result}))
    ledgers = {'RAW.tar.xz': pack(OUT / 'RAW.tar.xz', raw),
               'SOURCE.tar.xz': pack(OUT / 'SOURCE.tar.xz', source)}
    assert sum(v['payload_bytes'] for v in ledgers.values()) < 8 * 1024 * 1024
    (OUT / 'MEMBERS.json').write_bytes(json_bytes(ledgers))
    summary = {
        'scope': 'ORIGINAL_FULL_SENDER_QUEUE_ADMISSION_MECHANISM_ONLY',
        'base_commit': BASE,
        'source_sha256': SOURCE_SHA,
        'manifest_sha256': MANIFEST_SHA,
        'result_sha256': sha(result_data),
        'reviewer_origin': {'path': str(WORK / 'REVIEWER-DATA.json'), 'sha256': REVIEWER_SHA},
        'actual': {'original_routes': 10000, 'chunks': 100, 'queue_capacity': 64,
                   'attempts_per_schedule': 3, 'paused_identity_union': 6400,
                   'interleaved_identity_union': 10000,
                   'characterization': {'outer_PASS': 1, 'child_PASS': 2},
                   'separate_tagged_design_claim': {'outer_expected_FAIL': 1,
                                                   'not_existing_API_promise': True},
                   'command_exits': [0, 0, 1], 'RAW_bytes': 7037},
        'source_maps': {'Root_before_after': 2111, 'clean_before_after': 2113,
                        'delta': 'TWO_NEW_PRIVATE_TEST_FILES_ONLY'},
        'source_applicability': 'In pinned875 peer_sessions.go sendOutboundFullTableSync precedes servePeerSession; sendCh has only the serve owner as consumer. This is a concrete finite consumer-pause boundary, not proof of a saved periodic failure.',
        'limits': ['No socket writer/read/remote receipt executed by these tests.',
                   'Queue admission and identity union are not successful wire delivery.',
                   'Tagged RED proposes a three-retry progress property; existing API makes no such guarantee.',
                   'No AnnounceLoop scheduler/cache/cursor executed; test repeats identical real snapshots directly.',
                   'Saved periodic 31/95 cause remains UNKNOWN.',
                   'No convergence fix, O1a useful10k/budget PASS, resource result, G2 or public activation claim.'],
        'archive_origin_policy': 'Finite frozen SOURCE inventory, exact three command RAW pairs, four maps and original records/controllers. No full Git archive, cache or ELF.',
        'archives': {name: {k: v for k, v in row.items() if k != 'members'} for name, row in ledgers.items()},
    }
    (OUT / 'SUMMARY.json').write_bytes(json_bytes(summary))
    (OUT / 'README.md').write_text("""# Full route sender: finite queue-pressure evidence

Base `87528c0974497234235fa62df666cc8cc04cdeb5`, two private new test files; production unchanged. Original 10000-route table and sorted snapshot produce 100 full chunks. With capacity 64 and a consumer paused only until each sender invocation returns, three attempts repeat the same 6400 identities. A controlled consume-before-next-offer schedule admits all 10000. The original queue/chunker/decoder and each ordered seed entry are checked; sockets and remote delivery are NOT exercised.

The ordinary characterization is one outer/two child PASS. A separately tagged design claim is one expected FAIL at 6400/10000. This is not an existing three-retry API guarantee or a D1 acceptance gate. Command exits 0/0/1 expected and complete 7037-byte RAW remain intact.

Pinned source also shows synchronous outbound connect-fullsync before servePeerSession, its upper queue's only consumer. This makes the finite pause relevant to a real initialization boundary. It establishes neither a chosen repair nor the cause of saved periodic 31/95; that cause remains UNKNOWN. No O1a useful-work or budget PASS is claimed.

`RAW.tar.xz` retains all six original command streams. `SOURCE.tar.xz` retains the complete frozen private source inventory (two posts, eleven original references, exact 2111 source map and original hashes), runner/common/readback, all four actual2111/2113 source maps, result and step metadata. `REVIEWER-DATA.json` is the unchanged original independent receipt. `RESULTS.json` preserves the original result. `MEMBERS.json` lists every exact member byte count, hash and origin. Canonical USTAR metadata is uid/gid/mtime0, mode0644, no PAX. `SHA256SUMS` covers the eight other outer files. No full Git archive, binaries, cache, live private keys or new runtime pipeline are included.

`prepare_evidence.py` is a finite local-data collector; it invokes no Git, Go, Docker or application. Both archives are fully decoded and compared with the collected bytes after assembly. Reproduction requires the retained local origin files; portable members themselves include all test/reference/runner inputs.
""")
    names = ['MEMBERS.json', 'RAW.tar.xz', 'README.md', 'RESULTS.json',
             'REVIEWER-DATA.json', 'SOURCE.tar.xz', 'SUMMARY.json', 'prepare_evidence.py']
    assert {p.name for p in OUT.iterdir() if p.is_file()} <= set(names) | {'SHA256SUMS'}
    (OUT / 'SHA256SUMS').write_text(''.join(file_sha(OUT / name) + '  ' + name + '\n' for name in sorted(names)))
    print(json.dumps({'files': 9, 'SHA256SUMS': file_sha(OUT / 'SHA256SUMS'),
                      'archives': summary['archives']}, sort_keys=True))


if __name__ == '__main__':
    main()
