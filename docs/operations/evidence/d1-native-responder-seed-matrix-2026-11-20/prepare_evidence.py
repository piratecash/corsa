#!/usr/bin/env python3
"""Collect retained seed-matrix evidence; never run Git, Go, Docker or an app."""
from pathlib import Path, PurePosixPath
import hashlib
import io
import json
import lzma
import stat
import tarfile

REPO = Path('/Users/hades/Documents/repos/corsa')
PRIVATE = REPO / 'docs/_internal/d1-artifacts/2026-11-20'
SOURCE = PRIVATE / 'd1-o1a-native-r-seed-matrix-source-v1'
OUT = Path(__file__).resolve().parent
WORK = {
    'red': Path('/private/tmp/corsa-d1-o1a-native-seed-matrix-red-c2734f3ce7664610b6310ddbec9ff72a'),
    'worktree-failure': Path('/private/tmp/corsa-d1-o1a-native-seed-matrix-green-race-3329a2c207b841a0b36790f1d7d0329c'),
    'clean': Path('/private/tmp/corsa-d1-o1a-native-seed-matrix-clean-green-race-77c330de8b2a4c56bd646fbe20f6d096'),
}
BASE = '2bc7d8486b77e44865d0d873704994f67d4c79f2'
MANIFEST_SHA = '75ce5b4dbb39f112a80892a5e050c11701141935439c66f72bc690f104455d62'
CLEAN_RESULT_SHA = '182a56960f39d30839306d0e70af96be85fe8e1bd14b84394dfc58f04f1c8e69'
CLEAN_ARCHIVE_SHA = 'cb69636266da7d96425b315e6e27c1cfb663d72b201cb6da270d94ec39173b5e'
CONTROLLERS = [
    Path('/private/tmp/corsa-native-seed-matrix-red.py'),
    Path('/private/tmp/corsa-native-seed-matrix-green-race.py'),
    Path('/private/tmp/corsa-native-seed-matrix-clean-green-race.py'),
]
RUN_FILES = {
    'red': [
        '01-expected-red.json', '01-expected-red.stdout', '01-expected-red.stderr',
        'SOURCE-BEFORE.json', 'SOURCE-AFTER.json', 'overlay.json',
    ],
    'worktree-failure': [
        '01-node.json', '01-node.stdout', '01-node.stderr',
        '02-findnode.json', '02-findnode.stdout', '02-findnode.stderr', 'SOURCE-BEFORE.json',
    ],
    'clean': [
        '01-clean-git-archive.json', '01-clean-git-archive.stdout', '01-clean-git-archive.stderr',
        '02-node.json', '02-node.stdout', '02-node.stderr',
        '03-findnode.json', '03-findnode.stdout', '03-findnode.stderr',
        '04-native-race.json', '04-native-race.stdout', '04-native-race.stderr',
        'SOURCE-BEFORE.json', 'SOURCE-AFTER.json',
        'CLEAN-SOURCE-BEFORE.json', 'CLEAN-SOURCE-AFTER.json',
        'ROOT-DATA.json', 'REVIEWER-DATA.json',
    ],
}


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

    manifest_bytes = bounded(SOURCE / 'MANIFEST.json')
    assert sha(manifest_bytes) == MANIFEST_SHA
    manifest = json.loads(manifest_bytes)
    assert manifest['base_commit'] == BASE and len(manifest['files']) == 6
    for name in ['MANIFEST.json', 'SOURCE.json', 'SHA256SUMS', 'CHANGE.diff',
                 'README.md', 'RED-GREEN-PLAN.json', 'SOURCE-CHECKS.json']:
        add(source, 'frozen-source/' + name, SOURCE / name)
    for name, entry in manifest['files'].items():
        data = add(source, 'posts/' + name, SOURCE / 'posts' / name)
        assert sha(data) == entry['after_sha256']
    for controller in CONTROLLERS:
        add(source, 'controllers/' + controller.name, controller)
    add(source, 'controllers/common.py', PRIVATE / 'd1-o1a-capexec-seccomp-build-v1/common.py')
    add(source, 'readback/corsa-native-seed-matrix-data-review.py',
        Path('/private/tmp/corsa-native-seed-matrix-data-review.py'))
    add(source, 'readback/corsa-critic-native-seed-data-review.py',
        Path('/private/tmp/corsa-critic-native-seed-data-review.py'))

    results = {}
    for label, work in WORK.items():
        result_data = add(source, 'runs/' + label + '/RESULT.json', work / 'RESULT.json')
        result = results[label] = json.loads(result_data)
        assert not result['unknown'] and not result['lock_retained']
        for name in RUN_FILES[label]:
            p = work / name
            if p.name.endswith(('.stdout', '.stderr')):
                add(raw, label + '/' + p.name, p)
            else:
                assert p.suffix == '.json'
                add(source, 'runs/' + label + '/' + p.name, p)
        actual_raw = sum(len(data) for n, (data, _) in raw.items() if n.startswith(label + '/'))
        assert actual_raw == result['raw_bytes']
        for step in result['steps']:
            assert step['owned_group_absent'] and step['pipe_threads_finished'] and step['reason'] is None
    assert sha(bounded(WORK['clean'] / 'RESULT.json')) == CLEAN_RESULT_SHA
    assert results['clean']['status'] == 'NATIVE_SEED_MATRIX_GREEN_RACE_PASS'
    assert all(s['exit'] == 0 for s in results['clean']['steps'])
    assert results['red']['status'] == 'EXPECTED_NATIVE_LISTENER_SEED_RED_CONFIRMED'
    assert results['worktree-failure']['status'] == 'FAILED'
    assert not (WORK['worktree-failure'] / 'SOURCE-AFTER.json').exists()

    # Stream the retained clean commit archive, but retain only six exact preimages
    # and the two unchanged workload-contract references. No full archive or ELF.
    archive = WORK['clean'] / 'source.tar'
    assert file_sha(archive) == CLEAN_ARCHIVE_SHA
    extra = {
        'internal/core/node/loadstand_route_wire_seed.go',
        'internal/core/node/loadstand_linux_executor_linux_test.go',
    }
    wanted = set(manifest['files']) | extra
    found = set()
    with tarfile.open(archive, 'r:') as tar:
        for m in tar:
            if m.name not in wanted:
                continue
            assert m.isfile() and m.name not in found and m.size <= 1024 * 1024
            data = tar.extractfile(m).read()
            if m.name in manifest['files']:
                assert sha(data) == manifest['files'][m.name]['before_sha256']
            target = ('preimages/' if m.name in manifest['files'] else 'unchanged-contract/') + m.name
            source[target] = (data, {
                'kind': 'tar-member', 'path': str(archive), 'archive_sha256': CLEAN_ARCHIVE_SHA,
                'member': m.name, 'sha256': sha(data),
            })
            found.add(m.name)
    assert found == wanted
    tester_path = PRIVATE / 'd1-o1a-native-seed-matrix-actual-tester-v1/REVIEW.json'
    tester = add(source, 'reviews/TESTER-DATA.json', tester_path)
    (OUT / 'TESTER-DATA.json').write_bytes(tester)
    (OUT / 'RESULTS.json').write_bytes(json_bytes(results))

    ledgers = {
        'RAW.tar.xz': pack(OUT / 'RAW.tar.xz', raw),
        'SOURCE.tar.xz': pack(OUT / 'SOURCE.tar.xz', source),
    }
    assert sum(v['payload_bytes'] for v in ledgers.values()) < 16 * 1024 * 1024
    (OUT / 'MEMBERS.json').write_bytes(json_bytes(ledgers))
    summary = {
        'scope': 'CLOSED_NATIVE_RESPONDER_ORIGINAL_SINGLE_INITIATOR_ENTRY_FIDELITY',
        'base_commit': BASE, 'six_post_manifest_sha256': MANIFEST_SHA,
        'seed_matrix': {'dialer': 10000, 'listener': 0},
        'production_changed': ['internal/core/node/find_node_native_full_responder.go'],
        'test_changes': 'One constructor test file and four exact Native file SHA repins; scanners unchanged.',
        'outcomes': {
            'red': 'Original factory refuses listener0; genuine dialer10000 construction passes.',
            'worktree-failure': 'Node11/43 passes; unchanged findnode guard scans ignored historical checkouts and malformed dependency fixture. Failure preserved.',
            'clean': results['clean']['tests'],
        },
        'source': {
            'Root_and_clean_before_after': 'Four byte-identical maps, 2110 Go/module entries each.',
            'red_before_after': 'Two byte-identical old2bc maps, 2110 entries each.',
            'worktree_failure_after': 'NOT_RECORDED',
            'clean_commit_archive_sha256': CLEAN_ARCHIVE_SHA,
            'clean_commit_archive_bytes': archive.stat().st_size,
            'whole_archive_included': False,
        },
        'closure': 'All recorded command groups absent and capture complete; no retained lock/UNKNOWN in results.',
        'RAW': {k: r['raw_bytes'] for k, r in results.items()},
        'NativeR_app_runtime': 'NOT_STARTED',
        'metrics': 'NOT_MEASURED_OR_ACCEPTED',
        'prior_periodic_sender_failure_cause': 'UNKNOWN; stock-Off historical entry is a different subject.',
        'excluded': ['Whole source archive', 'ELF artifacts', 'Caches', 'Foreign untracked files'],
        'original_frozen_metadata': 'Preserved verbatim, including then-pending archive fields; actual clean archive proof is in runs/clean and this summary.',
    }
    (OUT / 'SUMMARY.json').write_bytes(json_bytes(summary))
    names = sorted(p.name for p in OUT.iterdir() if p.is_file() and p.name != 'SHA256SUMS')
    assert len(names) == 8, names
    sums = ''.join(file_sha(OUT / name) + '  ' + name + '\n' for name in names)
    (OUT / 'SHA256SUMS').write_text(sums)
    print(json.dumps({
        'outer_files': 9, 'SHA256SUMS': file_sha(OUT / 'SHA256SUMS'),
        'archives': {n: {k: v[k] for k in ['sha256', 'bytes', 'payload_bytes']} |
                     {'members': len(v['members'])} for n, v in ledgers.items()},
    }, indent=2))


if __name__ == '__main__':
    main()
