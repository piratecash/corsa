#!/usr/bin/env python3
"""Collect retained N-in Ready evidence; no Git/Go/Docker/application execution."""
from pathlib import Path, PurePosixPath
import hashlib
import io
import json
import lzma
import stat
import tarfile

REPO = Path('/Users/hades/Documents/repos/corsa')
PRIVATE = REPO / 'docs/_internal/d1-artifacts/2026-11-20'
OUT = Path(__file__).resolve().parent
BASE = '0203ffb83d94f0f98294eef658c240bdde8edf86'
MANIFEST_SHA = '18be6e7a1179dfbb00e5c61deac2048aeaf619c5b856175199ad19ec19a287dd'
RESULT_SHA = 'dfef05b87ee148dd3377e6f0859b02e81377ea13ddec672fec06d568df9d0aca'
ARCHIVE_SHA = 'd35f716d954386e425ee05ec76890c0d95dd0485a96b46dd09e13cbe96b62132'
WORK = {
    'red': Path('/private/tmp/corsa-d1-o1a-nin-ready-startup-red-0d22e7df90084aa79da57a6900b5c333'),
    'initial-failure': Path('/private/tmp/corsa-d1-o1a-nin-ready-clean-green-race-49281ea5b2ec41f892cb330db40dd72e'),
    'corrected': Path('/private/tmp/corsa-d1-o1a-nin-ready-corrected-clean-green-race-7c7dfc473abd400eb53c28250b44145b'),
}
RUN_FILES = {
    'red': ['01-expected-red.json', '01-expected-red.stdout', '01-expected-red.stderr',
            'SOURCE-BEFORE.json', 'SOURCE-AFTER.json', 'overlay.json'],
    'initial-failure': ['01-clean-git-archive.json', '01-clean-git-archive.stdout',
                        '01-clean-git-archive.stderr', '02-node.json', '02-node.stdout',
                        '02-node.stderr', 'SOURCE-BEFORE.json', 'CLEAN-SOURCE-BEFORE.json',
                        'SELECTED-TESTS.json'],
    'corrected': ['01-clean-git-archive.json', '01-clean-git-archive.stdout',
                  '01-clean-git-archive.stderr', '02-node.json', '02-node.stdout',
                  '02-node.stderr', '03-findnode.json', '03-findnode.stdout',
                  '03-findnode.stderr', '04-nin-race.json', '04-nin-race.stdout',
                  '04-nin-race.stderr', 'SOURCE-BEFORE.json', 'SOURCE-AFTER.json',
                  'CLEAN-SOURCE-BEFORE.json', 'CLEAN-SOURCE-AFTER.json',
                  'SELECTED-TESTS.json', 'ROOT-DATA.json', 'REVIEWER-DATA.json'],
}
CONTROLLERS = ['corsa-nin-ready-startup-red.py', 'corsa-nin-ready-clean-green-race.py',
               'corsa-nin-ready-corrected-clean-green-race.py']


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

    manifests = {}
    for version in ['v1', 'v2', 'v3']:
        p = PRIVATE / ('d1-pr6-nin-ready-composition-source-' + version)
        files = ['MANIFEST.json', 'SOURCE.json', 'SHA256SUMS', 'CHANGE.diff',
                 'README.md', 'check_source.py']
        if version != 'v1':
            files.append('V1-V2.diff')
        if version == 'v3':
            files.append('V2-V3-TEST-ONLY.diff')
        for n in files:
            add(source, 'frozen/' + version + '/' + n, p / n)
        m = manifests[version] = json.loads(bounded(p / 'MANIFEST.json'))
        assert len(m['files']) == 14
        for name, row in m['files'].items():
            data = add(source, 'frozen/' + version + '/posts/' + name, p / 'posts' / name)
            assert sha(data) == row['after_sha256']
        n = m['RED_only']['path']
        red = add(source, 'frozen/' + version + '/' + n, p / n)
        assert sha(red) == m['RED_only']['sha256']
    p = PRIVATE / 'd1-pr6-nin-ready-composition-source-v3'
    m = manifests['v3']
    assert m['base_commit'] == BASE and sha(bounded(p / 'MANIFEST.json')) == MANIFEST_SHA
    assert len(m['production_changed_files']) == 2
    assert [n for n in m['files'] if manifests['v2']['files'][n]['after_sha256'] != m['files'][n]['after_sha256']] == ['internal/core/node/find_node_ready_unknown_inbound_test.go']
    for name in CONTROLLERS:
        add(source, 'controllers/' + name, Path('/private/tmp') / name)
    add(source, 'controllers/common.py', PRIVATE / 'd1-o1a-capexec-seccomp-build-v1/common.py')
    add(source, 'readback/corsa-nin-ready-final-data-review.py',
        Path('/private/tmp/corsa-nin-ready-final-data-review.py'))
    add(source, 'readback/corsa-critic-nin-ready-data-review.py',
        Path('/private/tmp/corsa-critic-nin-ready-data-review.py'))
    for name, rel in {
        'TESTER-DATA.json': 'd1-pr6-nin-ready-actual-tester-v1/REVIEW.json',
        'TESTER-INITIAL-FAILURE.json': 'd1-pr6-nin-ready-initial-failure-actual-tester-v1/REVIEW.json',
        'ARCHITECT-DATA.json': 'd1-pr6-nin-ready-v3-architect-data-v1/REVIEW.json',
    }.items():
        data = add(source, 'reviews/' + name, PRIVATE / rel)
        if name == 'TESTER-DATA.json':
            (OUT / name).write_bytes(data)
    results = {}
    for label, work in WORK.items():
        data = add(source, 'runs/' + label + '/RESULT.json', work / 'RESULT.json')
        r = results[label] = json.loads(data)
        assert not r['unknown'] and not r['lock_retained']
        for n in RUN_FILES[label]:
            if n.endswith(('.stdout', '.stderr')):
                add(raw, label + '/' + n, work / n)
            else:
                add(source, 'runs/' + label + '/' + n, work / n)
        assert sum(len(data) for n, (data, _) in raw.items() if n.startswith(label + '/')) == r['raw_bytes']
        assert all(s['reason'] is None and s['owned_group_absent'] and s['pipe_threads_finished'] for s in r['steps'])
    assert results['red']['status'] == 'EXPECTED_NIN_STARTUP_RED_CONFIRMED'
    assert results['initial-failure']['status'] == 'FAILED'
    assert results['corrected']['status'] == 'NIN_READY_COMPOSITION_GREEN_RACE_PASS'
    assert sha(bounded(WORK['corrected'] / 'RESULT.json')) == RESULT_SHA
    assert all(s['exit'] == 0 for s in results['corrected']['steps'])
    assert not (WORK['initial-failure'] / 'SOURCE-AFTER.json').exists()
    assert not (WORK['initial-failure'] / 'CLEAN-SOURCE-AFTER.json').exists()

    archive = WORK['corrected'] / 'source.tar'
    assert file_sha(archive) == ARCHIVE_SHA
    wanted = {n for n, row in m['files'].items() if row['before_sha256'] is not None}
    assert len(wanted) == 13
    extra = {'internal/core/node/find_node_ready_construction_test.go',
             'internal/core/node/find_node_owned_cut_test.go'}
    found = set()
    with tarfile.open(archive, 'r:') as tar:
        for member in tar:
            if member.name not in wanted | extra:
                continue
            assert member.isfile() and member.size <= 1024 * 1024 and member.name not in found
            data = tar.extractfile(member).read()
            if member.name in wanted:
                assert sha(data) == m['files'][member.name]['before_sha256']
            prefix = 'preimages/' if member.name in wanted else 'unchanged-fixtures/'
            source[prefix + member.name] = (data, {
                'kind': 'tar-member', 'path': str(archive), 'archive_sha256': ARCHIVE_SHA,
                'member': member.name, 'sha256': sha(data),
            })
            found.add(member.name)
    assert found == wanted | extra
    (OUT / 'RESULTS.json').write_bytes(json_bytes(results))
    ledgers = {'RAW.tar.xz': pack(OUT / 'RAW.tar.xz', raw),
               'SOURCE.tar.xz': pack(OUT / 'SOURCE.tar.xz', source)}
    assert sum(v['payload_bytes'] for v in ledgers.values()) < 16 * 1024 * 1024
    (OUT / 'MEMBERS.json').write_bytes(json_bytes(ledgers))
    summary = {
        'scope': 'CLOSED_FULLRESPONDER_READY_ORIGINAL_UNKNOWN_NIN_STARTUP',
        'base_commit': BASE, 'V3_manifest_sha256': MANIFEST_SHA,
        'source': {'posts': 14, 'existing_preimages': 13, 'new_test_files': 1,
                   'production_files': m['production_changed_files'],
                   'Root_clean_before_after_equal_Go_module_entries': 2111,
                   'clean_commit_archive_sha256': ARCHIVE_SHA,
                   'clean_commit_archive_bytes': archive.stat().st_size,
                   'whole_archive_included': False},
        'outcomes': {
            'red': 'Old loaded-only Ready refuses fresh and format2; format3 passes.',
            'initial-failure': '67 outer/148 child pass; one parent and two fixture children fail. Preserve explicit prior Ready role; requested 0644 was masked by 0077. Actual old file mode was not captured.',
            'corrected': results['corrected']['tests'],
        },
        'initial_failure_source_after': 'NOT_RECORDED',
        'initial_findnode_and_race': 'NOT_STARTED',
        'V1_V2_V3': 'All original revisions retained verbatim; V2 rebases exact guard pins/import grouping onto signed seed commit; V3 changes only two assumptions in one test file.',
        'RAW_bytes': {k: r['raw_bytes'] for k, r in results.items()},
        'closure': 'Normal recorded command closure/EOF; no UNKNOWN or retained lock.',
        'tested': ['fresh/format2/format3 journal startup', 'original lifecycle and producer ownership',
                   'logical history and no downtime credit', 'genuine F1/Run earned-class/local signed-answer fixture'],
        'not_proven': ['Physical24h', '512-load or memory bounds', 'P0 admission', 'Public activation',
                       'Unification with separate tagged NativeR entry', 'Historical O1a sender-failure cause'],
        'unchanged': ['ordinary factories Off', 'K2/R1b/R2 unselected', 'age predicate',
                      'original installer and wire contract'],
        'NativeR_app_runtime': 'NOT_STARTED', 'ELF_cache_full_archive_included': False,
        'frozen_source_metadata': 'Original SOURCE_ONLY/status and pending-plan fields remain historical; actual V3 outcome is separately recorded in RESULTS and this summary.',
    }
    (OUT / 'SUMMARY.json').write_bytes(json_bytes(summary))
    names = sorted(p.name for p in OUT.iterdir() if p.is_file() and p.name != 'SHA256SUMS')
    assert len(names) == 8, names
    (OUT / 'SHA256SUMS').write_text(''.join(file_sha(OUT / n) + '  ' + n + '\n' for n in names))
    print(json.dumps({'outer_files': 9, 'SHA256SUMS': file_sha(OUT / 'SHA256SUMS'),
                      'archives': {n: {k: v[k] for k in ['sha256', 'bytes', 'payload_bytes']} |
                                   {'members': len(v['members'])} for n, v in ledgers.items()}}, indent=2))


if __name__ == '__main__':
    main()
