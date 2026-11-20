#!/usr/bin/env python3
"""Collect exact retained SG512 data only; no Git/Go/Docker/application jobs."""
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
RUNTIME = PRIVATE / 'd1-sg512-shared-ready-nin-runtime-v1'
WORK = RUNTIME / 'runs/churn512-6e69e38f5a45b2a93c5a85c598700541'
BUILD = Path('/private/tmp/corsa-d1-o1a-sg512-nin-daemon-build-24a0c148bd944a728c1f281b9b9dcea9')
QA = Path('/private/tmp/corsa-d1-o1a-sg512-shared-nin-artifact-qa-a9d5078a8c8c4e8c88efc13cfc181992')
ARTIFACT = PRIVATE / 'd1-sg512-shared-ready-nin-source-draft-v1'
GUARDS = PRIVATE / 'd1-sg512-shared-ready-nin-guard-qa-v1'
SEMANTIC = PRIVATE / 'd1-sg512-shared-ready-nin-semantic-qa-v1'
SUPPORT = PRIVATE / 'd1-churn512-runtime-inert-v7'
BASE = '87528c0974497234235fa62df666cc8cc04cdeb5'
RESULT_SHA = 'a8d458525269472a82eca924283318bb208066183f4cdd37d61a61cefc2a6bcf'
CLI_SHA = '77a15ad10d300cda03d059bb45bcc1dc30298568429365f94f9895016ced1466'


def sha(data):
    return hashlib.sha256(data).hexdigest()


def json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()


def bounded(path, limit=1024 * 1024):
    s = path.lstat()
    assert stat.S_ISREG(s.st_mode) and s.st_size <= limit, str(path)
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
    path.write_bytes(lzma.compress(buf.getvalue(), format=lzma.FORMAT_XZ, preset=6))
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

    def add(target, name, path, limit=1024 * 1024):
        assert name not in target
        data = bounded(path, limit)
        target[name] = (data, {'kind': 'file', 'path': str(path), 'sha256': sha(data)})
        return data

    result = json.loads(bounded(WORK / 'result.json'))
    assert sha(bounded(WORK / 'result.json')) == RESULT_SHA
    assert result['status'] == 'SCOPED_SUCCESS' and result['measurement_qualified'] is True
    assert result['source_commit'] == BASE and result['physical_closure'] == 'KNOWN'
    handoff = json.loads(bounded(RUNTIME / 'HANDOFF.json'))
    assert sha(bounded(RUNTIME / 'HANDOFF.json')) == result['handoff_sha256']
    assert handoff['files']['corsad']['sha256'] == CLI_SHA
    # All 70 original child indices, both streams, including empty files.
    for index in range(70):
        for suffix in ['out', 'err']:
            add(raw, 'runtime/child-' + str(index) + '.' + suffix,
                WORK / ('child-' + str(index) + '.' + suffix), 36 * 1024 * 1024)
    assert sum(len(d) for d, _ in raw.values()) == 24329943
    for name in ['result.json', 'commands.json', 'inputs-manifest.json',
                 'ROOT-DATA.json', 'REVIEWER-DATA.json', 'ROOT-FRESH-CLOSURE.json']:
        add(source, 'runtime-result/' + name, WORK / name)
    runtime_names = ['prepare.py', 'test_prepare.py', 'PINNED.PENDING.json', 'PINNED.json',
                     'HANDOFF.PENDING.json', 'HANDOFF.PREPARED.json', 'HANDOFF.json',
                     'ONE-ATTEMPT-CLAIM.json', 'README.md', 'ACTUAL-BUILD-DATA.json',
                     'SOURCE-CHECKS.json', 'PREPARE-DELTA.diff', 'SOURCE.json', 'SHA256SUMS',
                     'STAGING-DATA.json', 'READONLY-PREFLIGHT.json',
                     'ROOT-PREPARED-DATA.json', 'ROOT-READINESS.json']
    for name in runtime_names:
        add(source, 'runtime-binding/' + name, RUNTIME / name)
    for name in ['host.py', 'worker.py', 'verify_churn.py', 'run_host.py', 'netprofile.py',
                 'network-profile.json', 'canonical/sg32_host.py', 'canonical/sg32_common.py',
                 'canonical/sg32_service.py', 'canonical/clockprobe.py']:
        add(source, 'unchanged-runtime/' + name, SUPPORT / name)
    for name, prefix, work in [
        ('build', 'build', BUILD), ('QA', 'QA', QA),
    ]:
        r = json.loads(bounded(work / 'RESULT.json'))
        for step in r['steps']:
            for stream in ['stdout', 'stderr']:
                p = Path(step[stream])
                add(raw, prefix + '/' + p.name, p)
        metadata = ['RESULT.json', 'ROOT-DATA.json', 'REVIEWER-DATA.json']
        if name == 'build':
            metadata += ['ROOT-SOURCE-BEFORE.json', 'ROOT-SOURCE-AFTER.json',
                         'COMPILED-SOURCE-BEFORE.json', 'COMPILED-SOURCE-AFTER.json']
        else:
            metadata += ['ROOT-SOURCE-BEFORE.json', 'ROOT-SOURCE-AFTER.json',
                         'BASE-SOURCE-BEFORE.json', 'BASE-SOURCE-AFTER.json',
                         'ARTIFACT-QA-SOURCE-BEFORE.json', 'ARTIFACT-QA-SOURCE-AFTER.json']
        for name in metadata:
            add(source, prefix + '-result/' + name, work / name)
    for name in ['corsa-root-sg512-nin-runtime-launch', 'corsa-root-sg512-nin-preflight',
                 'corsa-root-sg512-nin-runtime-pure']:
        for suffix in ['stdout', 'stderr']:
            add(raw, 'Root-controls/' + name + '.' + suffix,
                Path('/private/tmp') / (name + '.' + suffix))
    for name in ['corsa-root-sg512-nin-runtime-stage.json', 'corsa-root-sg512-nin-build-launch.json',
                 'corsa-root-sg512-nin-qa-launch.json']:
        add(source, 'Root-controls/' + name, Path('/private/tmp') / name)
    for name in ['corsa-sg512-nin-build.py', 'corsa-sg512-nin-qa.py',
                 'corsa-root-sg512-nin-runtime-data.py', 'corsa-sg512-nin-cli-data-review.py',
                 'corsa-sg512-shared-nin-actual-tester.py']:
        add(source, 'controllers/' + name, Path('/private/tmp') / name)
    add(source, 'controllers/common.py', PRIVATE / 'd1-o1a-capexec-seccomp-build-v1/common.py')

    # Only the five exact artifact posts enter the CLI; guards and semantic test
    # are preserved separately and never relabelled as artifact/runtime code.
    artifact_manifest = json.loads(bounded(ARTIFACT / 'MANIFEST.json'))
    for name in ['MANIFEST.json', 'SOURCE.json', 'SHA256SUMS', 'SOURCE-CHECKS.json',
                 'README.md', 'OVERLAY.diff', 'SG512-CONSTRUCTION-ONLY.diff',
                 'SHARED-PREP-REFERENCE.txt', 'SOURCE-MANIFEST.BASE.json',
                 'SOURCE-MANIFEST.OVERLAY.json']:
        add(source, 'artifact-source/' + name, ARTIFACT / name)
    for name, row in artifact_manifest['overlay_files'].items():
        data = add(source, 'artifact-source/posts/' + name, ARTIFACT / 'posts' / name)
        assert sha(data) == row['after_sha256']
    archive = BUILD / 'source.tar'
    archive_sha = file_sha(archive)
    found = set()
    with tarfile.open(archive, 'r:') as tar:
        for m in tar:
            if m.name not in artifact_manifest['overlay_files']:
                continue
            assert m.isfile() and m.name not in found and m.size <= 1024 * 1024
            data = tar.extractfile(m).read()
            assert sha(data) == artifact_manifest['overlay_files'][m.name]['before_sha256']
            source['artifact-preimages/' + m.name] = (data, {
                'kind': 'tar-member', 'path': str(archive), 'archive_sha256': archive_sha,
                'member': m.name, 'sha256': sha(data),
            })
            found.add(m.name)
    assert len(found) == 5
    guard_manifest = json.loads(bounded(GUARDS / 'MANIFEST.json'))
    for folder, prefix, names in [
        (GUARDS, 'QA-source/guards', ['MANIFEST.json', 'SOURCE.json', 'SHA256SUMS',
                                    'README.md', 'check_source.py', 'GUARD-QA.diff',
                                    'SELECTORS.json', 'SOURCE-MANIFEST.QA.json']),
        (SEMANTIC, 'QA-source/semantic', ['MANIFEST.json', 'SOURCE.json', 'SHA256SUMS', 'README.md']),
    ]:
        for name in names:
            add(source, prefix + '/' + name, folder / name)
        meta = json.loads(bounded(folder / 'MANIFEST.json'))
        posts = meta.get('files', meta.get('posts'))
        assert isinstance(posts, dict)
        for name in posts:
            add(source, prefix + '/posts/' + name, folder / 'posts' / name)
    reviews = {
        'TESTER-RUNTIME.json': PRIVATE / 'd1-sg512-shared-ready-nin-runtime-actual-tester-v1/REVIEW.json',
        'TESTER-BUILD.json': PRIVATE / 'd1-sg512-shared-ready-nin-build-actual-tester-v1/REVIEW.json',
        'ARCHITECT-BUILD.json': PRIVATE / 'd1-sg512-shared-ready-nin-cli-architect-data-v1/REVIEW.json',
        'ARCHITECT-PREPARED.json': PRIVATE / 'd1-sg512-shared-ready-nin-runtime-architect-data-v1/REVIEW.json',
        'REVIEWER-PREPARED.json': Path('/private/tmp/corsa-critic-sg512-shared-nin-runtime-prepared-review.json'),
    }
    for name, path in reviews.items():
        data = add(source, 'reviews/' + name, path)
        if name == 'TESTER-RUNTIME.json':
            (OUT / 'TESTER-DATA.json').write_bytes(data)
    # Old observations stay in their immutable packages; only readable receipts
    # are retained here to identify the separate subject of the comparison.
    old_evidence = REPO / 'docs/operations/evidence/d1-churn512-current-2026-11-20'
    old_result = json.loads(bounded(old_evidence / 'result.json'))
    for name in ['result.json', 'HANDOFF.json']:
        add(source, 'previous-subject/' + name, old_evidence / name)
    current_build = json.loads(bounded(BUILD / 'RESULT.json'))
    current_qa = json.loads(bounded(QA / 'RESULT.json'))
    (OUT / 'RESULTS.json').write_bytes(json_bytes({'runtime': result, 'build': current_build,
                                                  'QA': current_qa}))
    ledgers = {'RAW.tar.xz': pack(OUT / 'RAW.tar.xz', raw),
               'SOURCE.tar.xz': pack(OUT / 'SOURCE.tar.xz', source)}
    assert sum(x['payload_bytes'] for x in ledgers.values()) < 48 * 1024 * 1024
    (OUT / 'MEMBERS.json').write_bytes(json_bytes(ledgers))
    comparison = {key: {'old': old_result['measurement'][key], 'current': result['measurement'][key],
                        'difference': result['measurement'][key] - old_result['measurement'][key]}
                  for key in ['service_peak_bytes', 'inclusive_group_cpu_usec']}
    for key in ['driver_peak_bytes', 'driver_inclusive_cpu_usec']:
        comparison[key] = {'old': old_result['driver_measurement'][key],
                           'current': result['driver_measurement'][key],
                           'difference': result['driver_measurement'][key] - old_result['driver_measurement'][key]}
    summary = {
        'status': 'SCOPED_SG512_RESOURCE_QUALIFIED', 'base_commit': BASE,
        'CLI_sha256': CLI_SHA, 'runtime_result_sha256': RESULT_SHA,
        'artifact_subject': 'Signed875 + exactly5 privateposts; fresh2111 Go/module manifest, notold2498/role34',
        'QA_subject': 'Base5 controlfunctions separately; artifact13guardposts+1newsemantic test. ArtifactQA31functions,113children; no test-only overlay in CLI.',
        'QA': current_qa['tests_RAW'],
        'workload': {'populations': [512, 256, 512, 0], 'identities': 768, 'signed_answers': 896,
                     'distinct_targets': 512, 'retained_original_and_fresh_replacement_ConnIDs': True},
        'resource_profile': {'service': '1CPU/512000000B/64PID/noSwap',
                             'driver': '1CPU/256MiB/32PID/noSwap', 'timers': '180+30s unchanged'},
        'measurement': result['measurement'], 'driver_measurement': result['driver_measurement'],
        'samples': {'count': 202, 'max_gap_ns': 542368334},
        'final_intake': {'Offered': 896, 'Committed': 896, 'Taken': 896, 'Answered': 896,
                         'Refused': 0, 'Replaced': 0, 'Violations': 0, 'Saturated': False},
        'comparison_to_separate_old08c_artifact': comparison,
        'comparison_scope': 'Two retained single observations; no old rerun, statistical result or causal N-in cost inference.',
        'RAW_complete': True, 'runtime_RAW_members': 140, 'runtime_RAW_bytes': 24329943,
        'closure': 'All66 recordedcommands0; both streams fullEOF/normal0;4owncontainers+3volumes removed/freshRootexactabsence; ownlockgone.',
        'historical_host_PID_PGID': 'NOT_RECORDED_BY_REUSED_ENGINE; source indices are not PIDs. Rootterminal48434normal0 attestation retained.',
        'Unknown_Nin_scope': 'Original fresh Unknown startup selected by pinned sharedReady factory; not mature N-in, physical24h or active-priority qualification.',
        'unproven': ['processRSS', 'preparer/topologycost', 'keeper/driverlateexit_tail',
                    'sharedpageattribution', 'matureNin/physical24h', 'Nin_onlycausality',
                    'allD1workloads/O1a/P0/G2/publicactivation'],
        'build_source_archive_sha256_only_not_included': archive_sha,
        'excluded': ['ELF files', 'Caches', 'Whole Git/source archives', 'Foreign files'],
    }
    (OUT / 'SUMMARY.json').write_bytes(json_bytes(summary))
    names = sorted(p.name for p in OUT.iterdir() if p.is_file() and p.name != 'SHA256SUMS')
    assert len(names) == 8, names
    (OUT / 'SHA256SUMS').write_text(''.join(file_sha(OUT / n) + '  ' + n + '\n' for n in names))
    print(json.dumps({'files': 9, 'SHA256SUMS': file_sha(OUT / 'SHA256SUMS'),
                      'archives': {n: {'members': len(v['members']), 'payload_bytes': v['payload_bytes'],
                                        'bytes': v['bytes'], 'sha256': v['sha256']}
                                   for n, v in ledgers.items()}}, indent=2))


if __name__ == '__main__':
    main()
