"""Fixed retained-data collector; no Git, compiler, application, VM or signals."""
from pathlib import Path, PurePosixPath
import hashlib
import importlib.util
import io
import json
import sys
import tarfile

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
DAY = REPO / 'docs/_internal/d1-artifacts/2026-11-20'
DATA = Path('/private/tmp/corsa-o1a-outbound-periodic-inputs-811365f1b7174cceb8bfa50cf6051014')
WORK = {
    'qa': Path('/private/tmp/corsa-d1-o1a-outbound-private-goqa-e23efb63658d414bb3aa79ce41c41d8e'),
    'four-build': Path('/private/tmp/corsa-o1a-outbound-private-elf-build-e281eee0615a4584b8eb9c97f02f727b'),
    'source-data': Path('/private/tmp/corsa-d1-o1a-outbound-periodic-source-data-686290924df041d997a1a3f3e09ed2a7'),
    'pid1-build': Path('/private/tmp/corsa-d1-o1a-outbound-periodic-pid1-b044e945f51c4469a37f0d8ccd98936f'),
    'capexec-build': Path('/private/tmp/corsa-d1-o1a-outbound-periodic-capexec-818f909510d044458ca864bc3608018e'),
    'pack': Path('/private/tmp/corsa-d1-o1a-initrd-data-assembly-07c6145191984b76b1f5b761112a95c4'),
    'binding': Path('/private/tmp/corsa-d1-o1a-outbound-periodic-runtime-data-dbe970b86a1049aa8c6b7edf136c40e0'),
    'native': Path('/private/tmp/corsa-d1-o1a-native-1682f7779e7d37decca879931934ed7f'),
}
PACKAGES = {
    'subject': 'd1-o1a-outbound-private-source-v1',
    'qa': 'd1-o1a-outbound-private-goqa-v1',
    'four-build': 'd1-o1a-outbound-private-elf-build-v1',
    'source-producer': 'd1-o1a-outbound-periodic-input-rebind-v2',
    'pid1-build': 'd1-o1a-outbound-periodic-pid1-build-v1',
    'capexec-build': 'd1-o1a-outbound-periodic-capexec-build-v1',
    'pack': 'd1-o1a-outbound-periodic-initrd-v1',
    'binding': 'd1-o1a-outbound-periodic-rebind-v1',
    'runtime': 'd1-o1a-outbound-periodic-runtime-v1',
    'purpose': 'd1-o1a-periodic-purpose-v1',
    'qa-tester': 'd1-o1a-outbound-private-qa-actual-tester-v1',
    'qa-architect': 'd1-o1a-outbound-private-qa-architect-data-v1',
    'four-architect': 'd1-o1a-outbound-four-elf-architect-data-v1',
    'source-architect': 'd1-o1a-outbound-periodic-inputs-architect-data-v1',
    'source-tester': 'd1-o1a-outbound-periodic-inputs-actual-tester-v1',
    'helpers-architect': 'd1-o1a-outbound-periodic-helper-architect-data-v1',
    'pack-architect': 'd1-o1a-outbound-periodic-pack-architect-data-v1',
    'pack-tester': 'd1-o1a-outbound-periodic-initrd-actual-tester-v1',
    'runtime-architect': 'd1-o1a-outbound-periodic-runtime-architect-data-v1',
    'native-tester': 'd1-o1a-outbound-periodic-native-actual-tester-v1',
}
RAW, SOURCE, ORIGINS = {}, {}, {}
BINDING = {'workload': 'periodic', 'attempt_id': '1682f7779e7d37decca879931934ed7f',
           'profile_sha256': '28e76a342c9b28b8a2e1495f181f2463b35c04d64a268c705b55d789edd7791d',
           'source_commit': '4fcc2f7245095fc43d2225f0f0065f4ce3b26113'}


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path):
    path = Path(path)
    assert path.is_file() and not path.is_symlink() and path.stat().st_size <= 16 * 1024**2
    raw = path.read_bytes()
    assert len(raw) <= 16 * 1024**2 and not raw.startswith(b'\x7fELF')
    return raw


def add(table, name, path):
    n = PurePosixPath(name)
    assert name not in table and n.as_posix() == name and not n.is_absolute() and '..' not in n.parts
    raw = read(path)
    table[name] = raw
    ORIGINS[('RAW/' if table is RAW else 'SOURCE/') + name] = {
        'path': str(Path(path).resolve()), 'bytes': len(raw), 'sha256': sha(raw)}


def write(name, value):
    (HERE / name).write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + '\n')


def result_path(work):
    return work / ('result.json' if (work / 'result.json').is_file() else 'RESULT.json')


def collect():
    assert not RAW and not SOURCE and not ORIGINS
    for label, work in WORK.items():
        if label == 'native':
            names = ['console.raw', 'native.jsonl', 'stderr.raw', 'controller-result.json', 'receipt.json',
                     'expected.json', 'worker-start.json', 'lock-binding.json', 'ROOT-DATA.json',
                     'TESTER-DATA.json', 'REVIEWER-DATA.json', 'REVIEWER-CAPSULE-INVENTORY.json', 'ACK.json']
            for name in names:
                add(RAW, label + '/' + name, work / name)
            # Keep any additional final actor/capsule receipts without inventing absent records.
            for path in sorted(work.glob('*.json')):
                if path.name not in names:
                    add(RAW, label + '/' + path.name, path)
            continue
        result = json.loads(read(result_path(work)))
        paths = sorted((work / 'raw').iterdir()) if label == 'four-build' else [
            Path(step[k]) for step in result['steps'] for k in ('stdout', 'stderr')]
        if label != 'four-build':
            paths += sorted(work.glob('[0-9][0-9]-*.json'))
        for path in paths:
            assert path.is_file()
            add(RAW, label + '/' + path.relative_to(work).as_posix(), path)
        add(RAW, label + '/RESULT.json', result_path(work))
        for path in sorted(work.glob('*DATA.json')):
            add(RAW, label + '/' + path.name, path)
    for label, name in PACKAGES.items():
        for path in sorted((DAY / name).iterdir()):
            if path.is_file() and path.suffix not in ('.xz', '.gz'):
                add(SOURCE, label + '/' + path.name, path)
    subject = DAY / PACKAGES['subject']
    manifest = json.loads(read(subject / 'MANIFEST.json'))
    for field, folder in [('files', 'posts'), ('QA_only_files', 'qa-posts')]:
        for name, wanted in manifest[field].items():
            path = subject / folder / name
            assert sha(read(path)) == wanted.get('after_sha256', wanted.get('sha256'))
            add(SOURCE, folder + '/' + name, path)
    for name in ['RESULT.json', 'SOURCE-ARCHIVE.json', 'EXPORTER-REUSE.json', 'ROOT-DATA.json',
                 'REVIEWER-DATA.json', 'periodic.json', 'component.json', 'pid1-source.diff', 'capexec-source.diff']:
        add(SOURCE, 'prepared-data/' + name, DATA / name)
    data = json.loads(read(DATA / 'RESULT.json'))
    for group, record in data['helper_sources'].items():
        for name, wanted in record['source_files'].items():
            path = DATA / group / name
            assert wanted == {'bytes': len(read(path)), 'sha256': sha(read(path))}
            add(SOURCE, 'actual-helper-source/' + group + '/' + name, path)
        sums = DATA / group / 'SHA256SUMS'
        assert sha(read(sums)) == record['source_sums_sha256']
        add(SOURCE, 'actual-helper-source/' + group + '/SHA256SUMS', sums)
    # Archive itself remains at its original private path; complete selected source
    # payloads and both canonical manifests already travel in the full native capsule.
    source_archive = DATA / 'guest-sources.tar.gz'
    assert source_archive.stat().st_size == 4922462 and sha(read(source_archive)) == '9e9ffb4553041acc92e24bd60bc9cb7c144717ff44301bbc043359ba2ab5d742'
    for name in ['QA-SOURCE-MANIFEST.json', 'ARTIFACT-SOURCE-MANIFEST.json']:
        add(SOURCE, 'qa/' + name, WORK['qa'] / name)
    for name in ['source-before.json', 'source-after.json']:
        add(SOURCE, 'four-build/' + name, WORK['four-build'] / name)
    after = json.loads(read(WORK['four-build'] / 'source-after.json'))
    assert len(after) == 2450 and read(WORK['four-build'] / 'source-before.json') == read(WORK['four-build'] / 'source-after.json')
    assert sha(read(WORK['four-build'] / 'source-after.json')) == 'cc36ab960c7b7ff58c742f37825622768ab7f6e8c8cf24fbac2494df7189b3e3'
    for path in sorted((DAY / PACKAGES['four-build'] / 'source-api-module').rglob('*')):
        if path.is_file():
            add(SOURCE, 'original-Go-API-module/' + path.relative_to(DAY / PACKAGES['four-build'] / 'source-api-module').as_posix(), path)
    add(SOURCE, 'pack/periodic.assembly.json', WORK['pack'] / 'periodic.assembly.json')
    for name in ['corsa-outbound-periodic-source-data.py', 'corsa-outbound-periodic-runtime-data.py',
                 'corsa-outbound-periodic-native-data-review.py', 'corsa-outbound-periodic-input-data-review.py',
                 'corsa-outbound-periodic-cpio-data-review.py', 'corsa-outbound-periodic-pack-readback.py',
                 'corsa-root-outbound-periodic-stop-audit.py', 'corsa-critic-periodic-stop-review.py',
                 'corsa-critic-periodic-pack-audit.py']:
        add(SOURCE, 'readback-controllers/' + name, Path('/private/tmp') / name)
    for label, path in [
        ('journal_capsule.py', DAY / 'd1-o1a-guest-preparation-v1/journal_capsule.py'),
        ('capture_worker.py', DAY / 'd1-o1a-host-capture-v1/capture_worker.py'),
        ('prepare_sources.py', DAY.parent / '2026-11-18/d1-o1a-guest-source-inputs/prepare_sources.py'),
        ('package_initrd.py', DAY / 'd1-full512-devnull-fix-v1/package_initrd.py')]:
        add(SOURCE, 'accepted-lineage/' + label, path)
    decoder_path = DAY / 'd1-o1a-guest-preparation-v1/journal_capsule.py'
    spec = importlib.util.spec_from_file_location('portable_periodic_capsule', decoder_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    capsule = module.decode(RAW['native/console.raw'], BINDING)
    assert len(capsule) == 1351
    sources, failed = 0, []
    for name, raw in capsule.items():
        if name.endswith('.go'):
            assert sha(raw) == after[name.split('/', 2)[2]]
            sources += 1
        else:
            assert name.endswith('/MANIFEST.sha256') or name.endswith('.failed')
            key = 'capsule/' + name
            RAW[key] = raw
            ORIGINS['RAW/' + key] = {'decoded_from': 'RAW/native/console.raw', 'binding': BINDING,
                                     'bytes': len(raw), 'sha256': sha(raw)}
            if name.endswith('.failed'):
                failed.append(name)
    assert sources == 1348 and len(failed) == 1
    qa = json.loads(read(result_path(WORK['qa'])))
    assert qa['error'] is None and sum(len(v['passed']) for v in qa['tests'].values()) == 49
    assert sum(v['child_passes'] for v in qa['tests'].values()) == 314
    assert qa['artifact_snapshot_files'] == 2450 and qa['QA_snapshot_files'] == 2458
    return data


def pack(name, files):
    assert len(files) <= 512 and sum(map(len, files.values())) <= 64 * 1024**2
    path = HERE / (name + '.tar.xz')
    with tarfile.open(path, 'w:xz', format=tarfile.USTAR_FORMAT, preset=6) as out:
        for n, raw in sorted(files.items()):
            member = tarfile.TarInfo(n)
            member.size, member.mode = len(raw), 0o644
            member.uid = member.gid = member.mtime = 0
            member.uname = member.gname = ''
            out.addfile(member, io.BytesIO(raw))
    seen = set()
    with tarfile.open(path, 'r:xz') as inp:
        for member in inp:
            assert member.isfile() and not member.pax_headers and member.name not in seen
            assert member.uid == member.gid == member.mtime == 0 and member.mode == 0o644
            assert inp.extractfile(member).read() == files[member.name]
            seen.add(member.name)
    assert seen == files.keys()
    write(name + '-MEMBERS.json', {n: {'bytes': len(v), 'sha256': sha(v)} for n, v in sorted(files.items())})
    return {'members': len(files), 'payload_bytes': sum(map(len, files.values())), 'sha256': sha(read(path))}


def main():
    collect()
    native = json.loads(read(WORK['native'] / 'REVIEWER-DATA.json'))
    assert native['status'] == 'ACCEPTED_VM_STOPPED_ONLY' and native['functional_result'] == 'GoFAIL_480.64s'
    assert native['first_observer_leaf_from_original_console'] == 'observer_full_send_finish_sender_false'
    ack = json.loads(read(WORK['native'] / 'ACK.json'))
    assert ack['go_fail_preserved'] is True and ack['scope'] == 'NORMAL_VM_STOP_ACK_ONLY'
    for role, row in ack['reviews'].items():
        assert sha(read(row['path'])) == row['sha256'] and row['status'] == 'ACCEPTED_VM_STOPPED_ONLY'
    raw, source = pack('RAW', RAW), pack('SOURCE', SOURCE)
    summary = {
        'scope': 'INSTRUMENTED_OFF_PERIODIC_BASELINE_FAILED_NO_METRIC_ACCEPTANCE',
        'purpose': 'O1A_INSTRUMENTED_PERIODIC_BASELINE', 'attempt_id': BINDING['attempt_id'],
        'lineage_commit': BINDING['source_commit'], 'lineage_claim': 'Historical4fcc Off reference plus explicit reviewed fixture/meter/private diagnostic changes; not unmodified4fcc or enabled current PR6.',
        'capsule_binding': BINDING, 'compiled_source_manifest': 'cc36ab960c7b7ff58c742f37825622768ab7f6e8c8cf24fbac2494df7189b3e3',
        'measured_640_manifest': '2b36ebe55fc19a8c7d0eabf1bdc8f5cf4eabb417d1e083d6654448caa857abe3',
        'stand_708_manifest': '78d671b120e64887b7a7a7c827d3c114a4d03c0fa1f4aee861fbd3fa7ce3185e',
        'source_archive_origin': {'path': str(DATA / 'guest-sources.tar.gz'), 'bytes': 4922462, 'sha256': '9e9ffb4553041acc92e24bd60bc9cb7c144717ff44301bbc043359ba2ab5d742', 'portable_duplicate': False, 'retained_privately': True, 'portable_source_payloads': 'Full1351-file native capsule in RAW/native/console.raw:1348 selected source payloads +2canonical manifests +failed record'},
        'profile': {'sha256': BINDING['profile_sha256'], 'duration_s': 390, 'startup_lead_s': 90, 'begin_offset_s': 120, 'end_offset_s': 360, 'Go_timeout_s': 540, 'C_timeout_s': 570, 'outer_s': 700},
        'QA': {'outer': 49, 'child': 314, 'status': 'PASS', 'scope': 'Private subject unit/codec QA,2450artifact plus8QA-only files'},
        'functional_outcome': 'GoFAIL480.64s', 'first_leaf': 'observer_full_send_finish_sender_false', 'observer_reason': 31, 'transport_stage': 95,
        'specific_producer_refusal_branch': 'UNKNOWN', 'accepted_frame_count_or_partial_write_cause': 'UNKNOWN', 'rates_Bps': 'UNKNOWN', 'metric_PASS': False,
        'native': {'normal_worker_exit': 0, 'normal_test_exit': 1, 'normal_export_exit': 0, 'all_children_reaped': True, 'TERM_or_KILL': False, 'stop_ns': 482264205000, 'worker_reaped_ns': 482291468000, 'console_bytes': 6924555, 'native_bytes': 992, 'stderr_bytes': 0, 'physical_XPC_resources': 'UNKNOWN', 'ACK': 'STOP_ONLY_COMPLETED'},
        'separate_defect_source': {'commit': '2bc7d8486b77e44865d0d873704994f67d4c79f2', 'path': 'internal/core/node/find_node_native_full_responder.go', 'sha256': '47d19a41bc3201e30a601ebb764d0e207d67bb379954746fdb8805c6f54dba3e', 'not_this_baseline_entry': True},
        'separate_code_defect': 'Tagged enabled Native constructor rejects listener seed0 while original one-seed plan uses dialer10000/listener0. Not executed by this Off baseline; not its proven failure cause. Fix/review belongs to separate engineering slice.',
        'historical_97a9_2c751_30s_480s_same_inner_cause': 'UNKNOWN', 'current_enabled_candidate_runtime': 'NOT_STARTED', 'identical_repeat': False,
        'prior_evidence': '../d1-zero-offer-native-2026-11-20', 'archives': {'RAW': raw, 'SOURCE': source},
        'no_binary_or_private_key_material': True, 'whole_D1_G2_512_K11_release_claim': False}
    write('SUMMARY.json', summary)
    write('ORIGINS.json', ORIGINS)
    files = sorted(p for p in HERE.iterdir() if p.is_file() and p.name != 'SHA256SUMS')
    assert len(files) == 8
    (HERE / 'SHA256SUMS').write_text(''.join(sha(read(p)) + '  ' + p.name + '\n' for p in files))
    print(json.dumps({'top_files': len(files) + 1, 'archives': summary['archives'], 'SUMS': sha(read(HERE / 'SHA256SUMS'))}))


if __name__ == '__main__':
    main()
