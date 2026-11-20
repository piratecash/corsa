#!/usr/bin/env python3
# coding: utf-8
"""Collect only retained lifecycle evidence; never launch tests, Git or apps."""
from pathlib import Path, PurePosixPath
import hashlib, io, json, lzma, stat, tarfile, sys

REPO=Path('/Users/hades/Documents/repos/corsa')
PREPARATION=REPO/'docs/_internal/d1-artifacts/2026-11-20/d1-initial-fullsync-portable-preparation-v1'
def sha(data):
    return hashlib.sha256(data).hexdigest()

def json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()

def bounded(path):
    s = path.lstat()
    assert stat.S_ISREG(s.st_mode) and s.st_size <= 64 * 1024 * 1024, str(path)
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
    inputs=json.loads(bounded(PREPARATION/'INPUTS.json'))
    for name,r in inputs['entries'].items():
        b=bounded(Path(r['path']))
        assert len(b)==r['bytes'] and sha(b)==r['sha256'],name
    if '--check-pending' in sys.argv:
        assert inputs['final_release']['RESULT_sha256'] is None
        print('FINITE_CLOSED_INPUTS_VERIFIED; FINAL_RELEASE_PENDING; NO_PACKET_WRITTEN')
        return
    final=inputs['final_release']
    assert final['RESULT_sha256'] and final['DATA_reviews'], 'PENDING final actual release DATA binding'
    work=Path(final['work']);b=bounded(work/'RESULT.json')
    assert sha(b)==final['RESULT_sha256']
    result=json.loads(b)
    assert result['status']==final['expected_status'] and result['error'] is None
    assert not result['unknown'] and not result['lock_retained']
    assert [s['phase'] for s in result['steps']]==final['expected_phases']
    assert all(s['exit']==0 and s['owned_group_absent'] and s['pipe_threads_finished'] for s in result['steps'])
    raw,source={},{}
    def add(name,path,category=None):
        data=bounded(path);target=raw if category=='RAW' or name.endswith(('.stdout','.stderr')) else source
        assert name not in target
        target[name]=(data,{'kind':'file','path':str(path),'sha256':sha(data)})
    for n,r in inputs['entries'].items():add(n,Path(r['path']),r['archive'])
    names=set(final['required_files'])
    for s in result['steps']:
        for k in ('stdout','stderr'):
            q=Path(s[k]);assert q.parent==work;names.add(q.name)
        q=Path(s['stdout']).with_suffix('.json');assert q.is_file();names.add(q.name)
    for n in sorted(names):add('runs/final-v3/'+n,work/n)
    maps=[json.loads(bounded(work/n)) for n in ('ROOT-SOURCE-BEFORE.json','ROOT-SOURCE-AFTER.json','CLEAN-SOURCE-BEFORE.json','CLEAN-SOURCE-AFTER.json')]
    assert all(m==maps[0] for m in maps)
    expected=json.loads(bounded(REPO/'docs/_internal/d1-artifacts/2026-11-20/d1-outbound-connect-fullsync-source-v3/SOURCE-MANIFEST.QA.json'))
    assert maps[0]==expected and len(expected)==2114
    for r in final['DATA_reviews']:
        q=Path(r['path']);assert sha(bounded(q))==r['sha256'];add('reviews/'+q.name,q)
    # Derive exact before-images from retained ac61 archive, selected15paths only.
    manifest=json.loads(bounded(REPO/'docs/_internal/d1-artifacts/2026-11-20/d1-outbound-connect-fullsync-source-v3/MANIFEST.json'))
    before={n:r['before_sha256'] for n,r in manifest['files'].items() if r['before_sha256'] is not None}
    assert len(manifest['files'])==15
    with tarfile.open(work/'source.tar','r:') as t:
        found=set()
        for m in t:
            if m.name not in before:continue
            assert m.isfile() and m.size<=2*1024**2
            data=t.extractfile(m).read();assert sha(data)==before[m.name]
            source['preimages/'+m.name]=(data,{'kind':'tar-member','archive':str(work/'source.tar'),'member':m.name,'sha256':sha(data)})
            found.add(m.name)
        assert found==set(before)
    add('collection/INPUTS.json',PREPARATION/'INPUTS.json')
    out=Path(sys.argv[sys.argv.index('--output')+1]) if '--output' in sys.argv else REPO/inputs['output_packet'];assert out.is_absolute();out.mkdir(mode=0o755,parents=True,exist_ok=False)
    infos={'RAW':pack(out/'RAW.tar.xz',raw),'SOURCE':pack(out/'SOURCE.tar.xz',source)}
    (out/'MEMBERS.json').write_bytes(json_bytes(infos))
    (out/'RESULT.json').write_bytes(bounded(work/'RESULT.json'))
    summary={'scope':'INITIAL_OUTBOUND_FULLSYNC_LIFECYCLE_REPAIR_ONLY','base_commit':inputs['base_commit'],'v3_manifest_sha256':inputs['v3_manifest_sha256'],'production_files':4,'V3_all_posts':15,'V2_functional_regression_race':'PASS_ON_EXACT_V2_SUBJECT','V3_release_status':result['status'],'only_script_deferral':'overlaysim: DEFERRED_NOT_PASS','prior_environment_and_fixture_failures_preserved':True,'historical_senderfalse31_95_unique_cause':'UNKNOWN','O1a_metric':'NOT_ACCEPTED_BY_THIS_CHECKPOINT','new_SG512_peak':'NOT_MEASURED','public_activation':'OFF_UNCHANGED','source_records':len(expected),'archives':{k:{n:v for n,v in d.items() if n!='members'} for k,d in infos.items()}}
    v2=json.loads(bounded(Path('/private/tmp/corsa-d1-o1a-initial-fullsync-v2-green-race-ac41ec884ec546f5a4705ce985ccf829/RESULT.json')))
    summary.update(V2_targeted_executions=v2['tests_RAW'],V3_release_packages={'selected':73,'tested_PASS':51,'no_test_files':22},V3_known_regression_parents=9,third_DATA_review='ACTUAL_REVIEWER_INCLUDED_BEFORE_FREEZE_NOT_REQUIRED_AS_GO_TRIPLE_ACK_GATE',environment=result['environment_correction'])
    cleanup=inputs['final_cleanup'];cw=Path(cleanup['work'])
    cr=json.loads(bounded(cw/'RESULT.json'));delta=json.loads(bounded(Path(cleanup['delta_path'])))
    assert sha(bounded(cw/'RESULT.json'))==cleanup['RESULT_sha256'] and cr['status']=='INITIAL_FULLSYNC_FINAL_UNUSED_WRAPPER_CLEANUP_PASS'
    assert cr['tests']=={'outer':12,'children':16} and cr['raw_bytes']==28753 and cr['unknown'] is False and cr['lock_retained'] is False
    fm=[json.loads(bounded(cw/n)) for n in ('ROOT-SOURCE-BEFORE.json','ROOT-SOURCE-AFTER.json','CLEAN-SOURCE-BEFORE.json','CLEAN-SOURCE-AFTER.json')]
    assert all(m==fm[0] for m in fm) and len(fm[0])==2114
    assert {n for n in expected if expected[n]!=fm[0][n]}=={delta['path']} and expected[delta['path']]==delta['before_sha256'] and fm[0][delta['path']]==delta['after_sha256']
    summary['final_cleanup']=dict(cleanup,tests=cr['tests'],normal_commands=2,raw_bytes=28753,source_records=2114,archived_delta='SOURCE/final-cleanup/FINAL-DELTA.json',behavior_change=False)
    (out/'SUMMARY.json').write_bytes(json_bytes(summary))
    (out/'TESTER-DATA.json').write_bytes(json_bytes({'status':'PORTABLE_BYTES_AND_ORIGINS_VERIFIED','scope':'No new test or resource execution; actual test DATA reviews retained separately.','all_origins':len(raw)+len(source),'all_archives_read_back_byte_exact':True,'final_actual_reviews':final['DATA_reviews'],'final_cleanup':dict(cleanup,actual_tests=cr['tests'],knownclosure=True,sole_source_delta=delta)}))
    (out/'prepare_evidence.py').write_bytes(Path(__file__).read_bytes())
    (out/'README.md').write_text('# Initial outbound fullsync lifecycle evidence\n\nActual results and source scopes are in SUMMARY/RESULT; every RAW/SOURCE member has SHA, size and original path in MEMBERS. The deterministic collector preserves genuine RED, V1 fixture failure, accepted V2 normal/race, two wrapper release failures and final ordinary V3 release separately. SOURCE contains exact versions/controllers/maps/selected preimages and environment controls, no ELF/cache/full Git archive.\n\nO1a rates, a future CLI memory peak, the historical native failure cause, and public D1 activation are not accepted by this checkpoint. overlaysim remains the original release script deferral, not PASS. Ordinary corrected release has no outer kernel network/source-write sandbox; original inner SDK fuse remains and release child has022 while owner stays077.\n')
    sums=''.join(file_sha(q)+'  '+q.name+'\n' for q in sorted(out.iterdir()) if q.is_file() and q.name!='SHA256SUMS')
    (out/'SHA256SUMS').write_text(sums)
    print(json.dumps({'output':str(out),'SUMS_sha256':file_sha(out/'SHA256SUMS'),'RAW_members':len(raw),'SOURCE_members':len(source)}))

if __name__=='__main__':main()
