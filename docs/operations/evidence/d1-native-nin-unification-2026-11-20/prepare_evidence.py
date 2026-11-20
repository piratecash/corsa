#!/usr/bin/env python3
"""Collect retained Native/N-in evidence; no Git/Go/VM/application execution."""
from pathlib import Path, PurePosixPath
import collections
import hashlib
import io
import json
import lzma
import stat
import tarfile
REPO=Path('/Users/hades/Documents/repos/corsa')
PRIVATE=REPO/'docs/_internal/d1-artifacts/2026-11-20'
OUT=Path(__file__).resolve().parent
FROZEN=PRIVATE/'d1-pr6-nin-native-unification-source-v1'
GREEN=Path('/private/tmp/corsa-d1-o1a-native-nin-composition-clean-green-race-3cd1419a2c9948949013af2ea6d233bc')
RED=Path('/private/tmp/corsa-d1-o1a-native-nin-composition-red-a5b8fd1af19144108e2f5717de9682d0')
BASE='a73cfe9f0dc8ce68e39b8fb74b57c6e291a39675'
MANIFEST_SHA='4cf0133e0de4117c12415c3d1865c120d39acf0f7406236118f59b1a2ac0ecba'
SOURCE_SHA='66ed28ebc93a78aa19be898234cdea0018cbfe759e3b5bb2fb924012a53b3d87'
GREEN_SHA='a23472a2f4c4792c78930141c7cf2dd11c7b2437e1d6ec51993eeaf60953ee40'
RED_SHA='135213cc5955b2b9d0e227295d739e9ba4e86067027e80f8c0b51fa3dae5d65e'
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
    raw,source={},{}
    def add(target,name,path):
        assert name not in target
        data=bounded(path)
        target[name]=(data,{'kind':'file','path':str(path),'sha256':sha(data)})
        return data
    m=json.loads(bounded(FROZEN/'MANIFEST.json'))
    assert sha(bounded(FROZEN/'MANIFEST.json'))==MANIFEST_SHA and m['base_commit']==BASE and len(m['files'])==15
    assert sha(bounded(FROZEN/'SOURCE.json'))==SOURCE_SHA
    sf=json.loads(bounded(FROZEN/'SOURCE.json'))
    for name,row in sf['files'].items():
        b=add(source,'frozen/'+name,FROZEN/name)
        assert len(b)==row['bytes'] and sha(b)==row['sha256']
    for name in ['SOURCE.json','SHA256SUMS']:
        add(source,'frozen/'+name,FROZEN/name)
    for name in ['MANIFEST.DESCRIPTIVE-INTERMEDIATE.json','RECOVERY.json','METADATA-ONLY.diff']:
        add(source,'metadata-recovery/'+name,PRIVATE/'d1-pr6-nin-native-unification-metadata-recovery-v1'/name)
    intermediate=json.loads(source['metadata-recovery/MANIFEST.DESCRIPTIVE-INTERMEDIATE.json'][0])
    assert intermediate['files']==m['files'] and intermediate['RED']==m['RED']
    assert sha(source['metadata-recovery/MANIFEST.DESCRIPTIVE-INTERMEDIATE.json'][0])=='ceaa9a5e47033ac6366e5279c2e4f18bc58a2b138b5bbe94a3cae4b4ccf422b1'
    for name in ['corsa-native-nin-composition-red.py','corsa-native-nin-composition-clean-green-race.py',
                 'native-nin-unification-architect-data.py','corsa-root-native-nin-data.py',
                 'corsa-critic-native-nin-green-review.py','corsa-critic-native-nin-red-review.py']:
        add(source,'controllers-and-readback/'+name,Path('/private/tmp')/name)
    add(source,'controllers-and-readback/common.py',PRIVATE/'d1-o1a-capexec-seccomp-build-v1/common.py')
    add(source,'reviews/CODE-REVIEW.json',Path('/private/tmp/corsa-critic-nin-native-unification-source-review.json'))
    tester=add(source,'reviews/TESTER-DATA.json',PRIVATE/'d1-pr6-native-nin-unification-architect-data-v1/REVIEW.json')
    (OUT/'TESTER-DATA.json').write_bytes(tester)
    results={}
    for label,work,wanted in [('red',RED,RED_SHA),('green',GREEN,GREEN_SHA)]:
        data=add(source,'runs/'+label+'/RESULT.json',work/'RESULT.json');assert sha(data)==wanted
        r=results[label]=json.loads(data)
        assert not r['unknown'] and not r['lock_retained']
        for i,step in enumerate(r['steps'],1):
            assert step['reason'] is None and step['owned_group_absent'] and step['pipe_threads_finished']
            add(source,'runs/'+label+'/'+f'{i:02d}-{step["phase"]}.json',work/f'{i:02d}-{step["phase"]}.json')
            for stream in ['stdout','stderr']:
                add(raw,label+'/'+Path(step[stream]).name,Path(step[stream]))
        assert sum(len(data) for n,(data,_) in raw.items() if n.startswith(label+'/'))==r['raw_bytes']
        for name in ['SOURCE-BEFORE.json','SOURCE-AFTER.json']:
            add(source,'runs/'+label+'/'+name,work/name)
        if label=='green':
            for name in ['CLEAN-SOURCE-BEFORE.json','CLEAN-SOURCE-AFTER.json','SELECTED-TESTS.json','ROOT-DATA.json','REVIEWER-DATA.json']:
                add(source,'runs/'+label+'/'+name,work/name)
        else:
            for name in ['overlay.json','REVIEWER-DATA.json']:
                add(source,'runs/'+label+'/'+name,work/name)
    assert results['red']['status']=='EXPECTED_NATIVE_NIN_COMPOSITION_RED_CONFIRMED' and results['red']['steps'][0]['exit']==1
    assert results['green']['status']=='NATIVE_NIN_COMPOSITION_GREEN_RACE_PASS' and len(results['green']['steps'])==4 and all(s['exit']==0 for s in results['green']['steps'])
    selected=json.loads(bounded(GREEN/'SELECTED-TESTS.json'));derived={}
    for i,phase in [(2,'node'),(3,'findnode'),(4,'nin-race')]:
        events=[json.loads(line) for line in bounded(GREEN/f'{i:02d}-{phase}.stdout').splitlines()]
        assert not any(e['Action'] in ('fail','skip') for e in events)
        run=[e['Test'] for e in events if e['Action']=='run' and e.get('Test')]
        passed=[e['Test'] for e in events if e['Action']=='pass' and e.get('Test')]
        assert sorted(run)==sorted(passed) and len(run)==len(set(run))
        outer=[n for n in run if '/' not in n]
        assert set(outer)==set(selected[phase])
        derived[phase]={'outer':len(outer),'children':sum('/' in n for n in run)}
    assert derived=={'node':{'outer':69,'children':150},'findnode':{'outer':5,'children':2},'nin-race':{'outer':15,'children':37}}
    assert results['green']['tests']['findnode']=={'outer':10,'children':2} and len(selected['findnode'])==10 and all(n==2 for n in collections.Counter(selected['findnode']).values())
    assert all(n==derived[k] for k,n in results['green']['tests'].items() if k!='findnode')
    archive=GREEN/'source.tar';assert file_sha(archive)==results['green']['clean_archive_sha256']
    wanted=set(m['files']);assert len(wanted)==15;found=set()
    with tarfile.open(archive,'r:') as tar:
        for member in tar:
            if member.name not in wanted:continue
            assert member.isfile() and member.name not in found and member.size<=1024*1024
            data=tar.extractfile(member).read();assert sha(data)==m['files'][member.name]['before_sha256']
            source['preimages/'+member.name]=(data,{'kind':'tar-member','path':str(archive),'archive_sha256':results['green']['clean_archive_sha256'],'member':member.name,'sha256':sha(data)})
            found.add(member.name)
    assert found==wanted
    (OUT/'RESULTS.json').write_bytes(json_bytes(results))
    ledgers={'RAW.tar.xz':pack(OUT/'RAW.tar.xz',raw),'SOURCE.tar.xz':pack(OUT/'SOURCE.tar.xz',source)}
    assert sum(x['payload_bytes'] for x in ledgers.values())<16*1024*1024
    (OUT/'MEMBERS.json').write_bytes(json_bytes(ledgers))
    summary={'scope':'SHARED_FIXED_P0_READY_NATIVE_ORIGINAL_UNKNOWN_NIN_COMPOSITION',
        'base_commit':BASE,'frozen_source_sha256':SOURCE_SHA,'frozen_manifest_sha256':MANIFEST_SHA,
        'posts':15,'production_changed_files':['internal/core/node/find_node_ready_construction.go','internal/core/node/find_node_native_full_responder.go'],
        'source_entries':2111,'all_Root_clean_source_before_after_equal':True,'new_Go_paths':0,
        'actual_green_counts':derived,'preserved_green_reported_counts':results['green']['tests'],
        'summary_count_discrepancy':'Findnode selector list duplicates five function names. RESULT outer10 is the list length; RAW proves5 unique outer/2 child PASS exactly once. No unique test is missing. RESULT/controller stay unchanged; no rerun.',
        'semantic_red':'Original Native returns Ready/census but has no original Unknown producer/store/wake; expected single test FAIL, normal exit1.',
        'semantic_red_result_sha256':RED_SHA,'actual_red_finish_manifest_sha256':results['red']['manifest_sha256'],
        'red_metadata_difference':'Recovered ceaa changes only GREEN_focus.Node prose and external CODE_review receipt; all15code/RED/base identical to frozen4cf.',
        'green_result_sha256':GREEN_SHA,'RAW_bytes':{'red':results['red']['raw_bytes'],'green':results['green']['raw_bytes']},
        'host':'darwin/arm64; ordinary CGO0, race CGO1; local Go, readonly source and loopback-only child policy',
        'shared_values':'active512/members512/registry1024; R2/2/1s, round/slack100/100ms, initial4, signer250ms/8, target2s/reserve500ms',
        'seed_and_slots':'Original one-seed Dialer10000/Listener0 and slots1/0 unchanged.',
        'unchanged':['ordinary products Off','K2/R1b/R2 unselected','age predicate','strict original Unknown installer','original census/session/role/wire contract','tracked small2 resource entry'],
        'not_proven':['matureNin or physical24h','resource512MB or SG512currentNin applicability','P0 physical timing or guarantee','O1a/Bps/currentcandidate runtime','G2/publicactivation/release'],
        'SG512':'Historical private SG512 root still needs the same explicit composition for any future full-Nin cost claim; no resource run/relabel here.',
        'ELF_cache_full_Git_archive_included':False,'historic_source_status_fields':'Prepared SOURCE_ONLY and PENDING metadata are retained verbatim; actual outcomes are separate RESULTS/SUMMARY.'}
    (OUT/'SUMMARY.json').write_bytes(json_bytes(summary))
    names=sorted(p.name for p in OUT.iterdir() if p.is_file() and p.name!='SHA256SUMS');assert len(names)==8,names
    (OUT/'SHA256SUMS').write_text(''.join(file_sha(OUT/n)+'  '+n+'\n' for n in names))
    print(json.dumps({'outer_files':9,'SHA256SUMS':file_sha(OUT/'SHA256SUMS'),'archives':{n:{k:v[k] for k in ['sha256','bytes','payload_bytes']}|{'members':len(v['members'])} for n,v in ledgers.items()}},indent=2))
if __name__=='__main__':main()
