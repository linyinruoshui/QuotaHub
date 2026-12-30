from pathlib import Path
import sys, csv, hashlib, collections
def read(p):
    with p.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def compare(kit,folders):
    refs={}
    for r in read(kit/'checks/expected-files.csv'):
        if r['batch_id'] in {'long','short'}:
            refs.setdefault(r['batch_id'],{})[r['file']]=r['sha256']
    count=refused=files=0
    for out in folders:
        jobs=read(out/'status.csv')
        assert len(jobs) in (3,7) and all(x['status']=='SUCCEEDED' for x in jobs)
        attempts=read(out/'attempts.csv')
        by_key=collections.defaultdict(list)
        for r in attempts:
            key=tuple(r[j] for j in ('batch_id','experiment_id','stage','task_id'))
            by_key[key].append(r)
        assert len(by_key)==(219 if len(jobs)==3 else 643)
        for key,group in by_key.items():
            group.sort(key=lambda r:int(r['attempt']))
            assert [int(r['attempt']) for r in group]==list(range(1,len(group)+1))
            assert all(x['outcome']=='REJECTED' and not x['started_ns'] for x in group[:-1])
            assert group[-1]['outcome']=='OK' and group[-1]['started_ns']
            count+=1;refused+=len(group)-1
        for j in jobs:
            folder=out/'results'/j['batch_id']/j['experiment_id']
            hashes={p.relative_to(folder).as_posix():hashlib.sha256(p.read_bytes()).hexdigest() for p in folder.rglob('*') if p.is_file()}
            assert hashes==refs['short' if j['batch_id']=='short' else 'long']
            files+=len(hashes)
        events=read(out/'events.csv')
        s=next(int(r['seq']) for r in events if r['batch_id']=='short' and r['stage']=='READ' and r['event']=='READY')
        before=sum(r['batch_id']!='short' and r['stage']=='ALIGN' and r['event']=='ACCEPTED' and int(r['seq'])<s for r in events)
        print(out.name,'big_align_accepted_before_small_read_ready',before,'rejects',len(attempts)-len(by_key))
    print('CHECKED runs=%s starts=%s rejected_then_retried=%s files=%s'%(len(folders),count,refused,files))
if __name__=='__main__':
    compare(Path(sys.argv[1]),[Path(p) for p in sys.argv[2:]])
