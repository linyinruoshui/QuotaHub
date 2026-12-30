"""Summarize the raw coordinator CSVs in one or more TwoGrowth result roots."""
from pathlib import Path
import collections,csv,sys
if not __debug__:raise RuntimeError('Assertions required')
out=csv.writer(sys.stdout,lineterminator='\n')
out.writerow('experiment case state budget attempt_no growth_generation last_refusal_generation last_registered_generation refused_until_outcome_ms queued_at_last_refusal pool_core pool_max held third_started'.split())
for source in sys.argv[1:]:
 summary=collections.Counter(); gaps=[]; dirs=sorted((Path(source)/'work').iterdir())
 for d in dirs:
    def read(q):
        with (d/(q+'.csv')).open(encoding='utf8',newline='') as f:return list(csv.DictReader(f))
    status=read('status')[0];counter=read('counters')
    held=sum(int(row['remaining']) for row in counter)
    assert held==0
    ev=read('events');r=read('replays')
    assert len([j for j in ev if j['event']=='REJECTED'])==int(counter[1]['executor_rejected'])
    s=[j for j in ev if j['event']=='START']
    assert len({r['task_id'] for r in s})==len(s)
    denied=[j for j in r if j['reason']=='SATURATED']
    budget=int(r[-1]['attempt'])
    assert budget in (2,8)
    growth,=[j for j in r if j['reason']=='GROWTH']
    assert growth['attempt']==str(budget)
    third=[j for j in s if j['task_id']=='s2-A-2']
    pp=[j for j in read('pools') if j['pool']=='compute' and j['phase']=='REJECTED'][-1]
    gap=None
    if status['status']=='FAILED':
        assert status['code']=='OVERLOADED'
        assert len(denied)==budget and r[-1]['reason']=='SATURATED' and r[-2]['reason']=='GROWTH' and r[-2]['consumed_generation']=='1'
        assert not third
        gap=(int(r[-1]['time_ns'])-int(r[-3]['time_ns']))/1e6
        gaps.append(gap)
    else:
        assert status['status']=='SUCCEEDED' and len(denied)==budget-1 and len(third)==1
    summary[(d.name.rstrip("0123456789"),status['status'],denied[-1]['refusal_generation'])]+=1
    out.writerow([Path(source).name,d.name,status['status'],budget,denied[-1]['attempt'],growth['consumed_generation'],denied[-1]['refusal_generation'],denied[-1]['registered_generation'],gap,pp['queued'],pp['core'],pp['max'],held,len(third)])
 print(Path(source).name,len(dirs),dict(summary),'failed gap bounds ms',(min(gaps),max(gaps)) if gaps else None,file=sys.stderr)
