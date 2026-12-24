import subprocess,json,sys
# walk scan commits ~hourly, record first time each token appears in alerts/hot/signals/discovery + mc then
revs=subprocess.run(['git','rev-list','--reverse','HEAD','--','docs/data/alerts.json'],capture_output=True,text=True).stdout.split()
print('commits',len(revs),file=sys.stderr)
first={}
def note(src,key,ts,mc,sym,extra=None):
    k=(src,key)
    if k not in first: first[k]=dict(src=src,key=key,ts=ts,mc=mc,sym=sym,**(extra or {}))
step=max(1,len(revs)//400)
for i,r in enumerate(revs[::step]+[revs[-1]]):
    for f in ['alerts','hot','signals','discovery']:
        try: d=json.loads(subprocess.run(['git','show',f'{r}:docs/data/{f}.json'],capture_output=True,text=True).stdout)
        except Exception: continue
        for x in d.get('rows',[]):
            key=f"{x.get('chain')}|{x.get('ca')}"
            if f=='alerts': note('alert',key,x.get('first_alert'),x.get('mc_at_alert'),x.get('sym'),dict(kind=x.get('kind'),groups=x.get('groups')))
            elif f=='hot': note('hot',key,x.get('first_buy'),x.get('mc_first'),x.get('sym'),dict(groups=x.get('groups'),tradable=x.get('tradable'),risk=x.get('risk')))
            elif f=='signals': note('signal',key,x.get('first_signal'),x.get('mc_at_signal'),x.get('sym'),dict(teams=x.get('teams'),notified=x.get('notified')))
            else: note('disc',key,x.get('first_seen'),x.get('mc'),x.get('sym'),dict(created=x.get('created'),ath=x.get('ath')))
json.dump(list(first.values()),open('research_out/our_history.json','w'))
import collections
print(collections.Counter(v['src'] for v in first.values()))
