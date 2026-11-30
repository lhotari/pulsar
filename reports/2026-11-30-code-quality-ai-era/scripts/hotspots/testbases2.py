import json,os,sys,re,collections
sys.path.insert(0,'<scratch>/scripts/hotspots'); import javalib
tb=open('<scratch>/scripts/hotspots/testbases.py').read()
sw=set(open('<scratch>/data/hs/selfwired-files.txt').read().split())
files=json.load(open('<scratch>/data/hs/snap-2026-11-30.json'))['files']
ns={'re':re}
exec(tb.split('def run')[0].split('S = sys.argv[1]')[1], ns)
BROKER,CONTAINER,STORAGE=ns['BROKER'],ns['CONTAINER'],ns['STORAGE']
ext={}
for p,m in files.items():
    if javalib.srcset(p)=='test' and '_extends' in m: ext[m['_extends'][0]]=m['_extends'][1].split('.')[-1]
def chain(c):
    seen=[c]
    while c in ext and ext[c] not in seen: c=ext[c]; seen.append(c)
    return seen
n=collections.Counter(); t=collections.Counter()
for p,m in files.items():
    if javalib.srcset(p)!='test' or not m.get('test_annot') or p.startswith('pulsar-io/'): continue
    ch=chain(os.path.basename(p)[:-5]); top=p.split('/')[0]
    if top=='tests' or any(CONTAINER.match(c) for c in ch[1:]) or any(BROKER.match(c) for c in ch[1:]) or any(STORAGE.match(c) for c in ch[1:]) or m.get('ext_mocked_base') or m.get('ext_shared_base'): continue
    k='self-wired broker/cluster reference' if p in sw else 'plain unit-level'
    n[k]+=1; t[k]+=m['test_annot']
print(dict(n),dict(t))
