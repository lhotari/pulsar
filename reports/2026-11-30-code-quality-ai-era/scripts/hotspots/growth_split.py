import json,os,sys,collections
sys.path.insert(0,'<scratch>/scripts/hotspots'); import javalib
S='<scratch>'
a=json.load(open(S+'/data/hs/snap-2025-12-01.json'))['files']; h=json.load(open(S+'/data/hs/snap-2026-11-30.json'))['files']
out=[]
for ss in ('main','test'):
    A={p:m for p,m in a.items() if javalib.srcset(p)==ss and not p.startswith('pulsar-io/')}
    H={p:m for p,m in h.items() if javalib.srcset(p)==ss and not p.startswith('pulsar-io/')}
    new=[p for p in H if p not in A]; gone=[p for p in A if p not in H]; kept=[p for p in H if p in A]
    for k in ('code_lines','sync_block','is_done','volatile_kw','atomic_boolean','catch_throwable','branches','get_timeout','test_timeout','thread_sleep','do_answer','test_annot'):
        ta=sum(m.get(k,0) for m in A.values()); th=sum(m.get(k,0) for m in H.values())
        n=sum(H[p].get(k,0) for p in new); g=sum(A[p].get(k,0) for p in gone); kd=sum(H[p].get(k,0)-A[p].get(k,0) for p in kept)
        if ta or th: out.append('| %s | %s | %d | %d | %+d | %+d | %+d | %+d | %d%% |'%(ss,k,ta,th,th-ta,n,kd,-g, round(100.0*n/max(1,(n+max(kd,0))))))
    out.append('| %s | files | %d | %d | %+d | %+d | | %+d | |'%(ss,len(A),len(H),len(H)-len(A),len(new),-len(gone)))
hdr='| set | metric | 2025-12-01 | 2026-11-30 | net | in files new since 2025-12-01 | net change inside pre-existing files | removed with deleted files | share of gross growth in new files |\n|---|---|---:|---:|---:|---:|---:|---:|---:|'
open(S+'/findings/hs-growth-split.md','w').write(hdr+'\n'+'\n'.join(out)+'\n'); print(hdr); print('\n'.join(out))
# test hotspots
rows=json.load(open(S+'/data/hs/hotspots.json'))['rows']
t=sorted([r for r in rows if r['set']=='test'], key=lambda r:-r['cur_commits'])[:12]
print('\nTop test files by commits (last 12 mo):')
for r in t: print('| %s | %d | %d | %d | %d | %d |'%(os.path.basename(r['path'])[:-5], r['loc'], r['cur_commits'], r['cur_fix'], r['cur_churn'], r['prev_commits']))
m=[r for r in rows if r['set']=='main']
for nm in ('PersistentTopic','ManagedLedgerImpl','ManagedCursorImpl','BrokerService','ServerCnx','ConsumerImpl','ProducerImpl','PersistentDispatcherMultipleConsumers'):
    r=[x for x in m if x['path'].endswith('/'+nm+'.java')][0]
    print(nm,'share of fix commits cur %.1f%% prev %.1f%%'%(100*r['cur_fix']/1152,100*r['prev_fix']/427))
tot_c=sum(r['cur_fix'] for r in m); tot_p=sum(r['prev_fix'] for r in m)
sc=sorted(m,key=lambda r:-r['cur_fix']); sp=sorted(m,key=lambda r:-r['prev_fix'])
print('top10 share of fix touches: cur %.3f prev %.3f; top30 cur %.3f prev %.3f'%(sum(r['cur_fix'] for r in sc[:10])/tot_c,sum(r['prev_fix'] for r in sp[:10])/tot_p,sum(r['cur_fix'] for r in sc[:30])/tot_c,sum(r['prev_fix'] for r in sp[:30])/tot_p))
print('main files touched by >=1 fix: cur',sum(1 for r in m if r['cur_fix']),'prev',sum(1 for r in m if r['prev_fix']))
