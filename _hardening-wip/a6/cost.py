# A/B of deferred (bin/fork) and immediate (bin/txonly: only the DSN differs)
from p4h import *
import http.client,statistics as st
A=S+'/bin/fork'; B=S+'/bin/txonly'
def pct(x,p): x=sorted(x); return x[min(len(x)-1,int(len(x)*p))]*1000
def callrun(b,writers,n=1500):
    g=G(b); assert g.reg('s',mode='stateful',managed=True)[0]==201; assert g.call('s__t0')[0]==200
    stop=[False]; wr=[]; we=[0]
    def w(k):
        c=http.client.HTTPConnection('127.0.0.1',g.p)
        while not stop[0]:
            for m,p,bd in (('POST','/api/v0/tool-groups',json.dumps({'name':f'g{k}','description':'d','included_tools':['s__t0']})),('DELETE',f'/api/v0/tool-groups/g{k}',None)):
                t=time.perf_counter(); c.request(m,p,bd,{'Content-Type':'application/json'}); r=c.getresponse(); r.read(); wr.append(time.perf_counter()-t); we[0]+=r.status>=300
            time.sleep(.001)
    ts=[threading.Thread(target=w,args=(k,),daemon=True) for k in range(writers)]; [t.start() for t in ts]
    c=http.client.HTTPConnection('127.0.0.1',g.p); lat=[]; bad=0
    for i in range(n):
        t=time.perf_counter(); c.request('POST','/api/v0/tools/invoke','{"name":"s__t0"}',{'Content-Type':'application/json'}); r=c.getresponse(); r.read(); lat.append(time.perf_counter()-t); bad+=r.status!=200
    stop[0]=True; [t.join(2) for t in ts]; g.stop(); shutil.rmtree(g.cwd,ignore_errors=True)
    return lat,bad,wr,we[0]
for writers in (0,1,4):
    acc={A:[[],0,[],0],B:[[],0,[],0]}
    for rnd in range(4):
        for b in ((A,B) if rnd%2==0 else (B,A)):
            l,bad,w,we=callrun(b,writers,800); acc[b][0]+=l; acc[b][1]+=bad; acc[b][2]+=w; acc[b][3]+=we
    for b,n in ((A,'deferred'),(B,'immediate')):
        l,bad,w,we=acc[b]; print(f"writers={writers} {n:9} tool call n={len(l)} err={bad} p50={pct(l,.5):.2f} p95={pct(l,.95):.2f} p99={pct(l,.99):.2f} max={max(l)*1000:.1f} ms"+(f" | write req n={len(w)} err={we} p50={pct(w,.5):.2f} p99={pct(w,.99):.2f} ms" if w else ''),flush=True)
# startup
def startup(b,cwd): 
    g=G(b,cwd=cwd); t=g.start; assert g.up; g.pr.kill(); g.pr.wait(); return t
seed=G(A); [seed.reg(f'srv{i}',['tools=20'],managed=True) for i in range(40)]; seed.stop()
for label in ('fresh database','40 servers / 800 tools'):
    r={A:[],B:[]}
    for i in range(40):
        for b in ((A,B) if i%2==0 else (B,A)):
            c=tempfile.mkdtemp(prefix='st',dir=S)
            if label!='fresh database':
                for f in os.listdir(seed.cwd):
                    if 'db' in f and 'shm' not in f: shutil.copy(seed.cwd+'/'+f,c)
            r[b].append(startup(b,c)); shutil.rmtree(c,ignore_errors=True)
    for b,n in ((A,'deferred'),(B,'immediate')): print(f"startup {label:24} {n:9} n=40 median={st.median(r[b])*1000:.1f} p90={pct(r[b],.9):.1f} ms",flush=True)
