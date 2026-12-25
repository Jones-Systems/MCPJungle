from p4h import *
import sys
b=sys.argv[1]; N=int(sys.argv[2]); W=int(sys.argv[3])
g=G(b); stop=False; wr=[0]*W; werr={}
print('seed',g.reg('seed')[0], g.req('POST','/api/v0/tool-groups',{'name':'probe','description':'d','included_tools':['seed__t0']}), g.req('DELETE','/api/v0/tool-groups/probe'))
def churn(k):
    i=0
    while not stop:
        for m,p,bd in (('POST','/api/v0/tool-groups',{'name':f'g{k}','description':'d','included_tools':['seed__t0']}),('DELETE',f'/api/v0/tool-groups/g{k}',None)):
            r=g.req(m,p,bd); wr[k]+=1
            if r[0]>=300: werr[r[1][:80]]=werr.get(r[1][:80],0)+1
ts=[threading.Thread(target=churn,args=(k,),daemon=True) for k in range(W)]; [t.start() for t in ts]
res={}; bad=[]
t0=time.time()
for i in range(N):
    n=f'm{i}'; r=g.reg(n,managed=True); assert r[0]==201,r
    r=g.req('DELETE','/api/v0/servers/'+n); k=(r[0],r[1][:90]); res[k]=res.get(k,0)+1
    if r[0]!=204: bad.append(n)
el=time.time()-t0; stop=True; [t.join(2) for t in ts]
print(f'{N} managed deletes with {W} concurrent writers ({sum(wr)/el:.0f} writes/s):',res,'writer errors',werr)
x=sqlite3.connect(g.cwd+'/mcpjungle.db'); print('rows cleanup_pending:',x.execute('select state,cleanup_pending,count(*) from registration_lifecycles group by 1,2').fetchall()); x.close()
g.stop(); g=G(b,cwd=g.cwd); print('after restart, DELETE of failed names:',[g.req('DELETE','/api/v0/servers/'+n) for n in bad[:3]]); print(g.req('GET','/api/v0/registration-status')[1][:200]); g.stop()
