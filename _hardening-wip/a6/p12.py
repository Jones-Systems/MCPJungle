from p4h import *
import statistics as st
def sv(d):
    x=sqlite3.connect(d+'/mcpjungle.db'); r=(x.execute('pragma schema_version').fetchone()[0],x.execute("select count(*) from sqlite_master").fetchone()[0]); x.close(); return r
FX=S+'/bin/fixed'
g=G(BASE); d=g.cwd; [g.reg(f'srv{i}',['tools=20']) for i in range(150)]; g.stop(); print('base schema_version',sv(d))
for b in (BASE,BASE,FX,FX,FX): g=G(b,cwd=d); g.stop(); print(b.split('/')[-1],'schema_version,objects',sv(d))
seed=d
r={}
for i in range(15):
    for b in (BASE,FORK,FX):
        c=tempfile.mkdtemp(prefix='st',dir=S); shutil.copy(seed+'/mcpjungle.db',c); g=G(b,cwd=c); r.setdefault(b,[]).append(g.start); g.pr.kill(); g.pr.wait(); shutil.rmtree(c,ignore_errors=True)
for b in r: print('startup 150 legacy servers / 3000 tools',b.split('/')[-1],'median %.0f ms'%(st.median(r[b])*1000))
# one bad persisted row
def tamper(label,sql,b=FX):
    c=tempfile.mkdtemp(prefix='bad',dir=S); g=G(b,cwd=c); g.reg('good'); g.reg('m',managed=True); g.reg('bad'); g.stop()
    x=sqlite3.connect(c+'/mcpjungle.db'); x.execute(sql); x.commit(); x.close()
    g=G(b,cwd=c); print(f'{label:48}','UP' if g.up else 'DOWN',g.out().strip().splitlines()[-1][:200] if not g.up else ''); 
    if g.up: g.stop()
tamper('managed server row gone (removed by old binary)',"delete from mcp_servers where name='m'")
tamper('managed server description edited',"update mcp_servers set description='x' where name='m'")
tamper('managed tool definition not JSON',"update tools set definition='{' where definition is not null")
tamper('legacy tool schema not JSON',"update tools set input_schema='{' where definition is null and server_id=3")
tamper('legacy server config not JSON',"update mcp_servers set config='{' where name='bad'")
