from p4h import *
from p4h import _try
g=G(FORK); d=g.cwd
def rows(g):
    x=sqlite3.connect(g.cwd+'/mcpjungle.db'); r=x.execute('select name,server_id,state,fenced,cleanup_pending from registration_lifecycles').fetchall(); x.close(); return r
# wrapper that forks the real server and exits 0 (daemonising launcher)
def rq(name,cmd,to):
    return _try(g.req,'POST','/api/v0/servers?registration_contract=1',{'name':name,'transport':'stdio','command':'/bin/sh','args':['-c',cmd]},timeout=to)
print('daemonising wrapper, client disconnects:',rq('w1',f'exec 3<&0; {sys.executable} {BK} hang-list <&3 & exit 0',1)); time.sleep(.5)
print('plain wrapper, client disconnects     :',rq('w2',f'{sys.executable} {BK} hang-list; exit 0',1)); time.sleep(.5)
print('direct exec, client disconnects       :',rq('w3',f'exec {sys.executable} {BK} hang-list',1)); time.sleep(.5)
print('rows',rows(g)); print('DELETE w1',g.req('DELETE','/api/v0/servers/w1')); finish('stop',g,'x')
