from p4h import *
def pf(g): return g.cwd+'/pids'
def rows(g): 
    x=sqlite3.connect(g.cwd+'/mcpjungle.db'); r=x.execute('select name,server_id,state,fenced,cleanup_pending from registration_lifecycles').fetchall(); x.close(); return r
for fl in (['normal'],['exit1'],['ignore-eof']):
    g=G(S+"/bin/fixed"); print('==',fl,'managed stateful:',g.reg('m',['pidfile='+pf(g)]+fl,mode='stateful',managed=True)[0], g.call('m__t0')[0])
    # unrelated healthy-but-EOF-ignoring stateful server
    print('  other stateful:',g.reg('other',['pidfile='+pf(g),'ignore-eof'],mode='stateful')[0], g.call('other__t0')[0])
    print('  DELETE m ->',g.req('DELETE','/api/v0/servers/m')); print('  rows',rows(g))
    print('  retry DELETE m ->',g.req('DELETE','/api/v0/servers/m')); print('  status',g.req('GET','/api/v0/registration-status')[1])
    a=alive(pf(g)); cl=[open(f'/proc/{p}/cmdline').read().split(chr(0))[2:5] for p in a]; print('  live before stop',cl)
    finish('  stop',g,pf(g)); print('  tail:',g.out().strip().splitlines()[-3:])
    g=G(S+"/bin/fixed",cwd=g.cwd); print('  restart up',g.up, rows(g), 'DELETE ->',g.req('DELETE','/api/v0/servers/m')); g.stop()
