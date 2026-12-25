from p4h import *
def scen(b,n):
    G2=lambda: G(b)
    def pf(g): return g.cwd+'/pids'
    modes=[('legacy',False)]+([('managed',True)] if n=='fork' else [])
    for mn,man in modes:
        for fl in (['hang-list'],['hang-init'],['hang-list','ignore-eof'],['hang-list','ignore-eof','ignore-term']):
            g=G2(); t,o=bg(g.reg,'r',['pidfile='+pf(g)]+fl,managed=man); time.sleep(.6); finish(f'{n} {mn} registration {"+".join(fl)}',g,pf(g)); t.join(1); print('     client saw',str(o)[:120])
for b,n in ((FORK,'fork'),(BASE,'base')): scen(b,n)
