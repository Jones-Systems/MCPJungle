from h import *
def show(label,g):
    if g.up:
        caps=g.req('GET','/api/v0/capabilities'); r=g.reg('x'); print(f"{label:34} UP caps={caps[1][:28]} reg={r[0]} files={sorted(f for f in os.listdir(g.cwd) if not f.startswith('log'))} stop={g.stop()[1]}")
    else:
        g.pr.wait(20); print(f"{label:34} DOWN rc={g.pr.returncode} {time.time()-g.t0:.1f}s :: {g.out().strip().splitlines()[-1][:230]}")
for b,n in ((FORK,'fork'),(BASE,'base')):
    print('==',n)
    show('missing dir',G(b,db='nodir/x.db'))
    d=tempfile.mkdtemp(prefix='d',dir=S); show('path is a directory',G(b,db=d))
    show('relative subdir',(lambda c:(os.mkdir(c+'/sub'),G(b,db='sub/x.db',cwd=c))[1])(tempfile.mkdtemp(prefix='r',dir=S)))
    for p in ('a?b.db','a#b.db','a%20b.db','a b.db','file:u.db','file:u.db?mode=rwc',':memory:','~/x.db'): show(repr(p),G(b,db=p))
    c=tempfile.mkdtemp(prefix='r',dir=S); g=G(b,cwd=c); g.reg('q'); g.stop()
    os.symlink('mcpjungle.db',c+'/sym.db'); g=G(b,cwd=c); g2=G(b,cwd=c,db='sym.db'); show('second process via symlink',g2); 
    show('second process same path',G(b,cwd=c)); g.stop()
    show('dangling symlink',(lambda c:(os.symlink('tgt.db',c+'/s.db'),G(b,db='s.db',cwd=c))[1])(tempfile.mkdtemp(prefix='r',dir=S)))
    c=tempfile.mkdtemp(prefix='r',dir=S); open(c+'/g.db','w').write('not a database at all, sorry '*200); show('garbage file',G(b,db='g.db',cwd=c))
