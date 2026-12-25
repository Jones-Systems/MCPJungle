from p4h import *
b=sys.argv[1] if len(sys.argv)>1 else FORK
def servers(g): return [x['name'] for x in json.loads(g.req('GET','/api/v0/servers')[1])]
c=tempfile.mkdtemp(prefix='r',dir=S)
g=G(BASE,cwd=c,db='mcp.db'); g.reg('from-upstream'); g.stop()
g=G(b,cwd=c); print([l for l in g.out().splitlines() if 'WARNING' in l][0][20:]); g.reg('new1'); g.reg('new2'); print('before stop',servers(g)); print('stop rc',g.stop()[1], sorted(f for f in os.listdir(c) if 'db' in f))
os.rename(c+'/mcp.db',c+'/mcpjungle.db')
g=G(b,cwd=c); print('after following the rename advice:',servers(g)); g.stop()
# move a db created by the fork
g=G(b); c=g.cwd; g.reg('a'); g.reg('m',managed=True); g.stop(); os.rename(c+'/mcpjungle.db',c+'/moved.db'); g=G(b,cwd=c,db='moved.db'); print('after moving to a new path     :',servers(g)); g.stop()
