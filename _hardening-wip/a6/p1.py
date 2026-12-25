from h import *
for name,b in (('fork',FORK),('base',BASE)):
    g=G(b); print(name,'up',g.up,'start %.3f'%g.start, g.req('GET','/api/v0/capabilities')[0:2])
    print(g.reg('alpha')[0]); print('call',g.call('alpha__t0'))
    d=g.cwd; print('running files',{f:os.path.getsize(d+'/'+f) for f in sorted(os.listdir(d)) if 'db' in f}, oct(os.stat(d+'/mcpjungle.db').st_mode))
    print('stop',g.stop())
    print('stopped files',{f:os.path.getsize(d+'/'+f) for f in sorted(os.listdir(d)) if 'db' in f})
    c=tempfile.mkdtemp(prefix='copy',dir=S); shutil.copy(d+'/mcpjungle.db',c)
    x=sqlite3.connect(c+'/mcpjungle.db')
    try: print('copy of main file only:', x.execute('select name from mcp_servers').fetchall())
    except Exception as e: print('copy of main file only ERR',e)
    print(g.out()[-600:])
