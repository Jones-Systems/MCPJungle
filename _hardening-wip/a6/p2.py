from h import *
def servers(g): return [x['name'] for x in json.loads(g.req('GET','/api/v0/servers')[1])]
# restore-over-stale-wal
g=G(BASE); d=g.cwd; g.reg('old'); g.stop(); shutil.copy(d+'/mcpjungle.db',d+'/backup.db')
g=G(FORK,cwd=d); g.reg('new1'); g.reg('new2',['tools=30']); g.req('DELETE','/api/v0/servers/old'); print('fork before stop',servers(g)); print(g.stop())
shutil.copy(d+'/backup.db',d+'/mcpjungle.db')
g=G(FORK,cwd=d); print('RESTORE backup.db (contains only old) then start -> up',g.up, servers(g) if g.up else g.out()[-400:]); g.stop()
x=sqlite3.connect(d+'/mcpjungle.db'); print('integrity',x.execute('pragma integrity_check').fetchall()[:3]); x.close()
# delete main file only
g=G(FORK); d=g.cwd; g.reg('a'); g.stop(); os.remove(d+'/mcpjungle.db'); print('left',os.listdir(d))
g=G(FORK,cwd=d); print('after deleting only main file ->',g.up,servers(g) if g.up else g.out()[-400:]); g.stop()
# downgrade fork->base after clean stop
g=G(FORK); d=g.cwd; print('managed reg',g.reg('m',managed=True)[0], 'legacy', g.reg('l')[0]); g.stop()
g=G(BASE,cwd=d); print('downgrade up',g.up,servers(g)); print('call m',g.call('m__t0')); print('base dereg m',g.req('DELETE','/api/v0/servers/m')); g.stop()
g=G(FORK,cwd=d); print('re-upgrade after base removed managed m -> up',g.up,'rc',g.pr.poll()); print(g.out()[-400:]); 
if g.up: g.stop()
