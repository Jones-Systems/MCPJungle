from p4h import *
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
class H(BaseHTTPRequestHandler):
    protocol_version='HTTP/1.1'
    def log_message(s,*a): pass
    def do_DELETE(s): time.sleep(100)
    def do_GET(s):
        time.sleep(100)
    def do_POST(s):
        m=json.loads(s.rfile.read(int(s.headers['Content-Length'])))
        if m['method']=='initialize' and mode!='hang-init': b=json.dumps({"jsonrpc":"2.0","id":m['id'],"result":{"protocolVersion":m['params']['protocolVersion'],"capabilities":{"tools":{}},"serverInfo":{"name":"b","version":"1"}}}).encode()
        elif 'id' not in m: s.send_response(202); s.send_header('Content-Length','0'); s.end_headers(); return
        elif mode=='ok' and m['method']=='tools/list': b=json.dumps({"jsonrpc":"2.0","id":m['id'],"result":{"tools":[{"name":"t0","inputSchema":{"type":"object"}}]}}).encode()
        else: time.sleep(100); return
        s.send_response(200); s.send_header('Content-Type','application/json'); s.send_header('Mcp-Session-Id','abc'); s.send_header('Content-Length',str(len(b))); s.end_headers(); s.wfile.write(b)
ThreadingHTTPServer.daemon_threads=True
srv=ThreadingHTTPServer(('127.0.0.1',0),H); threading.Thread(target=srv.serve_forever,daemon=True).start(); U='http://127.0.0.1:%d'%srv.server_port
for b,n in ((FORK,'fork'),(BASE,'base')):
    for mode in ('hang-init','hang-list'):
        for tr in ('streamable_http','sse'):
            if tr=='sse' and mode!='hang-init': continue
            g=G(b); t,o=bg(g.req,'POST','/api/v0/servers',{'name':'h','transport':tr,'url':U+('/mcp' if tr!='sse' else '/sse')}); time.sleep(.6); finish(f'{n} {tr} registration {mode}',g,g.cwd+'/x'); t.join(1); print('     ',str(o)[:140])
    mode='ok'; g=G(b); print(g.req('POST','/api/v0/servers',{'name':'h','transport':'streamable_http','url':U+'/mcp','session_mode':'stateful'})[0]); t,o=bg(g.call,'h__t0'); time.sleep(.5); finish(f'{n} stateful http in-flight call, remote DELETE hangs',g,g.cwd+'/x')
    # port in use
    a=G(b); c=tempfile.mkdtemp(prefix='r',dir=S); r=subprocess.run([b,'start','--host','127.0.0.1','--port',str(a.p)],cwd=c,env=env(),capture_output=True,text=True,timeout=20); print(n,'port in use rc',r.returncode,(r.stdout+r.stderr).strip().splitlines()[-1]); a.stop()
    # double signal during 2s child stop
    g=G(b); g.reg('s',['ignore-eof','pidfile='+g.cwd+'/pids'],mode='stateful'); g.call('s__t0'); g.pr.send_signal(2); time.sleep(.3); finish(n+' second SIGINT',g,g.cwd+'/pids',sig=signal.SIGINT)
