from h import *
import threading
def alive(pf):
    r=[]
    if os.path.exists(pf):
        for p in open(pf).read().split():
            try:
                if open(f'/proc/{p}/stat').read().split(')')[1].split()[0]!='Z': r.append(int(p))
            except Exception: pass
    return r
def bg(f,*a,**k):
    out=[]; t=threading.Thread(target=lambda: out.append(_try(f,*a,**k)),daemon=True); t.start(); return t,out
def _try(f,*a,**k):
    try: return f(*a,**k)
    except Exception as e: return repr(e)[:80]
def finish(label,g,pf,extra='',sig=signal.SIGTERM):
    d,rc=g.stop(sig); time.sleep(.2); a=alive(pf)
    print(f"{label:52} exit={d:6.2f}s rc={rc} orphans={len(a)} {extra} | {g.out().strip().splitlines()[-1][:110]}",flush=True)
    for p in a:
        try: os.kill(p,9)
        except Exception: pass
def scen(b,n):
    G2=lambda: G(b)
    def pf(g): return g.cwd+'/pids'
    # B streaming
    g=G2(); s=socket.create_connection(('127.0.0.1',g.p)); s.sendall(f"GET /sse HTTP/1.1\r\nHost: 127.0.0.1:{g.p}\r\nAccept: text/event-stream\r\n\r\n".encode()); time.sleep(.2); x=s.recv(4096)
    s2=socket.create_connection(('127.0.0.1',g.p)); body=json.dumps({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"c","version":"1"}}})
    r=urllib.request.Request(g.u('/mcp'),data=body.encode(),headers={'Content-Type':'application/json','Accept':'application/json, text/event-stream'}); rr=urllib.request.urlopen(r); sid=rr.headers.get('Mcp-Session-Id')
    s2.sendall(f"GET /mcp HTTP/1.1\r\nHost: 127.0.0.1:{g.p}\r\nAccept: text/event-stream\r\nMcp-Session-Id: {sid}\r\n\r\n".encode()); time.sleep(.3)
    finish(n+' open /sse and GET /mcp streams',g,pf(g),x[:15].decode())
    # half-sent request
    g=G2(); s=socket.create_connection(('127.0.0.1',g.p)); s.sendall(b"POST /api/v0/servers HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{"); time.sleep(.2); finish(n+' half-sent request body',g,pf(g))
    # C in-flight call
    g=G2(); g.reg('a',['pidfile='+pf(g)]); t,o=bg(g.call,'a__t0',{'sleep':30}); time.sleep(.5); finish(n+' in-flight stateless call',g,pf(g)); t.join(1); 
    # F stateful
    for fl,cnt in ((['normal'],1),(['ignore-eof'],1),(['ignore-eof'],5),(['ignore-eof','ignore-term'],3)):
        g=G2()
        for i in range(cnt):
            g.reg(f's{i}',['pidfile='+pf(g)]+fl,mode='stateful'); g.call(f's{i}__t0')
        k=len(alive(pf(g))); finish(f'{n} {cnt} stateful child(ren) {"+".join(fl)}',g,pf(g),f'live-before={k}')
for b,n in ((FORK,'fork'),(BASE,'base')): scen(b,n)
