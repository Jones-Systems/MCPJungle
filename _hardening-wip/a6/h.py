import subprocess,os,time,json,urllib.request,signal,sys,shutil,sqlite3,tempfile,socket
S='/tmp/claude-0/s/405559445048/scratchpad/tmp-a6'
FORK=S+'/bin/fork'; BASE=S+'/bin/base'; BK=S+'/backend.py'
def port():
    s=socket.socket(); s.bind(('127.0.0.1',0)); p=s.getsockname()[1]; s.close(); return p
def env(**k):
    e={'PATH':os.environ['PATH'],'HOME':S,'TMPDIR':S}; e.update(k); return e
class G:
    def __init__(s,binp=FORK,db=None,cwd=None,args=(),e=None,wait=True,pre=()):
        s.p=port(); s.cwd=cwd or tempfile.mkdtemp(prefix='r',dir=S); s.log=open(s.cwd+'/log.%d'%s.p,'w+')
        a=list(pre)+[binp,'start','--host','127.0.0.1','--port',str(s.p)]+(['--sqlite-db-path',db] if db is not None else [])+list(args)
        s.t0=time.time(); s.pr=subprocess.Popen(a,cwd=s.cwd,env=e or env(),stdout=s.log,stderr=subprocess.STDOUT,start_new_session=True)
        s.up=False
        if wait:
            while time.time()-s.t0<20 and s.pr.poll() is None:
                try:
                    urllib.request.urlopen(s.u('/health'),timeout=1).read(); s.up=True; s.start=time.time()-s.t0; break
                except Exception: time.sleep(.005)
    def u(s,p): return 'http://127.0.0.1:%d%s'%(s.p,p)
    def req(s,m,p,b=None,timeout=60):
        r=urllib.request.Request(s.u(p),method=m,data=None if b is None else json.dumps(b).encode(),headers={'Content-Type':'application/json','Accept':'application/json, text/event-stream'})
        try:
            with urllib.request.urlopen(r,timeout=timeout) as x: return x.status,x.read().decode()
        except urllib.error.HTTPError as x: return x.code,x.read().decode()
    def reg(s,name,flags=(),mode='stateless',managed=False,**k):
        return s.req('POST','/api/v0/servers'+('?registration_contract=1' if managed else ''),{'name':name,'transport':'stdio','command':sys.executable,'args':[BK]+list(flags),'session_mode':mode},**k)
    def call(s,tool,args=None,**k):
        return s.req('POST','/api/v0/tools/invoke',dict({'name':tool},**(args or {})),**k)
    def stop(s,sig=signal.SIGTERM,timeout=130):
        t=time.time(); s.pr.send_signal(sig); s.pr.wait(timeout); return time.time()-t,s.pr.returncode
    def out(s): s.log.flush(); return open(s.log.name).read()
