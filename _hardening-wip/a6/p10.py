from p4h import *
for e in ('EAGAIN','ENOLCK','EOPNOTSUPP','ENOSYS','EINTR'):
    c=tempfile.mkdtemp(prefix='r',dir=S)
    r=subprocess.run(['strace','-f','-qq','-o','/dev/null','-e','trace=flock','-e',f'inject=flock:error={e}',FORK,'start','--host','127.0.0.1','--port',str(port())],cwd=c,env=env(),capture_output=True,text=True,timeout=30)
    print(e,r.returncode,(r.stdout+r.stderr).strip().splitlines()[-1])
