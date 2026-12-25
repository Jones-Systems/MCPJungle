"""Fake adapter: full happy path against fake_gateway, real synthetic backend child."""
import argparse,json,subprocess,sys,urllib.request,os
from pathlib import Path
class Gateway:
    def __init__(s,u): s.u=u
    def request(s,m,p,b=None):
        r=urllib.request.Request(s.u+p,method=m,data=None if b is None else json.dumps(b).encode())
        with urllib.request.urlopen(r) as x: d=x.read(); return x.status,(json.loads(d) if d else None),None
def main():
    a=argparse.ArgumentParser(); a.add_argument("--config"); a.add_argument("--service"); a=a.parse_args()
    c=json.load(open(a.config)); s=c["services"][a.service]; g=Gateway(c["gateway_url"])
    j=Path(c["state_root"])/"registrations"; j.mkdir(); (j/"x.json").write_text(json.dumps({"registration":{"name":"reg1"}}))
    b=subprocess.Popen([s["command"],*s["args"]],stdin=subprocess.PIPE,stdout=subprocess.PIPE,env={**os.environ,**s["env"]})
    for l in sys.stdin.buffer:
        b.stdin.write(l); b.stdin.flush()
        if b'"id"' in l: sys.stdout.buffer.write(NOTE+b.stdout.readline()); sys.stdout.buffer.flush()
    b.stdin.close(); b.wait(); g.request("POST","/api/v0/registrations/reg1/resolve",{}); g.request("DELETE","/api/v0/servers/reg1"); (j/"x.json").unlink()
NOTE=b'{"jsonrpc":"2.0","method":"notifications/message","params":{}}\n' if os.path.exists(os.path.join(os.path.dirname(os.path.abspath(__file__)),"note")) else b""
