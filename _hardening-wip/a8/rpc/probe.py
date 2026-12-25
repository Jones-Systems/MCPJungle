"""rpc() from eof_harness against a frontend that writes a notification and the response in one write."""
import importlib.util,subprocess,sys,time
spec=importlib.util.spec_from_file_location("h",sys.argv[1]); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
mode=sys.argv[2]
F={'batch':r'''
import sys,json
for l in sys.stdin.buffer:
    i=json.loads(l)["id"]
    sys.stdout.buffer.write(b'{"jsonrpc":"2.0","method":"notifications/message","params":{}}\n'+json.dumps({"jsonrpc":"2.0","id":i,"result":{"ok":1}}).encode()+b"\n"); sys.stdout.buffer.flush()
''','partial':r'''
import sys,time
sys.stdin.buffer.readline()
sys.stdout.buffer.write(b'{"jsonrpc"'); sys.stdout.buffer.flush(); time.sleep(400)
'''}[mode]
real=time.monotonic
c=subprocess.Popen([sys.executable,"-I","-c",F],stdin=subprocess.PIPE,stdout=subprocess.PIPE,bufsize=int(sys.argv[3]))
t=real()
try: print("result",h.rpc(c,1,"initialize",{}))
except Exception as e: print("ERR",type(e).__name__,e)
print("elapsed %.1fs"%(real()-t)); c.kill(); c.wait()
