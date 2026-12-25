"""Fake adapter that answers initialize, then dies: frontend crash between two writes."""
import json,os,sys
class Gateway:
    def request(self,*a,**k): return 200,{},None
def main():
    i=json.loads(sys.stdin.buffer.readline())["id"]
    os.close(0)
    sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":i,"result":{}})+"\n"); sys.stdout.flush()
    sys.stderr.write("adapter crashed: reason here\n"); os._exit(3)
