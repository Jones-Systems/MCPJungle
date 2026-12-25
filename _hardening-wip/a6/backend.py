#!/usr/bin/env python3
"""stdio MCP backend. argv: flags: ignore-eof, ignore-term, hang-init, hang-list, slow-init=SEC, tools=N, pidfile=PATH, exit1"""
import json,sys,time,signal,os
f=dict((a.split('=',1)+['1'])[:2] for a in sys.argv[1:])
if 'pidfile' in f: open(f['pidfile'],'a').write(f"{os.getpid()}\n")
if 'ignore-term' in f: signal.signal(signal.SIGTERM,signal.SIG_IGN)
if 'ignore-int' in f: signal.signal(signal.SIGINT,signal.SIG_IGN)
def out(o): sys.stdout.write(json.dumps(o)+"\n"); sys.stdout.flush()
for line in sys.stdin:
    try: m=json.loads(line)
    except Exception: continue
    if 'id' not in m: continue
    me=m['method']
    if me=='initialize':
        if 'hang-init' in f: continue
        time.sleep(float(f.get('slow-init',0)))
        out({"jsonrpc":"2.0","id":m['id'],"result":{"protocolVersion":m['params']['protocolVersion'],"capabilities":{"tools":{}},"serverInfo":{"name":"b","version":"1"}}})
    elif me=='tools/list':
        if 'hang-list' in f: continue
        out({"jsonrpc":"2.0","id":m['id'],"result":{"tools":[{"name":f"t{i}","description":"d","inputSchema":{"type":"object","properties":{}}} for i in range(int(f.get('tools',1)))]}})
    elif me=='tools/call':
        time.sleep(float(m['params'].get('arguments',{}).get('sleep',0)))
        out({"jsonrpc":"2.0","id":m['id'],"result":{"content":[{"type":"text","text":str(os.getpid())}]}})
    else: out({"jsonrpc":"2.0","id":m['id'],"error":{"code":-32601,"message":"nope"}})
if 'ignore-eof' in f:
    while True: time.sleep(1)
if 'exit1' in f: sys.exit(1)
