import http.server,json,subprocess,sys,threading,os,time
class H(http.server.BaseHTTPRequestHandler):
    def r(s,code,b=None):
        d=b'' if b is None else json.dumps(b).encode(); s.send_response(code); s.send_header("Content-Length",str(len(d))); s.end_headers(); s.wfile.write(d)
    def do_POST(s): s.rfile.read(int(s.headers.get("Content-Length",0))); s.r(200,{"name":"reg1","terminal":True,"outcome":"present"})
    def do_DELETE(s): s.r(204)
    def do_GET(s): s.r(200,[] if s.path.endswith("servers") else {"complete":True,"available":True,"cleanup_pending_names":[]})
    def log_message(s,*a): pass
g=http.server.ThreadingHTTPServer(("127.0.0.1",0),H); threading.Thread(target=g.serve_forever,daemon=True).start()
D=os.path.dirname(os.path.abspath(__file__)); t=time.time()
r=subprocess.run([sys.executable,"-B",sys.argv[1],"--gateway-url",f"http://127.0.0.1:{g.server_port}","--adapter-script",D+"/ok_adapter.py","--python",os.path.realpath(sys.executable),"--receipt",D+"/r.json","--scratch-parent",D+"/scr"],env={"PATH":"/usr/bin:/bin"})
j=json.load(open(D+"/r.json")); print("exit",r.returncode,"%.1fs"%(time.time()-t),{k:j.get(k) for k in("passed","error","scratch_removed","backend_called_before_eof","frontend_exit_code")})
