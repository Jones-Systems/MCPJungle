import re,json,datetime as d
P=lambda t:d.datetime.fromisoformat(t.rstrip('Z')[:26]+'+00:00')
for rid in (40125177386,40125448865,51727647416,51730870058,40125177403,40125448894,51727647414,51730869787):
    j=json.load(open(f'jobs/{rid}.json'))['jobs'][0]; js=P(j['started_at']); r=[]
    for l in open(f'logs/{rid}.log',encoding='utf-8-sig'):
        m=re.match(r'^(\S+Z) ok\s+\S+/(internal/\S+|cmd|client)\s+([\d.]+)s',l)
        if m: e=(P(m[1])-js).total_seconds(); r.append((m[2],round(e-float(m[3])),float(m[3])))
    print(rid,j['name'],{n:(s,t) for n,s,t in r if n in('cmd','internal/e2e','internal/service/mcp')},'limit',360 if 'Linux' in j['name'] else 600)
