import re,glob,datetime as d
P=lambda t:d.datetime.fromisoformat(t[:26]+'+00:00')
for f in sorted(glob.glob('logs/*.log')):
    L=[l.rstrip('\n').lstrip('\ufeff') for l in open(f,encoding='utf-8-sig',errors='replace')]
    ev={}
    tests=0.0
    for l in L:
        m=re.match(r'^(\S+Z) (.*)$',l)
        if not m: continue
        t,x=P(m[1][:-1]),m[2]; x=re.sub(r'\x1b\[[0-9;]*m','',x)
        if 'bash scripts/ci-owner-tests.sh' in x: ev.setdefault('start',t)
        if re.search(r'added \d+ packages',x): ev.setdefault('npmci',t)
        if 'built in' in x: ev.setdefault('vite',t)
        if x.startswith('go: downloading'): ev['lastdl']=t; ev.setdefault('firstdl',t)
        m2=re.match(r'^(ok|FAIL)\s+\S+\s+([\d.]+)s',x)
        if m2: tests+=float(m2[2])
        if re.match(r'^(ok|\?)\s+\S*mcpjungle',x) and 'mcpjungle' in x: ev.setdefault('firstpkg',t); ev['lastpkg']=t
        if x.startswith('Image:'): img=x
        if 'Runner Image' in x: pass
    s=ev['start']; print(f, img, {k:round((v-s).total_seconds(),1) for k,v in ev.items()}, 'sum of package test time',round(tests,1))
