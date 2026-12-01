import os,sys,subprocess,json,time,pathlib
r=pathlib.Path(__file__).resolve().parent.parent;s=r/".task-assets"
env={"PATH":"/home/malcolmjones/.local/lib/nodejs/node-v24.19.0-linux-x64/bin:/usr/bin:/bin","HOME":str(s/"home"),"TMPDIR":str(s/"tmp"),"NPM_CONFIG_CACHE":str(s/"npm-cache"),"NPM_CONFIG_USERCONFIG":str(s/"user.npmrc"),"NPM_CONFIG_GLOBALCONFIG":str(s/"global.npmrc"),"NPM_CONFIG_REGISTRY":"https://registry.npmjs.org/","NPM_CONFIG_AUDIT":"false","NPM_CONFIG_FUND":"false"}
args=["/home/malcolmjones/.local/lib/nodejs/node-v24.19.0-linux-x64/bin/npm"]+sys.argv[1:]
name="install" if sys.argv[1:]==["ci"] else "build"
start=time.monotonic()
with (s/(name+".log")).open("w") as log:
 p=subprocess.run(args,cwd=r/"web/dashboard",env=env,stdout=log,stderr=subprocess.STDOUT)
record={"argv":args,"cwd":str(r/"web/dashboard"),"environment_intent":"allowlisted environment; task-local HOME/TMPDIR/npm cache/config; public npm registry; no inherited auth/proxy/credential transport", "exit_code":p.returncode,"wall_seconds":time.monotonic()-start}
(s/(name+"-result.json")).write_text(json.dumps(record,indent=2)+"\n")
print(json.dumps(record));print((s/(name+".log")).read_text());sys.exit(p.returncode)
