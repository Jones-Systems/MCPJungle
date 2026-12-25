import json,os,subprocess,sys,time
S='/tmp/claude-0/s/405559445048/scratchpad'; W=S+'/wt/a9'; T=S+'/tmp-a9'
L='internal/service/mcp/registration_lifecycle.go'; RD='internal/service/mcp/registration_readiness.go'
MCP=('./internal/service/mcp','^(TestManaged|TestRegistration|TestRestart|TestLegacy|TestTransportOwned)')
API=('./internal/api','^TestRegistration'); CMD=('./cmd','^(TestRegistration|TestGetBindHost|TestStart)'); DB=('./internal/db','.')
ALLMCP=('./internal/service/mcp','.')
M={}
def m(i,f,o,n,t,k=1): M[i]=(f,o,n,t,k)
m('fence-check-begin',L,'if row.Fenced {\n\t\t\t\treturn nil, nil, conflict("name_fenced")','if false {\n\t\t\t\treturn nil, nil, conflict("name_fenced")',MCP)
m('publish-fence-both',L,'if row == nil || row.Fenced || r.stopping {','if row == nil {',MCP)
m('deleting-check-begin',L,'if r.deleting[name] {\n\t\tcancel()','if false {\n\t\tcancel()',MCP)
m('stopping-check-begin',L,'if r.stopping {\n\t\tcancel()','if false {\n\t\tcancel()',MCP)
m('managed-over-existing-row',L,'if count != 0 {\n\t\t\tcancel()','if false {\n\t\t\tcancel()',MCP)
m('create-slot-managed',L,'if err = m.acquireCreateSlot(ctx, worker); err != nil {','if err = ctx.Err(); err != nil {',MCP)
m('create-slot-legacy','internal/service/mcp/server.go','if err = m.acquireCreateSlot(ctx, worker); err != nil {','if err = ctx.Err(); err != nil {',MCP)
m('fail-does-not-fence',L,'if (managed && registrationErr != nil) || w.cleanupErr != nil {','if w.cleanupErr != nil {',MCP)
m('worker-cleanup-pending-not-written',L,'"cleanup_pending": w.cleanupErr != nil}','"cleanup_pending": false}',MCP)
m('worker-cleanup-err-dropped-managed',L,'\t\tworker.cleanupErr = closeErr\n\t\treturn fmt.Errorf("temporary client','\t\treturn fmt.Errorf("temporary client',MCP)
m('worker-dropped-on-cleanup-err',L,'\tif w.cleanupErr == nil {\n\t\tdelete(r.workers, name)\n\t}','\tdelete(r.workers, name)',MCP)
m('legacy-cleanup-fail-no-row',L,'if !managed && w.cleanupErr != nil && r.storage {','if false {',MCP)
m('delete-fail-pending-not-written',L,'Updates(map[string]any{"state": "cleanup_failed", "cleanup_pending": true})','Updates(map[string]any{"state": "cleanup_failed"})',MCP)
m('client-cleanup-pending-not-written',L,'Update("cleanup_pending", true).Error','Update("fenced", true).Error',MCP)
m('startup-pending-quarantine',L,'if _, pending := r.startupCleanupPending[name]; pending {','if false {',MCP)
m('visible-tools-filter',RD,'if m.registration != nil && m.registration.storage {\n\t\treturn db.Where','if false {\n\t\treturn db.Where',MCP)
m('proxy-tool-filter',L,'proxy.WithToolFilter(m.registrationToolFilter)(m.mcpProxyServer)','_ = proxy.WithToolFilter',MCP)
m('ready-check-GetTool','internal/service/mcp/tool.go','if err := m.registrationReady(context.Background(), serverNameForReady); err != nil {\n\t\treturn nil, err\n\t}','_ = serverNameForReady',MCP)
m('ready-check-GetToolInstance','internal/service/mcp/tool.go','if m.registrationReady(context.Background(), serverName) != nil {','if serverName == "\\x00" {',MCP)
m('ready-check-getSession','internal/service/mcp/session_result.go','if err := m.registrationReady(ctx, server.Name); err != nil {','if err := ctx.Err(); err != nil {',MCP)
m('stopping-check-getSession','internal/service/mcp/session_result.go','if m.registration.stopping {','if false {',MCP)
m('tool-toggle-gate','internal/service/mcp/tool.go','if err := m.registrationReady(context.Background(), name); err != nil {\n\t\t\treturn nil, err\n\t\t}','_ = name',MCP)
m('server-toggle-ready','internal/service/mcp/server.go','if err := m.registrationReady(context.Background(), name); err != nil {\n\t\t\treturn err\n\t\t}','',MCP)
m('catalog-toggle-gate','internal/service/mcp/prompt.go','if err := m.registrationReady(ctx, name); err != nil {\n\t\t\treturn err\n\t\t}','',MCP)
m('publication-fence',L,'if row != nil && (row.Fenced || row.CleanupPending) {\n\t\t\treturn conflict','if false && row != nil {\n\t\t\treturn conflict',MCP)
m('publication-stopping',L,'if r.stopping {\n\t\treturn fmt.Errorf("gateway is shutting down")\n\t}\n\tif r.deleting','if r.deleting',MCP)
m('publication-deleting',L,'if r.deleting[name] {\n\t\treturn conflict("name_fenced")\n\t}','',MCP)
m('resolve-ignores-pending',L,'if row == nil || !row.Fenced || row.CleanupPending {','if row == nil || !row.Fenced {',MCP)
m('delete-ignores-pending',L,'if row.CleanupPending && row.State != "cleanup_failed" {','if false {',MCP)
m('fence-no-worker-cancel',L,'\tif w != nil {\n\t\tw.cancel()\n\t}\n\t// Group','\t// Group',MCP)
m('shutdown-no-cancel',L,'\tfor _, w := range r.workers {\n\t\tw.cancel()','\tfor _, w := range r.workers {',MCP)
m('shutdown-no-wait',L,'case <-w.done:\n\t\tcase <-ctx.Done():\n\t\t\treturn ctx.Err()\n\t\t}\n\t\tif w.cleanupErr != nil {\n\t\t\treturn w.cleanupErr\n\t\t}\n\t}\n\treturn nil\n}\n\nfunc (m *MCPService) reconcile','default:\n\t\t\t_ = w\n\t\t}\n\t}\n\treturn nil\n}\n\nfunc (m *MCPService) reconcile',MCP)
m('reconcile-definition-check',L,'if err != nil || definition != row.Definition {\n\t\t\t\treturn conflict','if err != nil || definition == "" {\n\t\t\t\treturn conflict',MCP)
m('retire-keeps-oauth',L,'[]any{&model.UpstreamOAuthToken{}, &model.UpstreamOAuthPendingSession{}}','[]any{}',MCP)
m('pagination-dropped',L,'\t\tif next == "" {\n\t\t\treturn result, nil','\t\tif true {\n\t\t\treturn result, nil',MCP)
m('repeated-cursor',L,'if seen[next] {','if len(seen) > 50 {',MCP)
m('duplicate-tool-name',L,'if seenTools[tool.Name] {','if false {',MCP)
m('fence-keeps-proxy-tools',L,'\t\tm.mcpProxyServer.DeleteTools(names...)\n\t\tm.deleteToolInstances(names...)\n\t\tm.notifyToolDeletion(names...)','\t\t_ = names',MCP)
m('retire-no-tool-callback',L,'\tm.notifyToolDeletion(names...)\n\tpromptNames','\tpromptNames',MCP)
m('busy-timeout','internal/db/db.go','_pragma=busy_timeout(5000)&','',DB)
m('sync-full','internal/db/db.go','&_pragma=synchronous(FULL)','',DB)
m('guard-verify-always-ok','cmd/registration_guard_supported.go','if !os.SameFile(held, active) {','if false && !os.SameFile(held, active) {',CMD)
m('guard-verify-not-called','cmd/start.go','if err := guard.verify(sqlitePath); err != nil {','if err := error(nil); err != nil {',CMD)
m('guard-not-wired','cmd/start.go','RegistrationSingleWriter: guard != nil,','RegistrationSingleWriter: false,',CMD)
m('guard-hardcoded-true','cmd/start.go','RegistrationSingleWriter: guard != nil,','RegistrationSingleWriter: true,',CMD)
m('api-routes-not-admin','internal/api/server.go','adminAPI.POST("/servers/:name/resolve"','userAPI.POST("/servers/:name/resolve"',('./internal/api','.'))
m('api-legacy-ctx','internal/api/mcp_servers.go','RegisterMcpServerWithOAuthSupport(c.Request.Context(),','RegisterMcpServerWithOAuthSupport(context.WithoutCancel(c.Request.Context()),',('./internal/api','.'))
m('api-managed-ctx','internal/api/registration_contract.go','RegisterManagedMcpServer(c.Request.Context(),','RegisterManagedMcpServer(context.WithoutCancel(c.Request.Context()),',API)
m('api-deadline-values','internal/api/registration_contract.go','"registration_deadline_seconds": 45','"registration_deadline_seconds": 90',API)
m('api-body-limit','internal/api/registration_contract.go','http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)','c.Request.Body',API)
m('api-contract-version','internal/api/mcp_servers.go','if contract != "1" {','if false {',API)
m('stdio-init-cancel-no-close','internal/service/mcp/util.go','if resultErr != nil || !stopped || ctx.Err() != nil {','if false {',MCP)
m('http-init-fail-no-close','internal/service/mcp/util.go','\tdefer func() {\n\t\tif resultErr != nil {\n\t\t\tif err := c.Close(); err != nil {','\tdefer func() {\n\t\tif false {\n\t\t\tif err := c.Close(); err != nil {',ALLMCP)
m('legacy-client-not-closed','internal/service/mcp/server.go','if closeErr := closer.close(); closeErr != nil {','if closeErr := error(nil); closeErr != nil {',ALLMCP)
m('commit-ready-skipped',L,'if err = ctx.Err(); err == nil {\n\t\tupdated','if false {\n\t\tupdated',MCP)
m('fence-no-durable-write',L,'} else if err = m.db.WithContext(ctx).Model(row).Update("fenced", true).Error; err != nil {','} else if false {',MCP)
m('all-gates-tool-toggle','internal/service/mcp/tool.go','\tif m.registration != nil && m.registration.storage {\n\t\tif err := m.registration.lock(context.Background()); err != nil {\n\t\t\treturn nil, err','\tif false {\n\t\tif err := m.registration.lock(context.Background()); err != nil {\n\t\t\treturn nil, err',MCP)
m('withdraw-on-ready-failure',L,'\t\tm.mcpProxyServer.DeleteTools(names...)\n\t\tm.deleteToolInstances(names...)\n\t\treturn err','\t\t_ = names\n\t\treturn err',MCP)

# usage: mut3.py [--new] ids... ; runs ids in chunks inside one heavy slot
new='--new' in sys.argv; ids=[a for a in sys.argv[1:] if a!='--new']
NEW={W+'/internal/service/mcp/registration_guarantee_test.go':T+'/new/registration_guarantee_test.go',W+'/internal/api/registration_authorization_test.go':T+'/new/registration_authorization_test.go'}
def prep(i):
    f,o,n,(pkg,rx),k=M[i]; src=open(f'{W}/{f}').read()
    assert src.count(o)>=1,i
    out=src.replace(o,n) if i=='http-init-fail-no-close' else src.replace(o,n,1)
    if 'context.WithoutCancel' in out and '\t"context"' not in out: out=out.replace('import (\n','import (\n\t"context"\n',1)
    mf=f'{T}/mut/{i}.go'; open(mf,'w').write(out)
    rep={f'{W}/{f}':mf}
    if new: rep.update({k:v for k,v in NEW.items() if not os.path.exists(k)}); rx='^(TestRegistrationFailedWorker|TestRegistrationResolveAndDelete|TestRegistrationRetired|TestManagedDiscoveryReads|TestRegistrationContractRoutes)'
    json.dump({'Replace':rep},open(f'{T}/mut/{i}.json','w'))
    fl=f"{T}/mut/{i}.log"
    return f"go test -overlay {T}/mut/{i}.json -vet=off -count=1 {'' if new else '-failfast'} -timeout=100s -run '{rx}' {pkg} >{fl} 2>&1; echo rc=$? >>{fl}"
for a in range(0,len(ids),6):
    chunk=ids[a:a+6]
    subprocess.run([S+'/heavy','bash','-c','\n'.join(prep(i) for i in chunk)],cwd=W,env=dict(os.environ,TMPDIR=T+'/t'))
    for i in chunk:
        out=open(f'{T}/mut/{i}.log').read()
        if 'build failed' in out or 'setup failed' in out: st='BUILD-FAILED '+out[:300].replace('\n',' | ')
        elif 'rc=0' in out[-6:]: st='SURVIVED'
        else: st='caught by '+', '.join(sorted({l.split()[2] for l in out.splitlines() if l.strip().startswith('--- FAIL')}))[:220]+(' TIMEOUT' if 'test timed out' in out else '')
        r=f"{'NEW ' if new else ''}{i}: {st}"; print(r,flush=True); open(T+'/mut/results.txt','a').write(r+'\n')
