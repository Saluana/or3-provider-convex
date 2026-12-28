#!/usr/bin/env bun
// Real, disposable Convex upgrade proof. Never accepts a deployed backend URL.
import assert from 'node:assert/strict';
import { cp, mkdir, mkdtemp, readFile, writeFile, symlink, rm, readdir, open } from 'node:fs/promises';
import { randomBytes } from 'node:crypto';
import { gunzipSync } from 'node:zlib';
import { resolve, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { tmpdir } from 'node:os';
import { mock } from 'bun:test';

const [binary, host, basePack, evidence, qualifiedProvider] = process.argv.slice(2).map((p) => resolve(p));
assert(binary?.startsWith(join(process.env.HOME, '.cache/convex/binaries/')) && binary.endsWith('/convex-local-backend'));
assert(host && basePack && evidence, 'Usage: bun backend-lifecycle.mjs <cached-binary> <host-source> <base-pack> <evidence-dir>');
const signupOnly = process.argv[7] === 'signup';
const drainOnly = process.argv[7] === 'drain';
const provider = qualifiedProvider ?? resolve(fileURLToPath(new URL('../..', import.meta.url)));
const root = await mkdtemp(join(tmpdir(), 'or3-convex-upgrade-'));
await mkdir(evidence, { recursive: true });
await cp(join(host, 'shared'), join(root, 'shared'), { recursive: true });
const dependencies = {};
for (const name of ['convex', 'zod', 'typescript', '@types/node']) {
    dependencies[name] = JSON.parse(await readFile(join(host, 'node_modules', name, 'package.json'), 'utf8')).version;
}
await writeFile(join(root, 'package.json'), JSON.stringify({ private: true, type: 'module', dependencies }));
const install = Bun.spawn([process.execPath, 'install', '--ignore-scripts'], { cwd: root, stdout: 'pipe', stderr: 'pipe' });
const [installOutput, installErrors, installCode] = await Promise.all([new Response(install.stdout).text(), new Response(install.stderr).text(), install.exited]);
assert.equal(installCode, 0, installOutput + installErrors);
const old = JSON.parse(gunzipSync(await readFile(basePack)).toString());
for (const [name, contents] of Object.entries(old.files)) {
    const target = join(root, 'convex', name);
    await mkdir(resolve(target, '..'), { recursive: true });
    await writeFile(target, contents);
}
if (!signupOnly && !drainOnly && old.files['or3Backend.ts']) {
    // Current published installations include the manifest written by their
    // initializer. Exercise that owner rather than inventing an install receipt.
    const { initializeTemplates } = await import(join(resolve(basePack, '../..'), 'scripts/backend.mjs'));
    initializeTemplates(root);
}
// A real extra function/table-independent persistent record, preserved by deploy.
// The published baseline predates explicit Node types. Load its installed
// definitions in the probe so TypeScript 6 can check the unchanged scaffold.
await writeFile(join(root, 'convex', 'upgradeProbe.ts'), `
/// <reference types="node" />
import { internalMutation, internalQuery } from './_generated/server';
import { v } from 'convex/values';
${signupOnly ? `import { acceptSignupInviteAndProvisionUser as signup } from './workspaces';
export const rollbackSignup = internalMutation({args:{input:v.any()},handler:async(ctx,args)=>{await (signup as any)._handler(ctx,args.input);throw Error('Injected post-provision failure');}});
export const snapshotSignup = internalQuery({args:{},handler:async(ctx)=>({users:await ctx.db.query('users').collect(), accounts:await ctx.db.query('auth_accounts').collect(),members:await ctx.db.query('workspace_members').collect()})});
export const expireSignupHistory = internalMutation({args:{},handler:async(ctx)=>{for(const row of await ctx.db.query('signup_invites').take(200)) await ctx.db.patch(row._id,{expires_at:1,retain_until:1});}});` : ''}
${signupOnly ? `export const seedLegacyUsers = internalMutation({args:{offset:v.number(),count:v.number()},handler:async(ctx,args)=>{for(let i=args.offset;i<args.offset+args.count;i++) await ctx.db.insert('users',{email:' Legacy-'+i+'@Example.Test ',created_at:1});}});` : ''}
export const put = internalMutation({args:{},handler:async(ctx)=>{const owner=await ctx.db.insert('users',{created_at:1});const workspace=await ctx.db.insert('workspaces',{name:'Upgrade persistence probe',owner_user_id:owner,created_at:1});await ctx.db.insert('workspace_members',{workspace_id:workspace,user_id:owner,role:'owner',created_at:1});return workspace;}});
export const read = internalQuery({args:{},handler:async(ctx)=>ctx.db.query('workspaces').collect()});
`);
const instance = 'or3-upgrade-' + randomBytes(8).toString('hex');
const secret = randomBytes(32).toString('hex');
const keygen = Bun.spawn([binary, 'keygen', 'admin-key', '--instance-name', instance, '--instance-secret', secret], { stdout: 'pipe', stderr: 'pipe' });
const adminKey = (await new Response(keygen.stdout).text()).trim();
assert.equal(await keygen.exited, 0);
function port() { const s = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('probe') }); const p = s.port; s.stop(true); return p; }
const apiPort = port(), sitePort = port(), url = `http://127.0.0.1:${apiPort}`;
const env = { ...process.env, CI: 'true', CONVEX_DEPLOY_KEY: '', CONVEX_DEPLOYMENT: '', CONVEX_SELF_HOSTED_URL: url, CONVEX_SELF_HOSTED_ADMIN_KEY: adminKey, VITE_CONVEX_URL: url, OR3_CONVEX_ALLOW_INSECURE_HTTP: 'true' };
const envPath = join(root, 'isolated.env');
await writeFile(envPath, `CONVEX_SELF_HOSTED_URL=${url}\nCONVEX_SELF_HOSTED_ADMIN_KEY=${adminKey}\n`, { mode: 0o600 });
const cli = join(provider, 'scripts/init.mjs');
const convex = join(root, 'node_modules/convex/bin/main.js');
let backend;
function start() { return Bun.spawn([binary, '--interface', '127.0.0.1', '--port', String(apiPort), '--site-proxy-port', String(sitePort), '--instance-name', instance, '--instance-secret', secret, '--disable-beacon', '--local-storage', join(root, 'storage'), join(root, 'backend.sqlite3')], { cwd: root, stdout: Bun.file(join(root, 'backend.log')), stderr: Bun.file(join(root, 'backend-errors.log')) }); }
async function ready() { for (let i = 0; i < 100; i++) { try { if ((await fetch(url + '/version')).ok) return; } catch {} await Bun.sleep(100); } throw Error('Disposable backend did not become ready'); }
async function run(args, override = {}) {
    const child = Bun.spawn([process.execPath, ...args], { cwd: root, env: { ...env, ...override }, stdout: 'pipe', stderr: 'pipe' });
    const [stdout, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
    const output = stdout + stderr;
    assert(!output.includes(adminKey), 'Output leaked the deployment credential');
    return { code, output };
}
async function convexRun(...args) { const result = await run([convex, ...args, '--env-file', envPath]); assert.equal(result.code, 0, result.output); return result; }
async function assertOriginalMarker() {
    const source = await readFile(join(root, 'convex/or3Backend.ts'), 'utf8').catch(error => {
        if (error.code === 'ENOENT') return undefined;
        throw error;
    });
    assert.equal(source, old.files['or3Backend.ts']);
}
const checks = [];
async function check(name, operation) { await operation(); checks.push(name); console.log('PASS ' + name); }
try {
    backend = start(); await ready();
    await convexRun('env', 'set', 'CLERK_ISSUER_URL=https://upgrade.example.test');
    await convexRun('deploy', '--yes', '--typecheck', 'enable');
    await convexRun('run', 'upgradeProbe:put', '{}');
    const before = JSON.parse((await convexRun('run', 'upgradeProbe:read', '{}')).output.trim());
    assert.equal(before.length, 1);
    if (drainOnly) {
        // Failure inventory: worker-only counts omit browser/workflow work;
        // terminal status hides pending history; a bounded page falsely reports
        // idle; absent backend functions or lost transport permit replacement.
        const config = { sync: { convexUrl: url, convexAdminKey: adminKey } };
        mock.module(join(provider, 'src/shims/imports.ts'), () => ({ useRuntimeConfig: () => config }));
        mock.module(join(host, 'server/utils/background-jobs/store.ts'), () => ({ getJobConfig: () => ({
            maxConcurrentJobs: 1000, maxConcurrentJobsPerUser: 1000,
            jobTimeoutMs: 300000, completedJobRetentionMs: 300000,
        }) }));
        const { convexJobProvider: jobs } = await import(join(provider, 'src/runtime/server/background-jobs/convex-provider.ts'));
        const { createShutdownController } = await import(join(host, 'server/utils/shutdown/controller.ts'));
        await check('legacy backend cannot grant drain permission', async () => {
            assert.equal(typeof jobs.getShutdownBlockerCount, 'function');
            await assert.rejects(jobs.getShutdownBlockerCount(), /getShutdownBlockerCount|function/i);
        });
        await cp(join(provider, 'templates/convex'), join(root, 'convex'), { recursive: true });
        await convexRun('deploy', '--yes', '--typecheck', 'enable');
        await check('durable drain recognizes each independent parked, workflow, admission and terminal-history blocker', async () => {
            assert.equal(await jobs.getShutdownBlockerCount(), 0);
            const params = { userId: 'drain-user', threadId: 'drain-thread', messageId: 'drain-message', model: 'fixture', generationId: 'drain-generation' };
            const controller = createShutdownController({ shutdownTimeoutMs: 1000, getBackgroundJobCount: () => jobs.getShutdownBlockerCount() });
            for (const scenario of ['parked', 'workflow', 'admission', 'complete', 'error', 'aborted']) {
                const id = await jobs.createJob({ ...params,
                    ...(scenario === 'parked' ? { execution: { version: 1, body: {}, workspaceId: 'drain-workspace', referer: 'https://example.test', apiKeyCiphertext: 'synthetic', clientToolCall: { callId: 'parked' } } } : {}),
                    ...(scenario === 'workflow' ? { kind: 'workflow', generationId: undefined } : {}),
                    ...(scenario === 'admission' ? { historyPhase: 'admission_pending' } : {}),
                });
                assert((await jobs.getShutdownBlockerCount()) > 0, scenario + ' admission');
                if (scenario === 'admission') await jobs.abortJob(id, params.userId);
                if (['complete', 'error', 'aborted'].includes(scenario)) {
                    await jobs.saveTerminalSnapshot(id, { status: scenario, content: 'saved', reasoning: '', completedAt: Date.now() });
                }
                backend.kill(); await backend.exited; backend = start(); await ready();
                assert((await jobs.getShutdownBlockerCount()) > 0, scenario + ' survives backend restart');
                assert.deepEqual(await controller.prepare(scenario, 250), { drained: false, reason: 'work_active' });
                assert.equal(controller.canStartWork(), true);
                if (['complete', 'error', 'aborted'].includes(scenario)) assert.equal((await jobs.getJob(id, params.userId)).content, 'saved');
                await jobs.abortJob(id, params.userId);
                await jobs.setHistoryPhase(id, 'committed');
                assert.equal(await jobs.getShutdownBlockerCount(), 0, scenario + ' settles');
            }
            assert.deepEqual(await controller.prepare('idle', 1000), { drained: true });
        });
        await check('bounded drain reads never report idle behind a full history page', async () => {
            const ids = [];
            for (let i = 0; i < 110; i++) ids.push(await jobs.createJob({ userId: 'bulk', threadId: 'bulk', messageId: 'bulk-' + i, model: 'fixture', kind: 'workflow', historyPhase: 'finalization_pending' }));
            assert((await jobs.getShutdownBlockerCount()) > 0);
            for (const id of ids) { await jobs.abortJob(id, 'bulk'); await jobs.setHistoryPhase(id, 'committed'); }
            assert.equal(await jobs.getShutdownBlockerCount(), 0);
        });
        await check('large pending snapshots cannot exhaust the drain query read budget', async () => {
            // Real terminal snapshots can each approach Convex's document limit.
            // Admission stays small, but reading this whole history bucket would
            // exceed the transaction byte limit and prevent any restart wait.
            const ids = [];
            for (let i = 0; i < 24; i++) {
                const id = await jobs.createJob({ userId: 'large-history', threadId: 'large-history',
                    messageId: String(i), model: 'fixture', generationId: 'generation-' + i,
                    execution: { version: 1, workspaceId: 'drain-workspace', body: {}, delegationRecoveryPolicy: 'v1' },
                });
                await jobs.saveTerminalSnapshot(id, { status: 'complete', content: 'x'.repeat(800000), reasoning: '', completedAt: Date.now() });
                ids.push(id);
                await Bun.sleep(400); // Stay below the disposable backend's write-rate quota.
            }
            assert((await jobs.getShutdownBlockerCount()) > 0);
            // The host explicitly permits unleased, retained delegation history.
            // Resolving that question by scanning the payloads would read >16 MiB.
            const optedIn = { allowPersistedDelegation: true };
            assert.equal(await jobs.getShutdownBlockerCount(optedIn), 0);
            const ordinary = await jobs.createJob({ userId: 'owner', threadId: 'thread', messageId: 'blocked', model: 'fixture' });
            await jobs.saveTerminalSnapshot(ordinary, { status: 'complete', content: 'pending', reasoning: '', completedAt: Date.now() });
            assert.equal(await jobs.getShutdownBlockerCount(optedIn), 1);
            await jobs.setHistoryPhase(ordinary, 'committed');
            assert.equal(await jobs.getShutdownBlockerCount(optedIn), 0);
            const pending = await jobs.getPendingHistoryJobs(100);
            assert(pending.length > 0 && pending.length <= ids.length);
            assert(pending.every(job => ids.includes(job.id)));
            // Maintenance must not prevent delivery of large retained snapshots.
            await jobs.cleanupExpired();
            assert((await jobs.getShutdownBlockerCount()) > 0);
            const delivered = new Set();
            while (delivered.size < ids.length) {
                const page = await jobs.getPendingHistoryJobs(100);
                assert(page.length > 0, 'History batching stopped making progress');
                for (const job of page) {
                    assert(ids.includes(job.id) && !delivered.has(job.id));
                    await jobs.setHistoryPhase(job.id, 'committed');
                    delivered.add(job.id);
                    await Bun.sleep(400);
                }
            }
            assert.equal(await jobs.getShutdownBlockerCount(), 0);
            await jobs.cleanupExpired();
            assert.equal((await jobs.getJob(ids[0], 'large-history')).content.length, 800000);
        });
        if (process.argv[8] === 'dashboard') await check('dashboard waits, cancels and restarts with the real Convex provider', async () => {
            const logPath = join(evidence, 'dashboard.log');
            const log = await open(logPath, 'w', 0o600);
            let code;
            try {
                const child = Bun.spawn([process.execPath, 'run', 'test:e2e:server-restarts', '--failure', '--dev', '--https', '--background=convex'], {
                    cwd: host, env: { ...process.env, OR3_RESTART_E2E_CONVEX_URL: url, OR3_RESTART_E2E_CONVEX_ADMIN_KEY: adminKey },
                    stdout: log.fd, stderr: log.fd,
                });
                code = await child.exited;
            } finally { await log.close(); }
            const output = await readFile(logPath, 'utf8');
            assert(!output.includes(adminKey), 'Dashboard output leaked the disposable backend credential');
            assert.equal(code, 0, output.slice(-12000));
        });
        await check('unavailable backend cancels preparation and retains admission', async () => {
            backend.kill(); await backend.exited; backend = undefined;
            const controller = createShutdownController({ shutdownTimeoutMs: 100, getBackgroundJobCount: () => jobs.getShutdownBlockerCount() });
            assert.deepEqual(await controller.prepare('offline', 100), { drained: false, reason: 'work_active' });
            assert.equal(controller.canStartWork(), true);
        });
        await writeFile(join(evidence, 'drain.json'), JSON.stringify({ passed: true, provider, checks }, null, 2));
        console.log('Evidence: ' + join(evidence, 'drain.json'));
    } else if (signupOnly) {
    // Supply only Nuxt configuration; the adapter and Convex transport stay real.
    const runtimeConfig = { auth: { provider: 'basic-auth' }, sync: { convexUrl: url, convexAdminKey: adminKey } };
    mock.module(join(provider, 'src/shims/imports.ts'), () => ({ useRuntimeConfig: () => runtimeConfig }));
    const { ConvexAuthWorkspaceStore } = await import(join(provider, 'src/runtime/server/auth/convex-auth-workspace-store.ts'));
    await check('short-code hash lookup, signup rollback, conflict, recipient-only ownership, active-preserving replay, accept/revoke, bounded retention and pagination', async () => {
        const { ConvexHttpClient } = await import(join(host, 'node_modules/convex/dist/esm/browser/index.js'));
        const client = new ConvexHttpClient(url);
        const subject = 'signup-conflict-recipient', email = 'signup-conflict@example.test';
        client.setAdminAuth(adminKey, { subject, issuer: 'https://or3.ai/auth/basic-auth', or3_server: true, email });
        await client.mutation('workspaces:backfillSignupInviteEmails', {});
        const rollbackId = crypto.randomUUID();
        await client.mutation('workspaces:createSignupInvite', {id:rollbackId,email,token_hash:rollbackId,expires_at:Date.now()+3600_000,created_by_admin:'test-admin'});
        const snapshotBefore = await client.query('upgradeProbe:snapshotSignup', {});
        await assert.rejects(client.mutation('upgradeProbe:rollbackSignup',{input:{invite_id:rollbackId,token_hash:rollbackId,email,provider:'basic-auth',provider_user_id:subject}}), /Injected post-provision failure/);
        assert.deepEqual(await client.query('upgradeProbe:snapshotSignup', {}),snapshotBefore);
        assert.deepEqual(await client.query('workspaces:validateSignupInvite',{id:rollbackId,email,token_hash:rollbackId}),{ok:true});
        const id = crypto.randomUUID(), hash = crypto.randomUUID();
        const expiresAt = Date.now()+3600_000;
        await client.mutation('workspaces:createSignupInvite', { id, email, token_hash: hash, expires_at: expiresAt, created_by_admin: 'test-admin' });
        // Wrong hashes, leaked receipts, or unavailable functions must fail at
        // the deployed backend through the real SSR transport.
        const lookupStore = new ConvexAuthWorkspaceStore();
        assert.deepEqual(await lookupStore.findSignupInviteByTokenHash({ token_hash: hash }), { id, email, expires_at: expiresAt });
        assert.equal(await lookupStore.findSignupInviteByTokenHash({ token_hash: 'incorrect-hash' }), null);
        const args = { invite_id: id, token_hash: hash, email, provider: 'basic-auth', provider_user_id: subject };
        const results = await Promise.all(Array.from({length: 8}, () => client.mutation('workspaces:acceptSignupInviteAndProvisionUser', args)));
        assert.equal(results.filter(r => r.ok && r.created).length, 1);
        assert.equal(await lookupStore.findSignupInviteByTokenHash({ token_hash: hash }), null);
        assert.equal(new Set(results.map(r => r.workspace_id)).size, 1);
        const rows = JSON.parse((await convexRun('run', 'upgradeProbe:read', '{}')).output.trim());
        const privateRow = rows.find(w => w._id === results[0].workspace_id);
        assert.equal(privateRow.owner_user_id, results[0].user_id);
        assert.equal(privateRow.name, 'My Workspace');
        assert.equal(rows.length, before.length+1);
        const snapshot = await client.query('upgradeProbe:snapshotSignup', {});
        assert.deepEqual(snapshot.members.filter(m=>m.workspace_id===results[0].workspace_id).map(m=>({user_id:m.user_id,role:m.role})),[{user_id:results[0].user_id,role:'owner'}]);
        const other = await client.mutation('workspaces:create',{name:'Other selection'});
        await client.mutation('workspaces:setActive',{workspace_id:other});
        await client.mutation('workspaces:acceptSignupInviteAndProvisionUser',args);
        assert.equal((await client.query('upgradeProbe:snapshotSignup', {})).users.find(u=>u._id===results[0].user_id).active_workspace_id,other);
        const used = await client.mutation('workspaces:revokeSignupInvite', {id});
        assert.deepEqual(used, {ok:false,reason:'already_used'});
        const second = crypto.randomUUID();
        await client.mutation('workspaces:createSignupInvite', { id: second, email, token_hash: second, expires_at: Date.now()+3600_000, created_by_admin:'test-admin' });
        client.setAdminAuth(adminKey, {subject:'different-canonical-identity',issuer:'https://or3.ai/auth/basic-auth',or3_server:true,email});
        assert.deepEqual(await client.mutation('workspaces:acceptSignupInviteAndProvisionUser', {...args, provider_user_id:'different-canonical-identity', invite_id:second, token_hash:second}), {ok:false,reason:'account_exists'});
        assert.equal(JSON.parse((await convexRun('run','upgradeProbe:read','{}')).output.trim()).length,rows.length+1);
        const raced = crypto.randomUUID();
        const raceSubject = 'race-subject', raceEmail = 'race@example.test';
        client.setAdminAuth(adminKey,{subject:raceSubject,issuer:'https://or3.ai/auth/basic-auth',or3_server:true,email:raceEmail});
        await client.mutation('workspaces:createSignupInvite',{id:raced,email:raceEmail,token_hash:raced,expires_at:Date.now()+3600_000,created_by_admin:'test-admin'});
        const [accepted,revoked] = await Promise.all([
            client.mutation('workspaces:acceptSignupInviteAndProvisionUser',{invite_id:raced,token_hash:raced,email:raceEmail,provider:'basic-auth',provider_user_id:raceSubject}),
            client.mutation('workspaces:revokeSignupInvite',{id:raced}),
        ]);
        assert.notEqual(accepted.ok,revoked.ok);
        if(accepted.ok) assert.equal(revoked.reason,'already_used'); else assert.equal(accepted.reason,'revoked');
        for(let n=0;n<105;n++) await client.mutation('workspaces:createSignupInvite',{id:'history-'+n,email:raceEmail,token_hash:'history-hash-'+n,expires_at:Date.now()+3600_000,created_by_admin:'test-admin'});
        const history = await client.mutation('workspaces:listSignupInvites',{limit:2});
        assert.equal(history.invites.length,2); assert(history.next_cursor); assert(!('token_hash' in history.invites[0]));
        // Failure modes: wrapped cursor errors become 500, valid continuation
        // repeats a page, or unrelated pagination failures are mislabeled 400.
        await check('signup history HTTP cursor errors are 400, valid pages advance, and other failures remain server errors', async () => {
            const store = new ConvexAuthWorkspaceStore();
            // Supply an authorized store without booting Nuxt's admin session;
            // the host route, provider adapter, and backend run unchanged.
            mock.module(join(host, 'server/admin/signup-invites.ts'), () => ({
                requireSignupInviteStore: async () => ({ store, config: runtimeConfig }),
            }));
            const { default: handler } = await import(join(host, 'server/api/admin/signup-invites/list.get.ts'));
            const { createApp, toWebHandler } = await import(join(host, 'node_modules/h3/dist/index.mjs'));
            const server = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: toWebHandler(createApp().use(handler)) });
            const endpoint = `http://127.0.0.1:${server.port}/api/admin/signup-invites/list?limit=2`;
            try {
                for (const cursor of ['not-a-convex-cursor', '00'.repeat(64), history.next_cursor.slice(0, -16)]) {
                    const invalid = await fetch(endpoint + '&cursor=' + encodeURIComponent(cursor));
                    assert.equal(invalid.status, 400);
                    assert.equal((await invalid.json()).statusMessage, 'Invalid invite cursor');
                }
                const firstResponse = await fetch(endpoint);
                assert.equal(firstResponse.status, 200);
                const first = await firstResponse.json();
                assert.equal(first.invites.length, 2);
                assert(first.next_cursor);
                const nextResponse = await fetch(endpoint + '&cursor=' + encodeURIComponent(first.next_cursor));
                assert.equal(nextResponse.status, 200);
                const next = await nextResponse.json();
                assert.equal(next.invites.length, 2);
                assert(next.invites.every(invite => first.invites.every(previous => previous.id !== invite.id)));
                // A non-cursor database pagination error must not be recast as
                // a cursor error. HTTP validates limit before calling the store.
                await assert.rejects(store.listSignupInvites({ limit: NaN }), error => {
                    assert.notEqual(error.statusCode, 400);
                    assert.doesNotMatch(error.message, /Invalid invite cursor/);
                    return true;
                });
            } finally {
                server.stop(true);
            }
        });
        await client.mutation('upgradeProbe:expireSignupHistory',{});
        const cleaned = await client.mutation('workspaces:listSignupInvites',{limit:100});
        assert.equal(cleaned.invites.length,9); // 109 initial invitations minus the bounded 100-row sweep

    });

        await check('signup uses a bounded, resumable legacy email migration and indexed uniqueness above the transaction read limit', async () => {
            const { ConvexHttpClient } = await import(join(host, 'node_modules/convex/dist/esm/browser/index.js'));
            const client = new ConvexHttpClient(url);
            const email = 'large-signup@example.test', subject = 'large-signup';
            client.setAdminAuth(adminKey, { subject, issuer: 'https://or3.ai/auth/basic-auth', or3_server: true, email });
            // More users than one Convex transaction can read. The mixed-case
            // duplicate at the end also guards against a partial-backfill bypass.
            for (let offset = 0; offset < 33_000; offset += 1000) {
                await client.mutation('upgradeProbe:seedLegacyUsers', { offset, count: 1000 });
                await Bun.sleep(100); // Keep fixture insertion below the local backend's write-rate limit.
            }
            const id = crypto.randomUUID();
            await client.mutation('workspaces:createSignupInvite', { id, email, token_hash: id, expires_at: Date.now() + 3600_000, created_by_admin: 'test-admin' });
            const input = { invite_id: id, token_hash: id, email, provider: 'basic-auth', provider_user_id: subject };
            await assert.rejects(client.mutation('workspaces:acceptSignupInviteAndProvisionUser', input), /Signup email index requires backfill/);
            const first = await client.mutation('workspaces:backfillSignupInviteEmails', {});
            assert.equal(first.done, false);
            assert.equal(first.updated, 100);
            await assert.rejects(client.mutation('workspaces:acceptSignupInviteAndProvisionUser', input), /Signup email index requires backfill/);
            // Exercise the production adapter's automatic resume against the
            // real backend. Only Nuxt's runtime configuration is supplied here.
            const resumed = new ConvexAuthWorkspaceStore();
            const accepted = await resumed.acceptSignupInviteAndProvisionUser(input);
            assert.equal(accepted.ok, true);
            assert.equal(accepted.created, true);
            assert.deepEqual(await client.mutation('workspaces:backfillSignupInviteEmails', {}), { done: true, updated: 0 });
            const duplicateEmail = 'legacy-32999@example.test', duplicateId = crypto.randomUUID();
            await resumed.createSignupInvite({ id: duplicateId, email: duplicateEmail, token_hash: duplicateId, expires_at: Date.now() + 3600_000, created_by_admin: 'test-admin' });
            assert.deepEqual(await resumed.acceptSignupInviteAndProvisionUser({ ...input, invite_id: duplicateId, token_hash: duplicateId, email: duplicateEmail, provider_user_id: 'legacy-duplicate' }), { ok: false, reason: 'account_exists' });
        });

        await writeFile(join(evidence, 'signup.json'), JSON.stringify({ passed: true, checks }, null, 2)+'\n');
        console.log('Evidence: '+join(evidence,'signup.json'));
    } else {
    await check('missing deployment credential refuses before any source mutation', async () => {
        const result = await run([cli, 'deploy'], { CONVEX_SELF_HOSTED_ADMIN_KEY: '' });
        assert.notEqual(result.code, 0); assert.match(result.output, /credential|CONVEX_DEPLOY_KEY/i);
        await assertOriginalMarker();
    });
    await check('custom edits block before any scaffold change', async () => {
        const schemaPath = join(root, 'convex/schema.ts');
        const schema = await readFile(schemaPath, 'utf8');
        await writeFile(schemaPath, schema + '\n// User customization\n');
        const result = await run([cli, 'deploy']);
        assert.notEqual(result.code, 0);
        assert.match(result.output, /customized|conflict/i);
        await assertOriginalMarker();
        await writeFile(schemaPath, schema);
    });
    await check('a template symlink cannot overwrite a file outside the scaffold', async () => {
        const schemaPath = join(root, 'convex/schema.ts'), outside = join(root, 'outside-schema.ts');
        const contents = await readFile(schemaPath);
        await rm(schemaPath); await writeFile(outside, contents); await symlink(outside, schemaPath);
        try {
            const result = await run([cli, 'deploy']); assert.notEqual(result.code, 0); assert.match(result.output, /symbolic link/i);
            assert.deepEqual(await readFile(outside), contents);
            await assertOriginalMarker();
        } finally { await rm(schemaPath); await writeFile(schemaPath, contents); }
    });
    await check('credential destination mismatch refuses before mutation', async () => {
        const result = await run([cli, 'deploy'], { CONVEX_SELF_HOSTED_URL: `http://127.0.0.1:${sitePort}` });
        assert.notEqual(result.code, 0); assert.match(result.output, /match|target/i);
        await assertOriginalMarker();
    });
    await check('upgrade adopts untouched previous scaffold and verifies the real backend', async () => {
        const result = await run([cli, 'deploy'], { CONVEX_DEPLOY_KEY: adminKey, CONVEX_SELF_HOSTED_ADMIN_KEY: 'separate-runtime-auth-key' });
        assert.equal(result.code, 0, result.output); assert.match(result.output, /verified/i);
        assert.deepEqual(JSON.parse((await convexRun('run', 'upgradeProbe:read', '{}')).output.trim()), before);
    });
    const marker = JSON.parse((await convexRun('run', 'or3Backend:version', '{}')).output.trim());
    await check('concurrent source starts cannot own the same backend update', async () => {
        process.kill(backend.pid, 'SIGSTOP');
        const first = run([cli, 'deploy']);
        try {
            for (let i = 0; i < 100; i++) { try { await readFile(join(root, '.or3/convex-update.lock/owner.json')); break; } catch { await Bun.sleep(10); } }
            const second = await run([cli, 'deploy']); assert.notEqual(second.code, 0); assert.match(second.output, /already running/i);
        } finally { process.kill(backend.pid, 'SIGCONT'); }
        assert.equal((await first).code, 0);
    });
    await check('an interrupted owner lease is recovered without changing data', async () => {
        await mkdir(join(root, '.or3/convex-update.lock'));
        await writeFile(join(root, '.or3/convex-update.lock/owner.json'), '{"pid":2147483647}');
        const result = await run([cli, 'deploy']); assert.equal(result.code, 0, result.output);
        assert.deepEqual(JSON.parse((await convexRun('run', 'upgradeProbe:read', '{}')).output.trim()), before);
    });
    await check('invalid new functions fail deployment without erasing existing records', async () => {
        const markerPath = join(root, 'convex/or3Backend.ts');
        const source = await readFile(markerPath, 'utf8');
        await writeFile(markerPath, source.replace(marker.providerVersion, '0.0.1').replace(marker.digest, 'e'.repeat(64)));
        await convexRun('deploy', '--yes', '--typecheck', 'enable');
        await writeFile(markerPath, source);
        const invalid = join(root, 'convex/invalidUpgrade.ts');
        await writeFile(invalid, 'const bad: number = "invalid"; export { bad };\n');
        const result = await run([cli, 'deploy']); assert.notEqual(result.code, 0); assert.match(result.output, /deployment failed/i);
        assert.deepEqual(JSON.parse((await convexRun('run', 'upgradeProbe:read', '{}')).output.trim()), before);
        await rm(invalid);
        const interrupted = Bun.spawn([process.execPath, cli, 'deploy'], { cwd: root, env, stdout: 'pipe', stderr: 'pipe' });
        let observed = false;
        for (let i = 0; i < 200; i++) {
            if ((await readdir(join(root, '.or3'))).some((name) => name.startsWith('convex-deploy-') && name.endsWith('.env'))) { observed = true; break; }
            await Bun.sleep(10);
        }
        assert(observed, 'Did not reach the real Convex CLI deployment boundary');
        process.kill(interrupted.pid, 'SIGTERM');
        const [stdout, stderr, code] = await Promise.all([new Response(interrupted.stdout).text(), new Response(interrupted.stderr).text(), interrupted.exited]);
        assert.notEqual(code, 0, stdout + stderr);
        assert(!((stdout + stderr).includes(adminKey)), 'Interrupted output leaked a credential');
        assert(!(await readdir(join(root, '.or3'))).some((name) => name.startsWith('convex-deploy-') || name === 'convex-update.lock'), 'Interrupted deploy retained an active child lease or secret environment file');
        checks.push('interrupted deployment stops its child and preserves retryable source');
        const retried = await run([cli, 'deploy']); assert.equal(retried.code, 0, retried.output);
    });
    await check('restart skips deployment and preserves generated declarations', async () => {
        const generated = await readFile(join(root, 'convex/_generated/api.d.ts'));
        const result = await run([cli, 'deploy']); assert.equal(result.code, 0, result.output); assert.match(result.output, /already|matches/i);
        assert.deepEqual(await readFile(join(root, 'convex/_generated/api.d.ts')), generated);
    });
    await check('backend restart retains marker and data', async () => {
        backend.kill(); await backend.exited; backend = start(); await ready();
        assert.deepEqual(JSON.parse((await convexRun('run', 'or3Backend:version', '{}')).output.trim()), marker);
        assert.deepEqual(JSON.parse((await convexRun('run', 'upgradeProbe:read', '{}')).output.trim()), before);
        const result = await run([cli, 'deploy']); assert.equal(result.code, 0, result.output); assert.match(result.output, /already|matches/i);
    });
    await check('background assistant without an order key admits, replays and completes through indexed history after upgrade', async () => {
        // Pending assistant rows bypass the foreground sync hook that supplies order_key.
        // Exercise real schema validation, indexed history reads and terminal persistence:
        // missing keys must be derived from the admitted HLC; existing keys must survive.
        const { ConvexHttpClient } = await import(join(host, 'node_modules/convex/dist/esm/browser/index.js'));
        const internalAdmin = new ConvexHttpClient(url);
        internalAdmin.setAdminAuth(adminKey);
        const workspace_id = before[0]._id;
        const workspace = { user_id: before[0].owner_user_id };
        const common = { clock: 1, created_at: 1, updated_at: 1, deleted: false };
        const generationId = crypto.randomUUID();
        const backgroundThread = 'background-' + generationId;
        const assistantId = 'assistant-' + generationId;
        const admission = {
            workspace_id, actor_user_id: workspace.user_id, generation_id: generationId,
            message_id: assistantId, kind: 'new-turn', fingerprint: generationId,
            device_id: 'background:' + generationId,
            records: [
                { table_name: 'threads', record: { ...common, id: backgroundThread, title: 'Background ordering regression', status: 'ready', pinned: false, forked: false } },
                { table_name: 'messages', record: { ...common, id: 'user-' + generationId, thread_id: backgroundThread, role: 'user', index: 0, order_key: 'preserved-user-order', data: { content: 'Synthetic request' } } },
                { table_name: 'messages', record: { ...common, id: assistantId, thread_id: backgroundThread, role: 'assistant', index: 1, pending: true, data: { content: '', generation_id: generationId, generation_state: 'streaming' } } },
            ].map(entry => ({ ...entry, op_id: crypto.randomUUID() })),
        };
        const admitted = await internalAdmin.mutation('sync:admitChatGeneration', admission);
        assert.equal(admitted.status, 'admitted');
        assert.deepEqual(admitted.hookRows.map(({ tableName, wasExisting, applied }) => ({ tableName, wasExisting, applied })), [
            { tableName: 'threads', wasExisting: false, applied: true },
            { tableName: 'messages', wasExisting: false, applied: true },
        ]);
        const admissionReplay = await internalAdmin.mutation('sync:admitChatGeneration', admission);
        assert.equal(admissionReplay.replayed, true);
        assert.equal(admissionReplay.hookRows, undefined);
        assert.equal(admissionReplay.serverVersion, admitted.serverVersion);
        const historyQuery = { workspace_id, actor_user_id: workspace.user_id, query: { kind: 'thread_page', thread_id: backgroundThread, limit: 10 } };
        const pendingHistory = await internalAdmin.query('sync:readChatHistory', historyQuery);
        assert.deepEqual(pendingHistory.messages.map((row) => row.id), ['user-' + generationId, assistantId]);
        assert.equal(pendingHistory.messages[0].order_key, 'preserved-user-order');
        assert.equal(typeof pendingHistory.messages[1].order_key, 'string');
        assert(pendingHistory.messages[1].order_key.length > 0);
        assert.equal(pendingHistory.messages[1].order_key, pendingHistory.messages[1].hlc);
        const terminal = { workspace_id, actor_user_id: workspace.user_id, generation_id: generationId, message_id: assistantId,
            admission_clock: common.clock, fingerprint: 'terminal-' + generationId, device_id: 'background:' + generationId,
            op_id: crypto.randomUUID(), snapshot: { status: 'complete', content: 'Synthetic background reply completed.', reasoning: '', completedAt: Date.now() } };
        assert.equal((await internalAdmin.mutation('sync:finalizeChatGeneration', terminal)).status, 'committed');
        assert.equal((await internalAdmin.mutation('sync:finalizeChatGeneration', terminal)).replayed, true);
        const terminalHistory = await internalAdmin.query('sync:readChatHistory', historyQuery);
        assert.equal(terminalHistory.messages[1].pending, false);
        assert.equal(terminalHistory.messages[1].data.content, terminal.snapshot.content);
        assert.equal(terminalHistory.messages[1].order_key, pendingHistory.messages[1].order_key);
    });
    await check('older source refuses a newer incompatible backend', async () => {
        const markerPath = join(root, 'convex/or3Backend.ts');
        const source = await readFile(markerPath, 'utf8');
        await writeFile(markerPath, source.replace(marker.providerVersion, '99.0.0').replace(marker.digest, 'f'.repeat(64)));
        await convexRun('deploy', '--yes', '--typecheck', 'enable');
        const result = await run([cli, 'deploy']); assert.notEqual(result.code, 0); assert.match(result.output, /newer|downgrade/i);
        await writeFile(markerPath, source); await convexRun('deploy', '--yes', '--typecheck', 'enable');
    });
    // Real concurrent transactions must enforce shared capacity; a route-side
    // count or a scripted database cannot prove this invariant.
    await check('concurrent webhook registrations cannot exceed the durable scope quota', async () => {
        const { ConvexHttpClient } = await import(join(host, 'node_modules/convex/dist/esm/browser/index.js'));
        const client = new ConvexHttpClient(url);
        client.setAdminAuth(adminKey);
        const outcomes = await Promise.all(Array.from({ length: 12 }, () => client.mutation('webhooks:createWebhook', {
            id: crypto.randomUUID(), scope: 'user', user_id: 'quota-member', workspace_id: 'quota-workspace',
            url: 'https://example.test/webhook', label: '', events: ['thread.created'], custom_hooks: [],
            signing_secret_enc: 'synthetic', enabled: true, health: 'unknown',
            created_at: Date.now(), updated_at: Date.now(), registration_limit: 5,
        })));
        assert.equal(outcomes.filter(Boolean).length, 5);
        assert.equal(outcomes.filter(value => value === null).length, 7);
    });
    await check('unavailable backend never becomes permission to deploy', async () => {
        backend.kill(); await backend.exited; backend = undefined;
        const result = await run([cli, 'deploy']); assert.notEqual(result.code, 0); assert.match(result.output, /reach|fetch|connect/i);
    });
    await writeFile(join(evidence, 'lifecycle.json'), JSON.stringify({ passed: true, provider, root, url, marker, checks, retainedRecords: before.length }, null, 2) + '\n');
    console.log('Evidence: ' + join(evidence, 'lifecycle.json'));
    }
} finally {
    if (backend) { backend.kill(); await backend.exited; }
    await rm(envPath, { force: true });
}
