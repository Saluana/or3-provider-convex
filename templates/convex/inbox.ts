/** Only the host can access this store. Every operation that consumes a
 * request, grants authority or changes a receipt runs in one Convex mutation. */
import { v } from 'convex/values';
import { internalQuery, internalMutation, type QueryCtx } from './_generated/server';
import { advanceGeneration, authority, blocked, boundGrant, byRequest, bytes, clearValue, eraseGrant, fail, fence,
    getGrant, insert, live, lookup, pendingTurn, present, readAnswer, readValue, requireGrant, revokeGrant,
    stopTurn, view, visibleGrant, writeValue, type Grant, type Turn } from './inboxData';
import { issuerRow } from './inboxIssuer';

const id = v.string(), request = v.string(), client = v.string(), text = v.string();
const actor = { owner: v.id('users'), workspace: v.id('workspaces') };
const invitation = { ...actor, digest: v.string(), generation: v.number() };
const alert = { id, request, attempt: v.number() };
const day = 86400000;

export const get = internalQuery({ args: { id }, handler: async (ctx, a) => {
    const g = await getGrant(ctx, a.id);
    return g ? visibleGrant(ctx, g) : null;
} });
export const bound = internalQuery({ args: { binding: v.string() }, handler: async (ctx, a) => {
    const g = await boundGrant(ctx, a.binding);
    return g ? visibleGrant(ctx, g) : null;
} });
export const list = internalQuery({ args: { ...actor, cursor: v.union(v.null(), v.string()) }, handler: async (ctx, a) => {
    const batch = await ctx.db.query('mcp_grants').withIndex('by_owner', q =>
        q.eq('owner', a.owner).eq('workspace', a.workspace)).order('desc').paginate({ numItems: 64, cursor: a.cursor });
    return { grants: await Promise.all(batch.page.map(g => visibleGrant(ctx, g))), next: batch.isDone ? null : batch.continueCursor };
} });
export const invite = internalMutation({ args: { ...invitation, name: v.string() }, handler: async (ctx, a) => {
    const workspace = await ctx.db.get(a.workspace);
    const member = await ctx.db.query('workspace_members').withIndex('by_workspace_user', q =>
        q.eq('workspace_id', a.workspace).eq('user_id', a.owner)).unique();
    if (!workspace || workspace.deleted || !member || !await ctx.db.get(a.owner)) fail('denied');
    if (await ctx.db.query('mcp_grants').withIndex('by_digest', q => q.eq('digest', a.digest)).first()) fail('conflict');
    await advanceGeneration(ctx, a.generation);
    const now = Date.now();
    const key = await ctx.db.insert('mcp_grants', { ...a, id: crypto.randomUUID(), member: member._id,
        workspace_epoch: workspace.inbox_epoch, fence: await fence(ctx), open: true, status: 'pending',
        binding: null, challenge: null, created: now, expires: now + 600000, ready: 0, sequence: 0, epoch: 0, cleared: 0 });
    return view((await ctx.db.get(key))!);
} });
export const pair = internalMutation({ args: { ...invitation, binding: v.string(), challenge: v.string() }, handler: async (ctx, a) => {
    const g = await ctx.db.query('mcp_grants').withIndex('by_digest', q => q.eq('digest', a.digest)).unique();
    if (!g || g.owner !== a.owner || g.workspace !== a.workspace || g.generation !== a.generation ||
        g.status !== 'pending' || !await authority(ctx, g)) fail('invalid');
    if (g.expires <= Date.now()) fail('expired');
    if (!a.binding || await boundGrant(ctx, a.binding) || await blocked(ctx, a.binding)) fail('conflict');
    await ctx.db.patch(g._id, { binding: a.binding, challenge: a.challenge, status: 'confirm', digest: undefined });
    return view((await ctx.db.get(g._id))!);
} });
export const confirm = internalMutation({ args: { id, challenge: v.string() }, handler: async (ctx, a) => {
    const g = await requireGrant(ctx, a.id);
    if (g.expires <= Date.now()) fail('expired');
    if (g.status !== 'confirm' || g.challenge !== a.challenge || !await authority(ctx, g)) fail('denied');
    await ctx.db.patch(g._id, { status: 'testing', expires: g.created + (g.binding?.startsWith('muse:') ? 30 : 1) * day });
    await insert(ctx, g, crypto.randomUUID(), a.challenge);
    return view((await ctx.db.get(g._id))!);
} });
export const reserveRoutine = internalMutation({ args: { id }, handler: async (ctx, a) => {
    const g = await live(ctx, a.id);
    if (!g.ready) await ctx.db.patch(g._id, { ready: 2 });
} });
export const routine = internalMutation({ args: { id }, handler: async (ctx, a) => {
    const g = await live(ctx, a.id);
    const row = await pendingTurn(ctx, g);
    const rearm = row?.state === 'queued' && (row.alert === 'none' || (g.status === 'testing' && row.alert === 'failed'));
    if (rearm) await ctx.db.patch(row._id, { alert: 'waiting', due: Date.now(), changed: g.sequence + 1,
        attempt: row.alert === 'failed' ? 0 : row.attempt });
    await ctx.db.patch(g._id, { ready: 1, sequence: g.sequence + Number(rearm) });
    return view((await ctx.db.get(g._id))!);
} });
export const revoke = internalMutation({ args: { id }, handler: async (ctx, a) =>
    view(await revokeGrant(ctx, await requireGrant(ctx, a.id))) });
export const cancelSetup = internalMutation({ args: { id, hasVaultRoutine: v.boolean() }, handler: async (ctx, a) => {
    const g = await requireGrant(ctx, a.id);
    if (g.status === 'active' || g.status === 'revoked') fail('conflict');
    const revoked = await revokeGrant(ctx, g);
    if (!a.hasVaultRoutine) await eraseGrant(ctx, revoked);
} });
export const erase = internalMutation({ args: { id }, handler: async (ctx, a) => {
    const grant = await requireGrant(ctx, a.id);
    const g = grant.open && !await authority(ctx, grant) ? await revokeGrant(ctx, grant) : grant;
    if (g.status === 'testing') fail('denied');
    if (g.status === 'revoked' && g.ready) fail('conflict');
    await eraseGrant(ctx, g);
} });

export const send = internalMutation({ args: { id, client, text }, handler: async (ctx, a) => {
    const g = await live(ctx, a.id);
    if (g.status !== 'active' || g.ready !== 1) fail('denied');
    const old = await lookup(ctx, a.id, a.client);
    if (old) {
        if (old.position <= g.cleared) fail('conflict');
        const turn = await present(ctx, old);
        return turn.text === a.text ? turn : fail('conflict');
    }
    if (g.pending) fail('waiting');
    return insert(ctx, g, a.client, a.text);
} });
export const status = internalQuery({ args: { id, client }, handler: async (ctx, a) => {
    const grant = await getGrant(ctx, a.id);
    const row = grant && await lookup(ctx, a.id, a.client);
    return row && row.position > grant.cleared ? present(ctx, row) : null;
} });

const unreadInterval = 3 * 60000;
const replyInterval = 5 * 60000;
const maxRecoveries = 2;
function recovery(t: Turn, now: number) {
    const requestId = t.request;
    if (t.state === 'queued') {
        const start = t.alert === 'none' ? t.due ?? t.created : t.created;
        const round = Math.max(0, Math.min(maxRecoveries, Math.floor((now - start) / unreadInterval)));
        const stable = start === t.created ? requestId : `${requestId}:retry:${start}`;
        return { requestId, delayedAt: start + unreadInterval, retryAt: start + (maxRecoveries + 1) * unreadInterval,
            primary: round ? `${stable}:queued:${round}` : stable, backup: stable };
    }
    const due = t.due ?? (t.read_at ?? t.created) + replyInterval;
    const available = t.attempt < maxRecoveries;
    const marker = available && now >= due ? `${requestId}:fetched:${due}` : undefined;
    return { requestId, delayedAt: due, retryAt: available ? due + unreadInterval : due, primary: marker, backup: marker };
}
function eligible(g: Grant, row: Turn, now: number) {
    if (g.status === 'active' && g.binding?.startsWith('muse:') && !row.has_calls && g.expires > now)
        return recovery(row, now);
}
async function musePending(ctx: QueryCtx, id: string) {
    const g = await getGrant(ctx, id);
    if (!g || !await authority(ctx, g)) return;
    const row = await pendingTurn(ctx, g);
    return row ? eligible(g, row, Date.now()) : undefined;
}
export const queuedMuse = internalQuery({ args: { id }, handler: async (ctx, a) => {
    const g = await getGrant(ctx, a.id);
    if (!g || g.expires <= Date.now() || !await authority(ctx, g)) return null;
    const row = await pendingTurn(ctx, g);
    return row?.state === 'queued' ? row.request : null;
} });
export const museSignal = internalQuery({ args: { id, backup: v.boolean() }, handler: async (ctx, a) => {
    const signal = await musePending(ctx, a.id);
    return (a.backup ? signal?.backup : signal?.primary) ?? null;
} });
export const museRecovery = internalQuery({ args: { id }, handler: async (ctx, a) => {
    const signal = await musePending(ctx, a.id);
    if (!signal || Date.now() < signal.delayedAt) return null;
    return { requestId: signal.requestId, stalled: Date.now() >= signal.retryAt };
} });
export const retryMuse = internalMutation({ args: { id, request }, handler: async (ctx, a) => {
    const g = await live(ctx, a.id);
    if (g.status !== 'active' || !g.binding?.startsWith('muse:')) fail('denied');
    const now = Date.now(), row = await pendingTurn(ctx, g);
    if (!row || row.request !== a.request) fail('conflict');
    const signal = eligible(g, row, now);
    if (!signal || now < signal.retryAt) fail('conflict');
    await ctx.db.patch(g._id, { sequence: g.sequence + 1 });
    await ctx.db.patch(row._id, { changed: g.sequence + 1, due: now, alert: 'none',
        attempt: row.state === 'queued' ? 0 : Math.min(row.attempt, maxRecoveries - 1) });
} });
export const read = internalMutation({
    args: { id, mode: v.union(v.literal('normal'), v.literal('queued'), v.literal('automatic')) },
    handler: async (ctx, a) => {
        const g = await live(ctx, a.id);
        if (g.ready !== 1) return null;
        const now = Date.now(), row = await pendingTurn(ctx, g);
        if (!row || (a.mode === 'queued' && row.state !== 'queued')) return null;
        const pickup = eligible(g, row, now)?.primary;
        if (a.mode === 'automatic' && !pickup) return null;
        if (row.state === 'queued') {
            const muse = g.binding?.startsWith('muse:');
            await ctx.db.patch(row._id, { state: 'fetched', read_at: now, changed: g.sequence + 1,
                due: muse ? now + replyInterval : undefined, attempt: muse ? 0 : row.attempt,
                alert: row.alert === 'waiting' ? 'none' : row.alert });
        } else if (pickup) {
            await ctx.db.patch(row._id, { attempt: row.attempt + 1, due: now + replyInterval, changed: g.sequence + 1 });
        } else return present(ctx, row);
        await ctx.db.patch(g._id, { sequence: g.sequence + 1 });
        return present(ctx, (await ctx.db.get(row._id))!);
    },
});
export const replyOnce = internalMutation({ args: { id, request, text }, handler: async (ctx, a) => {
    const g = await live(ctx, a.id);
    const row = await byRequest(ctx, g, a.request);
    if (row.answer !== undefined) return await readAnswer(ctx, row) === a.text ? { receipt: row.receipt!, fresh: false } : fail('conflict');
    if (row.state !== 'fetched' && row.state !== 'stopped') fail('denied');
    // Keep small answers inline. Only attachment envelopes may exceed the text limit.
    const large = bytes(a.text) > 16 * 1024;
    if (large && !a.text.startsWith('\u001eOR3-reply-files-v1:')) fail('too_long');
    if (g.status === 'testing') {
        if (g.challenge !== a.text || await readValue(ctx, g.id, 'question', a.request) !== a.text) fail('denied');
        await ctx.db.patch(g._id, { status: 'active', challenge: null });
    }
    const receipt = crypto.randomUUID();
    if (row.has_calls) await clearValue(ctx, g.id, 'calls', a.request);
    const answer_size = large ? await writeValue(ctx, g.id, 'answer', a.request, a.text) : undefined;
    await ctx.db.patch(row._id, { state: 'replied', answer: large ? '' : a.text, answer_size, answered: Date.now(), receipt,
        changed: g.sequence + 1, has_calls: undefined });
    await ctx.db.patch(g._id, { sequence: g.sequence + 1, ...(g.pending === a.request ? { pending: undefined } : {}) });
    return { receipt, fresh: row.stopped === undefined };
} });
export const stop = internalMutation({ args: { id, request }, handler: async (ctx, a) => {
    const g = await live(ctx, a.id);
    if (g.status !== 'active') fail('denied');
    const row = await byRequest(ctx, g, a.request);
    if (g.pending === a.request) {
        await stopTurn(ctx, row, g.sequence + 1);
        await ctx.db.patch(g._id, { pending: undefined, sequence: g.sequence + 1 });
    }
    return present(ctx, (await ctx.db.get(row._id))!);
} });

export const page = internalQuery({ args: { id, after: v.optional(v.string()), before: v.optional(v.string()) }, handler: async (ctx, a) => {
    const g = await requireGrant(ctx, a.id);
    const cursor = (n: number) => btoa([g.id, g.epoch, n].join(':')).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
    let pos = g.sequence + 1;
    if (a.after || a.before) {
        const encoded = (a.after || a.before)!;
        let decoded = '';
        try { decoded = atob(encoded.replaceAll('-', '+').replaceAll('_', '/') + '='.repeat((4 - encoded.length % 4) % 4)); }
        catch { /* Invalid cursors reset the client. */ }
        pos = Number(decoded.split(':')[2]);
        if (!Number.isSafeInteger(pos) || pos < 0 || pos > g.sequence || cursor(pos) !== encoded)
            return { turns: [], reset: true, more: false, cursor: cursor(g.sequence) };
    }
    const batch = a.after ? await ctx.db.query('mcp_turns').withIndex('by_changes', q =>
        q.eq('agent', g.id).gt('changed', Math.max(g.cleared, pos))).take(26) :
        await ctx.db.query('mcp_turns').withIndex('by_history', q =>
            q.eq('agent', g.id).gt('position', g.cleared).lt('position', pos)).order('desc').take(26);
    const rows: Turn[] = [];
    let size = 0;
    for (const row of batch) {
        // A single turn may exceed the normal page budget. Always advance its cursor.
        const weight = row.size + (row.answer_size ?? 0);
        if (rows.length === 25 || (rows.length && size + weight > 2 * 1024 * 1024)) break;
        size += weight;
        rows.push(row);
    }
    const more = rows.length < batch.length;
    if (!a.after) rows.reverse();
    return { turns: await Promise.all(rows.map(row => present(ctx, row))), more: !!a.after && more,
        cursor: cursor(a.after && more ? rows.at(-1)!.changed : g.sequence),
        ...(!a.after && more ? { older: cursor(rows[0]!.position) } : {}) };
} });

// Persist uncertainty before the host can cross the network. Claims are fenced
// by attempt so an older delivery cannot settle a replacement.
export const claim = internalMutation({ args: {}, handler: async ctx => {
    const row = await ctx.db.query('mcp_turns').withIndex('by_due', q =>
        q.eq('alert', 'waiting').lte('due', Date.now())).first();
    if (!row) return null;
    const g = await getGrant(ctx, row.agent);
    if (!g || row.request !== g.pending || row.state !== 'queued') {
        await ctx.db.patch(row._id, { alert: 'none', due: undefined });
        return null;
    }
    if (g.expires <= Date.now() || !await authority(ctx, g)) {
        await revokeGrant(ctx, g);
        return null;
    }
    await ctx.db.patch(row._id, { alert: 'uncertain', due: undefined, attempt: row.attempt + 1, changed: g.sequence + 1 });
    await ctx.db.patch(g._id, { sequence: g.sequence + 1 });
    return { id: g.id, request: row.request, attempt: row.attempt + 1 };
} });
async function claimed(ctx: QueryCtx, a: { id: string; request: string; attempt: number }) {
    const g = await getGrant(ctx, a.id);
    if (!g || g.pending !== a.request || g.expires <= Date.now() || !await authority(ctx, g)) return;
    const row = await byRequest(ctx, g, a.request);
    if (row.state === 'queued' && row.alert === 'uncertain' && row.attempt === a.attempt) return { g, row };
}
export const pending = internalQuery({ args: alert, handler: async (ctx, a) => !!await claimed(ctx, a) });
export const finish = internalMutation({ args: { ...alert, outcome: v.union(v.literal('accepted'), v.literal('failed'),
    v.literal('uncertain'), v.literal('deferred')) }, handler: async (ctx, a) => {
    const claim = await claimed(ctx, a);
    if (!claim) return;
    const { g, row } = claim;
    const retry = a.outcome === 'failed' && a.attempt < 3;
    const resumed = a.outcome === 'deferred' && !!await issuerRow(ctx, 'DotEvent', g.id);
    await ctx.db.patch(row._id, {
        alert: retry || resumed ? 'waiting' : a.outcome === 'deferred' ? 'none' : a.outcome,
        due: retry ? Date.now() + 10000 * a.attempt : resumed ? Date.now() : undefined, changed: g.sequence + 1,
    });
    await ctx.db.patch(g._id, { sequence: g.sequence + 1 });
} });

const toolRef = { id, request: v.union(v.null(), v.string()) };
async function toolState(ctx: QueryCtx, a: { id: string; request: string | null }) {
    const g = await live(ctx, a.id, true);
    const row = a.request === null ? null : await byRequest(ctx, g, a.request);
    if (row && (g.pending !== row.request || row.state !== 'fetched')) fail('denied');
    return { g, row };
}
export const readTools = internalQuery({ args: toolRef, handler: async (ctx, a) => {
    const { g, row } = await toolState(ctx, a);
    return { sequence: g.sequence, grants: await readValue(ctx, g.id, 'grants', '') ?? '[]',
        calls: row?.has_calls ? await readValue(ctx, g.id, 'calls', row.request) ?? fail('missing') : '[]' };
} });
export const writeTools = internalMutation({ args: { ...toolRef, sequence: v.number(),
    calls: v.optional(v.string()), grants: v.optional(v.string()) }, handler: async (ctx, a) => {
    const { g, row } = await toolState(ctx, a);
    if (g.sequence !== a.sequence) return false;
    if (a.grants !== undefined) {
        if (row && a.calls === undefined) fail('denied');
        await writeValue(ctx, g.id, 'grants', '', a.grants);
    }
    if (a.calls !== undefined) {
        if (!row) fail('denied');
        await writeValue(ctx, g.id, 'calls', row.request, a.calls);
        await ctx.db.patch(row._id, { has_calls: true, changed: g.sequence + 1 });
    } else {
        const pending = await pendingTurn(ctx, g);
        if (pending?.state === 'fetched') await ctx.db.patch(pending._id, { changed: g.sequence + 1 });
    }
    await ctx.db.patch(g._id, { sequence: g.sequence + 1 });
    return true;
} });
