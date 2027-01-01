import { makeFunctionReference } from 'convex/server';
import { ConvexError } from 'convex/values';
import type { Doc } from './_generated/dataModel';
import type { QueryCtx, MutationCtx } from './_generated/server';
import { readHistory } from './syncHistory';

export type Grant = Doc<'mcp_grants'>;
export type Turn = Doc<'mcp_turns'>;
type Kind = Doc<'mcp_payloads'>['kind'];
export const bytes = (s: string) => new TextEncoder().encode(s).length;
export function fail(code: 'denied' | 'missing' | 'expired' | 'conflict' | 'waiting' | 'invalid' | 'too_long'): never {
    throw new ConvexError({ inbox: code });
}

export async function fence(ctx: QueryCtx, generation?: number) {
    const history = await readHistory(ctx);
    const epoch = await ctx.db.query('mcp_epoch').unique();
    if (generation !== undefined && epoch?.history === history && generation < epoch.generation) return '';
    return JSON.stringify([history, epoch?.nonce]);
}

// The host's policy generation increases on each switch. Retire the entire
// previous generation atomically even when its physical cleanup takes pages.
export async function advanceGeneration(ctx: MutationCtx, generation: number) {
    const history = await readHistory(ctx);
    const epoch = await ctx.db.query('mcp_epoch').unique();
    if (!epoch) await ctx.db.insert('mcp_epoch', { generation, history });
    else if (epoch.history !== history || epoch.generation < generation)
        await ctx.db.patch(epoch._id, { generation, history });
    else if (generation < epoch.generation) fail('denied');
}

export const getGrant = (ctx: QueryCtx, id: string) =>
    ctx.db.query('mcp_grants').withIndex('by_key', q => q.eq('id', id)).unique();
export const boundGrant = (ctx: QueryCtx, binding: string) =>
    ctx.db.query('mcp_grants').withIndex('by_binding', q => q.eq('binding', binding)).unique();
export const blocked = (ctx: QueryCtx, binding: string) =>
    ctx.db.query('mcp_invalidated').withIndex('by_binding', q => q.eq('binding', binding)).unique();

export function view(g: Grant) {
    const { id, owner, workspace, name, created, expires, generation, binding, challenge, ready, sequence, epoch, status } = g;
    return { id, owner, workspace, name, created, expires, generation, binding, challenge, ready, sequence, epoch, status };
}
export async function requireGrant(ctx: QueryCtx, id: string) {
    return (await getGrant(ctx, id)) ?? fail('missing');
}

// Check the original membership row. Rejoining a workspace, restoring a
// workspace or rotating history cannot resurrect a previously issued grant.
export async function authority(ctx: QueryCtx, g: Grant) {
    if (!g.open || g.fence !== await fence(ctx, g.generation)) return null;
    const [workspace, user, member] = await Promise.all([ctx.db.get(g.workspace), ctx.db.get(g.owner), ctx.db.get(g.member)]);
    if (!workspace || workspace.deleted || g.workspace_epoch !== workspace.inbox_epoch || !user ||
        member?.user_id !== g.owner || member.workspace_id !== g.workspace) return null;
    return member;
}
export async function visibleGrant(ctx: QueryCtx, g: Grant) {
    if (g.open && !await authority(ctx, g)) return view({ ...g, status: 'revoked', challenge: null, sequence: g.sequence + 1 });
    return view(g);
}
export async function live(ctx: QueryCtx, id: string, tools = false) {
    const g = await requireGrant(ctx, id);
    if (g.expires <= Date.now()) fail('expired');
    const member = await authority(ctx, g);
    if (!member || (g.status !== 'testing' && g.status !== 'active')) fail('denied');
    if (tools && (g.status !== 'active' || member.role === 'viewer')) fail('denied');
    return g;
}

export const lookup = (ctx: QueryCtx, agent: string, client: string) =>
    ctx.db.query('mcp_turns').withIndex('by_client', q => q.eq('agent', agent).eq('client', client)).unique();
export async function byRequest(ctx: QueryCtx, g: Grant, request: string) {
    const t = await ctx.db.query('mcp_turns').withIndex('by_request', q => q.eq('agent', g.id).eq('request', request)).unique();
    if (!t || t.position <= g.cleared) fail('missing');
    return t;
}
export const pendingTurn = (ctx: QueryCtx, g: Grant) => g.pending ? byRequest(ctx, g, g.pending) : null;

function chunks(ctx: QueryCtx, agent: string, kind: Kind, request: string) {
    return ctx.db.query('mcp_payloads').withIndex('by_value', q =>
        q.eq('agent', agent).eq('kind', kind).eq('request', request)).take(24);
}
export async function readValue(ctx: QueryCtx, id: string, kind: Kind, request: string) {
    const rows = await chunks(ctx, id, kind, request);
    return rows.length ? rows.map(row => row.text).join('') : undefined;
}
export async function clearValue(ctx: MutationCtx, id: string, kind: Kind, request: string) {
    for (const row of await chunks(ctx, id, kind, request)) await ctx.db.delete(row._id);
}
const limits = { question: 1280 * 1024, answer: 3 * 1024 * 1024, grants: 512 * 1024, calls: 4 * 1024 * 1024 };
export async function writeValue(ctx: MutationCtx, agent: string, kind: Kind, request: string, value: string) {
    const size = bytes(value);
    if (size > limits[kind]) fail('too_long');
    if (kind !== 'question' && kind !== 'answer') await clearValue(ctx, agent, kind, request);
    // <= 576 KiB UTF-8 per row, including text made entirely of BMP characters.
    let offset = 0, part = 0;
    do {
        let end = Math.min(value.length, offset + 192 * 1024);
        if (end < value.length && /[\uD800-\uDBFF]/.test(value[end - 1]!)) end--;
        await ctx.db.insert('mcp_payloads', { agent, kind, request, part: part++, text: value.slice(offset, end) });
        offset = end;
    } while (offset < value.length);
    return size;
}

export async function readAnswer(ctx: QueryCtx, row: Turn) {
    if (!row.answer_size) return row.answer;
    const answer = await readValue(ctx, row.agent, 'answer', row.request) ?? fail('missing');
    if (bytes(answer) !== row.answer_size) fail('missing');
    return answer;
}
export async function present(ctx: QueryCtx, row: Turn) {
    const text = await readValue(ctx, row.agent, 'question', row.request) ?? fail('missing');
    const answer = await readAnswer(ctx, row);
    if (bytes(text) !== row.size) fail('missing');
    return {
        requestId: row.request, clientId: row.client, text, order: row.position, createdAt: row.created,
        alert: row.alert, state: row.state, ...(row.read_at === undefined ? {} : { readAt: row.read_at }),
        ...(answer === undefined ? {} : { reply: { text: answer, at: row.answered!, late: row.stopped !== undefined } }),
    };
}
export async function insert(ctx: MutationCtx, g: Grant, client: string, text: string) {
    const n = g.sequence + 1, request = crypto.randomUUID(), now = Date.now();
    const size = await writeValue(ctx, g.id, 'question', request, text);
    await ctx.db.patch(g._id, { sequence: n, pending: request });
    const turn = await ctx.db.insert('mcp_turns', {
        request, agent: g.id, client, size, state: 'queued', created: now, position: n, changed: n,
        alert: g.ready === 1 ? 'waiting' : 'none', due: g.ready === 1 ? now : undefined, attempt: 0,
    });
    return present(ctx, (await ctx.db.get(turn))!);
}
export async function stopTurn(ctx: MutationCtx, row: Turn, changed: number) {
    if (row.has_calls) await clearValue(ctx, row.agent, 'calls', row.request);
    await ctx.db.patch(row._id, { state: 'stopped', stopped: Date.now(), changed, due: undefined,
        alert: row.alert === 'waiting' ? 'none' : row.alert, has_calls: undefined });
}
export async function invalidateBinding(ctx: MutationCtx, binding: string) {
    if (!await blocked(ctx, binding)) {
        await ctx.db.insert('mcp_invalidated', { binding, expires: Date.now() + 32 * 86400000 });
        await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('inboxIssuer:purgeIssuer'), { binding });
    }
}
export async function revokeGrant(ctx: MutationCtx, g: Grant) {
    if (!g.open) return g;
    const pending = await pendingTurn(ctx, g);
    if (pending) await stopTurn(ctx, pending, g.sequence + 1);
    await clearValue(ctx, g.id, 'grants', '');
    if (g.binding) await invalidateBinding(ctx, g.binding);
    const patch = { status: 'revoked' as const, open: false, sequence: g.sequence + 1,
        pending: undefined, challenge: null, digest: undefined };
    await ctx.db.patch(g._id, patch);
    return { ...g, ...patch };
}
export async function eraseGrant(ctx: MutationCtx, g: Grant) {
    const remove = g.status === 'revoked';
    if (remove) await ctx.db.delete(g._id);
    else await ctx.db.patch(g._id, { epoch: g.epoch + 1, cleared: g.sequence, pending: undefined });
    // Hide the entire range atomically. New turns have a larger position and
    // cannot be removed by a delayed cleanup from an earlier erase.
    await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('inboxMaintenance:purgeHistory'),
        { id: g.id, through: g.sequence, remove, after: remove ? 0 : g.cleared });
}
