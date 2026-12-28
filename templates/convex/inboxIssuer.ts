import { v } from 'convex/values';
import { makeFunctionReference } from 'convex/server';
import { internalMutation, internalQuery, type QueryCtx } from './_generated/server';
import { authority, blocked, boundGrant, bytes, fail, fence, invalidateBinding, revokeGrant } from './inboxData';
import { issuerFields } from './inboxTables';

const key = { kind: v.string(), id: v.string() };
const binding = v.string();
const byKey = (ctx: QueryCtx, kind: string, id: string) =>
    ctx.db.query('mcp_issuer').withIndex('by_key', q => q.eq('kind', kind).eq('id', id)).unique();

async function allowed(ctx: QueryCtx, record: { kind: string; id: string; binding: string | null; owner: string | null }) {
    const { kind, id, binding, owner } = record;
    const dot = kind === 'DotEvent', muse = kind === 'MuseSignal', attachment = kind.startsWith('Attachment');
    if (binding && await blocked(ctx, binding)) return false;
    const grant = binding && await boundGrant(ctx, binding);
    // OIDC can persist a grant before the confirmation callback binds it.
    if (!grant) return !dot && !muse && !attachment;
    if (grant.expires <= Date.now() || !await authority(ctx, grant) || (owner && owner !== grant.owner)) return false;
    if (dot || muse || attachment) {
        if (owner !== grant.owner || (!attachment && grant.id !== id)) return false;
        if (dot) return !binding!.startsWith('muse:');
        return grant.status === 'active' && (!muse || binding!.startsWith('muse:'));
    }
    return true;
}
export async function issuerRow(ctx: QueryCtx, kind: string, id: string, byUid = false) {
    const row = byUid ? await ctx.db.query('mcp_issuer').withIndex('by_uid', q =>
        q.eq('kind', kind).eq('uid', id)).order('desc').first() : await byKey(ctx, kind, id);
    return row && row.expires > Date.now() && row.fence === await fence(ctx) && await allowed(ctx, row) ? row : null;
}
export const findIssuer = internalQuery({ args: { ...key, byUid: v.boolean() }, handler: async (ctx, a) => {
    const row = await issuerRow(ctx, a.kind, a.id, a.byUid);
    return row && { payload: row.payload, consumed: row.consumed };
} });
export const saveIssuer = internalMutation({ args: { record: v.object(issuerFields),
    expectedPayload: v.optional(v.union(v.null(), v.string())) }, handler: async (ctx, { record, expectedPayload }) => {
    if (bytes(record.payload) > 512 * 1024) fail('too_long');
    if (!await allowed(ctx, record)) fail('denied');
    const previous = await byKey(ctx, record.kind, record.id);
    const current = await fence(ctx);
    if (expectedPayload !== undefined) {
        const valid = previous && previous.expires > Date.now() && previous.fence === current;
        if ((valid ? previous.payload : null) !== expectedPayload ||
            (valid && (previous.binding !== record.binding || previous.owner !== record.owner))) return false;
    }
    const data = { ...record, fence: current, consumed: previous?.consumed ?? null };
    if (previous) await ctx.db.replace(previous._id, data);
    else await ctx.db.insert('mcp_issuer', data);
    return true;
} });
export const consumeIssuer = internalMutation({ args: key, handler: async (ctx, a) => {
    const row = await issuerRow(ctx, a.kind, a.id);
    if (!row || row.consumed !== null) fail('conflict');
    await ctx.db.patch(row._id, { consumed: Math.floor(Date.now() / 1000) });
} });
export const removeIssuer = internalMutation({ args: { ...key, expectedPayload: v.optional(v.string()) }, handler: async (ctx, a) => {
    const row = await byKey(ctx, a.kind, a.id);
    if (row && (a.expectedPayload === undefined || a.expectedPayload === row.payload)) await ctx.db.delete(row._id);
} });
export const invalidate = internalMutation({ args: { binding }, handler: async (ctx, a) => {
    const grant = await boundGrant(ctx, a.binding);
    if (grant) await revokeGrant(ctx, grant);
    else await invalidateBinding(ctx, a.binding);
} });
export const purgeIssuer = internalMutation({ args: { binding }, handler: async (ctx, a) => {
    if (!await blocked(ctx, a.binding)) return;
    const rows = await ctx.db.query('mcp_issuer').withIndex('by_binding', q => q.eq('binding', a.binding)).take(8);
    for (const row of rows) await ctx.db.delete(row._id);
    if (rows.length === 8) await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('inboxIssuer:purgeIssuer'), a);
} });
export const renewMuse = internalMutation({ args: { binding, owner: v.string(), expires: v.number(), key: v.string(), payload: v.string() },
    handler: async (ctx, { binding, owner, expires, key, payload }) => {
        const grant = await boundGrant(ctx, binding);
        const token = await issuerRow(ctx, 'Grant', key);
        if (!binding.startsWith('muse:') || expires <= Date.now() || bytes(payload) > 512 * 1024 ||
            !grant || grant.owner !== owner || !['testing','active'].includes(grant.status) ||
            !token || token.binding !== binding || token.owner !== owner) fail('denied');
        const signal = await issuerRow(ctx, 'MuseSignal', grant.id);
        await ctx.db.patch(grant._id, { expires });
        await ctx.db.patch(token._id, { payload, expires });
        if (signal) await ctx.db.patch(signal._id, { expires });
    },
});
