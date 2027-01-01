import { v } from 'convex/values';
import { makeFunctionReference } from 'convex/server';
import { internalMutation, type MutationCtx } from './_generated/server';
import { readHistory } from './syncHistory';
import { advanceGeneration, authority, clearValue, eraseGrant, fence, getGrant, revokeGrant, view, type Turn } from './inboxData';

async function removeTurn(ctx: MutationCtx, row: Turn, remove: boolean) {
    await clearValue(ctx, row.agent, 'question', row.request);
    if (row.answer_size) await clearValue(ctx, row.agent, 'answer', row.request);
    if (row.has_calls) await clearValue(ctx, row.agent, 'calls', row.request);
    if (remove) return ctx.db.delete(row._id);
    // Keep only a tombstone to reject replay under the erased client ID.
    await ctx.db.patch(row._id, { size: 0, state: 'stopped', alert: 'none', due: undefined, read_at: undefined,
        has_calls: undefined, answer: undefined, answer_size: undefined, answered: undefined, receipt: undefined, stopped: undefined });
}
export const purgeHistory = internalMutation({ args: { id: v.string(), through: v.number(), remove: v.boolean(), after: v.number() },
    handler: async (ctx, a) => {
        const grant = await getGrant(ctx, a.id);
        if (grant && (a.remove || grant.cleared < a.through)) return;
        const batch = await ctx.db.query('mcp_turns').withIndex('by_history', q =>
            q.eq('agent', a.id).gt('position', a.after).lte('position', a.through)).take(2);
        for (const row of batch) await removeTurn(ctx, row, !grant);
        if (batch.length === 2) await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('inboxMaintenance:purgeHistory'),
            { ...a, after: batch[1]!.position });
    },
});

// Revocations can remove several MiB of tools. Keep one per transaction.
// No continuation across host generations: an old worker must never sweep
// grants created with a newer generation after a host restart.
export const maintain = internalMutation({ args: { generation: v.number(), cutoff: v.optional(v.number()) },
    handler: async (ctx, { generation, cutoff }) => {
        const grants = () => ctx.db.query('mcp_grants');
        await advanceGeneration(ctx, generation);
        const current = await fence(ctx);
        const expired = (status: 'confirm' | 'testing' | 'active') => grants().withIndex('by_status_expiry', q =>
            q.eq('status', status).lte('expires', Date.now())).first();
        const stale = await grants().withIndex('by_open_generation', q => q.eq('open', true).lt('generation', generation)).first()
            ?? await grants().withIndex('by_open_fence', q => q.eq('open', true).lt('fence', current)).first()
            ?? await grants().withIndex('by_open_fence', q => q.eq('open', true).gt('fence', current)).first()
            ?? await expired('confirm') ?? await expired('testing') ?? await expired('active');
        if (stale) await revokeGrant(ctx, stale);
        if (cutoff !== undefined) {
            for (const state of ['replied','stopped'] as const) {
                const turn = await ctx.db.query('mcp_turns').withIndex('by_retention', q =>
                    q.eq('state', state).lt('created', cutoff)).first();
                if (!turn) continue;
                const grant = await getGrant(ctx, turn.agent);
                if (grant && turn.position > grant.cleared) await ctx.db.patch(grant._id, { epoch: grant.epoch + 1 });
                await removeTurn(ctx, turn, true);
            }
        }
        const expiredRows = await ctx.db.query('mcp_issuer').withIndex('by_expiry', q => q.lte('expires', Date.now())).take(6);
        if (!expiredRows.length) {
            const before = await ctx.db.query('mcp_issuer').withIndex('by_fence', q => q.lt('fence', current)).take(6);
            expiredRows.push(...(before.length ? before :
                await ctx.db.query('mcp_issuer').withIndex('by_fence', q => q.gt('fence', current)).take(6)));
        }
        for (const row of expiredRows) await ctx.db.delete(row._id);
        const expiredBlocks = await ctx.db.query('mcp_invalidated').withIndex('by_expiry', q => q.lte('expires', Date.now())).take(32);
        for (const row of expiredBlocks) await ctx.db.delete(row._id);
        return (await grants().withIndex('by_cleanup', q => q.eq('status','revoked').gt('ready',0)).take(25)).map(view);
    },
});
export const cleaned = internalMutation({ args: { id: v.string() }, handler: async (ctx, a) => {
    const grant = await getGrant(ctx, a.id);
    if (!grant || await authority(ctx, grant)) return;
    await revokeGrant(ctx, grant);
    await ctx.db.patch(grant._id, { ready: 0 });
} });
export const restore = internalMutation({ args: {}, handler: async ctx => {
    const epoch = await ctx.db.query('mcp_epoch').unique();
    const reset = { nonce: crypto.randomUUID(), generation: 0, history: await readHistory(ctx) };
    if (epoch) await ctx.db.replace(epoch._id, reset);
    else await ctx.db.insert('mcp_epoch', reset);
} });

// Deleting an account or workspace can leave private history behind even
// when the MCP host is offline. Authorization is checked on each operation
// independently of the periodic physical cleanup.
export const checkGrant = internalMutation({ args: { id: v.string() }, handler: async (ctx, a) => {
    const grant = await getGrant(ctx, a.id);
    if (!grant || await authority(ctx, grant)) return;
    const revoked = await revokeGrant(ctx, grant);
    if (!await ctx.db.get(grant.workspace) || !await ctx.db.get(grant.owner)) await eraseGrant(ctx, revoked);
} });
export const sweep = internalMutation({ args: { cursor: v.union(v.null(),v.string()) }, handler: async (ctx, a) => {
    const batch = await ctx.db.query('mcp_grants').paginate({ cursor: a.cursor, numItems: 32 });
    for (const grant of batch.page) {
        if (grant.open ? !await authority(ctx, grant) : !await ctx.db.get(grant.workspace) || !await ctx.db.get(grant.owner))
            await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('inboxMaintenance:checkGrant'), { id: grant.id });
    }
    if (!batch.isDone) await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('inboxMaintenance:sweep'), { cursor: batch.continueCursor });
} });
