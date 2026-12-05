import { v } from 'convex/values';
import { internal } from './_generated/api';
import { internalAction, internalQuery, internalMutation, type QueryCtx, type MutationCtx } from './_generated/server';
import type { Id } from './_generated/dataModel';

const records = v.record(v.string(), v.union(v.string(), v.null()));
function rows(ctx: QueryCtx | MutationCtx, key: string) {
    return ctx.db.query('workspace_template_records').withIndex('by_key_part', q => q.eq('key', key)).collect();
}
async function lookup(ctx: QueryCtx | MutationCtx, key: string) {
    const parts = await rows(ctx, key);
    return parts.length ? parts.map(part => part.value).join('') : null;
}
export const read = internalQuery({ args: { keys: v.array(v.string()) }, handler: (ctx, { keys }) =>
    Promise.all(keys.map(key => lookup(ctx, key))) });
export const commit = internalMutation({
    args: { checks: v.optional(records), set: v.optional(records), increment: v.optional(v.array(v.string())) },
    handler: async (ctx, { checks, set, increment }) => {
        for (const [key, expected] of Object.entries(checks ?? {}))
            if (await lookup(ctx, key) !== expected) return false;
        const writes = { ...set };
        for (const key of increment ?? []) writes[key] = String(Number(await lookup(ctx, key) ?? 0) + 1);
        for (const [key, value] of Object.entries(writes)) {
            for (const row of await rows(ctx, key)) await ctx.db.delete(row._id);
            if (value === null) continue;
            // Leave space below the document byte limit even for non-ASCII prompt text.
            let offset = 0, part = 0;
            do {
                let end = Math.min(value.length, offset + 200_000);
                if (end < value.length && /[\uD800-\uDBFF]/.test(value[end - 1]!)) end--;
                await ctx.db.insert('workspace_template_records', { key, part: part++, value: value.slice(offset, end) });
                offset = end;
            } while (offset < value.length);
        }
        return true;
    },
});
export const workspaceIsLive = internalQuery({
    args: { workspaceId: v.id('workspaces') }, handler: async (ctx, { workspaceId }) => {
        const source = await ctx.db.get(workspaceId);
        return !!source && !source.deleted;
    },
});
export const addMedia = internalMutation({
    args: { storageId: v.id('_storage') }, handler: (ctx, input) => ctx.db.insert('workspace_template_media', input),
});
export const findMedia = internalQuery({
    args: { id: v.id('workspace_template_media') }, handler: (ctx, { id }) => ctx.db.get(id),
});
export const putMedia = internalAction({
    args: { bytes: v.bytes(), mimeType: v.string() },
    handler: async (ctx, { bytes, mimeType }): Promise<Id<'workspace_template_media'>> => {
        const storageId = await ctx.storage.store(new Blob([bytes], { type: mimeType }));
        try { return await ctx.runMutation(internal.workspaceTemplates.addMedia, { storageId }); }
        catch (error) { await ctx.storage.delete(storageId); throw error; }
    },
});
export const readMedia = internalAction({
    args: { id: v.id('workspace_template_media') },
    handler: async (ctx, { id }): Promise<ArrayBuffer> => {
        const row = await ctx.runQuery(internal.workspaceTemplates.findMedia, { id });
        const blob = row && await ctx.storage.get(row.storageId);
        if (!blob) throw new Error('Template image missing');
        return blob.arrayBuffer();
    },
});
export const removeMedia = internalMutation({
    args: { id: v.id('workspace_template_media') }, handler: async (ctx, { id }) => {
        const row = await ctx.db.get(id);
        if (row) { await ctx.storage.delete(row.storageId); await ctx.db.delete(id); }
    },
});
