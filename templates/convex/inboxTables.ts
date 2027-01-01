/** Private host records. None of these tables participate in workspace sync. */
import { defineTable } from 'convex/server';
import { v } from 'convex/values';

const nullable = v.union(v.string(), v.null());
export const issuerFields = {
    kind: v.string(), id: v.string(), uid: nullable, binding: nullable, owner: nullable,
    payload: v.string(), expires: v.number(),
};

export const inboxTables = {
    mcp_epoch: defineTable({ nonce: v.optional(v.string()), history: v.string(), generation: v.number() }),
    mcp_grants: defineTable({
        id: v.string(), owner: v.id('users'), workspace: v.id('workspaces'), member: v.id('workspace_members'),
        workspace_epoch: v.optional(v.string()), fence: v.string(), generation: v.number(), name: v.string(),
        digest: v.optional(v.string()), binding: nullable, challenge: nullable, created: v.number(), expires: v.number(),
        ready: v.number(), sequence: v.number(), epoch: v.number(), cleared: v.number(), pending: v.optional(v.string()),
        status: v.union(v.literal('pending'), v.literal('confirm'), v.literal('testing'), v.literal('active'), v.literal('revoked')),
        open: v.boolean(),
    }).index('by_key', ['id']).index('by_binding', ['binding']).index('by_digest', ['digest'])
        .index('by_owner', ['owner', 'workspace', 'created'])
        .index('by_open_generation', ['open', 'generation']).index('by_open_fence', ['open', 'fence'])
        .index('by_status_expiry', ['status', 'expires']).index('by_cleanup', ['status', 'ready']),
    mcp_turns: defineTable({
        agent: v.string(), request: v.string(), client: v.string(), created: v.number(), position: v.number(),
        changed: v.number(), size: v.number(), read_at: v.optional(v.number()), stopped: v.optional(v.number()),
        state: v.union(v.literal('queued'), v.literal('fetched'), v.literal('stopped'), v.literal('replied')),
        answer: v.optional(v.string()), answer_size: v.optional(v.number()), answered: v.optional(v.number()), receipt: v.optional(v.string()),
        alert: v.union(v.literal('none'), v.literal('waiting'), v.literal('accepted'), v.literal('failed'), v.literal('uncertain')),
        due: v.optional(v.number()), attempt: v.number(), has_calls: v.optional(v.boolean()),
    }).index('by_request', ['agent','request']).index('by_client', ['agent','client'])
        .index('by_history', ['agent','position']).index('by_changes', ['agent','changed'])
        .index('by_due', ['alert','due']).index('by_retention', ['state','created']),
    // Questions and answers with files can exceed one document. All tool
    // calls for one request also form a single, potentially multi-document value.
    mcp_payloads: defineTable({
        agent: v.string(), kind: v.union(v.literal('question'), v.literal('answer'), v.literal('grants'), v.literal('calls')),
        request: v.string(), part: v.number(), text: v.string(),
    }).index('by_value', ['agent','kind','request','part']),
    mcp_issuer: defineTable({
        ...issuerFields, fence: v.string(), consumed: v.union(v.number(), v.null()),
    }).index('by_key', ['kind','id']).index('by_uid', ['kind','uid'])
        .index('by_binding', ['binding']).index('by_expiry', ['expires']).index('by_fence', ['fence']),
    // Fence late OAuth upserts while bounded cleanup drains the binding.
    mcp_invalidated: defineTable({ binding: v.string(), expires: v.number() })
        .index('by_binding', ['binding']).index('by_expiry', ['expires']),
};
