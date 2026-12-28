import type { InboxStore, Grant } from '~~/server/mcp/store';
import { convexInternalApi } from '../../utils/convex-api';
import { getConvexClient } from '../utils/convex-client';

const { inbox, inboxIssuer: issuer, inboxMaintenance: maintenance } = convexInternalApi;
const known = new Set(['denied', 'missing', 'expired', 'invalid', 'conflict', 'waiting', 'too_long']);

async function execute(method: 'query' | 'mutation', reference: any, args: Record<string, unknown>) {
    try {
        const client = getConvexClient();
        const result = method === 'query' ? await client.query(reference, args) : await client.mutation(reference, args);
        return result ?? undefined;
    } catch (error) {
        // Never forward transport details, arguments or Convex traces to MCP.
        const code = (error as { data?: { inbox?: string } })?.data?.inbox;
        throw Error(code && known.has(code) ? code : 'unavailable');
    }
}
const query = (reference: any, args: Record<string, unknown>) => execute('query', reference, args);
const mutate = (reference: any, args: Record<string, unknown>) => execute('mutation', reference, args);

export function createConvexInboxStore(): Required<InboxStore> {
    return {
        version: 1,
        async list(actor) {
            const grants: Grant[] = [];
            let cursor: string | null = null;
            do {
                const batch = await query(inbox.list, { ...actor, cursor });
                grants.push(...batch.grants);
                cursor = batch.next;
            } while (cursor);
            return grants;
        },
        get: id => query(inbox.get, { id }),
        bound: binding => query(inbox.bound, { binding }),
        invite: (actor, name, digest, generation) => mutate(inbox.invite, { ...actor, name, digest, generation }),
        pair: (actor, digest, binding, challenge, generation) => mutate(inbox.pair, { ...actor, digest, binding, challenge, generation }),
        confirm: (id, challenge) => mutate(inbox.confirm, { id, challenge }),
        reserveRoutine: id => mutate(inbox.reserveRoutine, { id }),
        routine: id => mutate(inbox.routine, { id }),
        cancelSetup: (id, hasVaultRoutine = false) => mutate(inbox.cancelSetup, { id, hasVaultRoutine }),
        revoke: id => mutate(inbox.revoke, { id }),
        erase: id => mutate(inbox.erase, { id }),
        send: (id, client, text) => mutate(inbox.send, { id, client, text }),
        status: (id, client) => query(inbox.status, { id, client }),
        stop: (id, request) => mutate(inbox.stop, { id, request }),
        page: (id, after, before) => query(inbox.page, { id, after, before }),
        read: (id, queuedOnly = false) => mutate(inbox.read, { id, mode: queuedOnly ? 'queued' : 'normal' }),
        replyOnce: (id, request, text) => mutate(inbox.replyOnce, { id, request, text }),
        reply: async (id, request, text) => (await mutate(inbox.replyOnce, { id, request, text })).receipt,
        claim: () => mutate(inbox.claim, {}),
        pending: alert => query(inbox.pending, { ...alert }),
        finish: (alert, outcome) => mutate(inbox.finish, { ...alert, outcome }),
        queuedMuse: id => query(inbox.queuedMuse, { id }),
        museSignal: (id, backup = false) => query(inbox.museSignal, { id, backup }),
        claimMuse: id => mutate(inbox.read, { id, mode: 'automatic' }),
        museRecovery: id => query(inbox.museRecovery, { id }),
        retryMuse: (id, request) => mutate(inbox.retryMuse, { id, request }),
        renewMuse: (binding, owner, expires, key, payload) => mutate(issuer.renewMuse, { binding, owner, expires, key, payload }),
        saveIssuer: async record => { await mutate(issuer.saveIssuer, { record }); },
        compareIssuer: (expectedPayload, record) => mutate(issuer.saveIssuer, { record, expectedPayload }),
        findIssuer: (kind, id, byUid = false) => query(issuer.findIssuer, { kind, id, byUid }),
        removeIssuer: (kind, id, expectedPayload) => mutate(issuer.removeIssuer, { kind, id, expectedPayload }),
        consumeIssuer: (kind, id) => mutate(issuer.consumeIssuer, { kind, id }),
        invalidate: binding => mutate(issuer.invalidate, { binding }),
        maintain: (generation, cutoff) => mutate(maintenance.maintain, { generation, cutoff }),
        cleaned: id => mutate(maintenance.cleaned, { id }),
        restore: () => mutate(maintenance.restore, {}),
        async agentTools<T>(id: string, request: string | null, update: (grants: string, calls: string) =>
            { value: T; grants?: string; calls?: string }) {
            for (let attempt = 0; attempt < 8; attempt++) {
                const snapshot = await query(inbox.readTools, { id, request });
                const { value, calls, grants } = update(snapshot.grants, snapshot.calls);
                if (calls === undefined && grants === undefined) return value;
                if (await mutate(inbox.writeTools, { id, request, sequence: snapshot.sequence, calls, grants })) return value;
            }
            throw Error('conflict');
        },
    };
}
