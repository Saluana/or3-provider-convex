import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { H3Event } from 'h3';
import { ConvexSyncGatewayAdapter } from '../../sync/convex-sync-gateway-adapter';

const runtimeConfig = vi.hoisted(() => ({
    sync: {
        convexAdminKey: '',
    },
}));
vi.mock('#imports', () => ({
    useRuntimeConfig: () => runtimeConfig,
}));

vi.mock('convex/server', () => ({
    anyApi: {
        sync: {
            pull: 'sync.pull',
            pullChecked: 'sync.pullChecked',
            getHistoryIncarnation: 'sync.getHistoryIncarnation',
            watchChanges: 'sync.watchChanges',
            queryCanonicalStorage: 'sync.queryCanonicalStorage',
            snapshot: 'sync.snapshot',
            push: 'sync.push',
            updateDeviceCursor: 'sync.updateDeviceCursor',
            gcTombstones: 'sync.gcTombstones',
            gcChangeLog: 'sync.gcChangeLog',
        },
    },
}));

const resolveProviderTokenMock = vi.hoisted(() => vi.fn());
vi.mock('~~/server/auth/token-broker/resolve', () => ({
    resolveProviderToken: (...args: unknown[]) => resolveProviderTokenMock(...args),
}));
const resolveSessionContextMock = vi.hoisted(() => vi.fn());
vi.mock('~~/server/auth/session', () => ({
    resolveSessionContext: (...args: unknown[]) => resolveSessionContextMock(...args),
}));

const emitWebhookSystemHookMock = vi.hoisted(() => vi.fn().mockResolvedValue(undefined));
vi.mock('~~/server/utils/webhooks/runtime', () => ({
    emitWebhookSystemHook: (...args: unknown[]) => emitWebhookSystemHookMock(...args),
}));

vi.mock('../../utils/convex-client', () => ({ getConvexClient: () => ({ mutation: (...args: unknown[]) => mutationMock(...args) }) }));

const queryMock = vi.hoisted(() => vi.fn());
const mutationMock = vi.hoisted(() => vi.fn());
const getConvexAdminGatewayClientMock = vi.hoisted(() => vi.fn(() => ({
    query: (...args: unknown[]) => queryMock(...args),
    mutation: (...args: unknown[]) => mutationMock(...args),
})));
vi.mock('../../utils/convex-gateway', () => ({
    getConvexGatewayClient: () => ({
        query: (...args: unknown[]) => queryMock(...args),
        mutation: (...args: unknown[]) => mutationMock(...args),
    }),
    getConvexAdminGatewayClient: (
        event: unknown,
        adminKey: string,
        identity: unknown
    ) => (getConvexAdminGatewayClientMock as any)(event, adminKey, identity),
    buildGatewayAdminIdentity: (provider: string, providerUserId: string) => ({
        provider,
        providerUserId,
    }),
}));

function makeEvent(): H3Event {
    return { context: {}, node: { req: { headers: {} } } } as unknown as H3Event;
}

function createTransientTransportError(message: string = 'fetch failed'): Error {
    const error = new Error(message) as Error & {
        cause?: {
            code?: string;
            name?: string;
            message?: string;
        };
    };
    error.cause = {
        code: 'UND_ERR_CONNECT_TIMEOUT',
        name: 'ConnectTimeoutError',
        message: 'Connect Timeout Error',
    };
    return error;
}

describe('ConvexSyncGatewayAdapter', () => {
    beforeEach(() => {
        resolveProviderTokenMock.mockReset().mockResolvedValue('provider-jwt');
        resolveSessionContextMock.mockReset().mockResolvedValue({ authenticated: false });
        emitWebhookSystemHookMock.mockClear();
        getConvexAdminGatewayClientMock.mockClear();
        runtimeConfig.sync.convexAdminKey = '';
        queryMock.mockReset();
        mutationMock.mockReset();
    });

    it('requires token for operational methods and returns 401 when missing', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        resolveProviderTokenMock.mockResolvedValue(null);

        await expect(
            adapter.pull(makeEvent(), { scope: { workspaceId: 'ws-1' }, cursor: 0, limit: 10 })
        ).rejects.toMatchObject({ statusCode: 401 });

        await expect(
            adapter.push(makeEvent(), { scope: { workspaceId: 'ws-1' }, ops: [] })
        ).rejects.toMatchObject({ statusCode: 401 });

        await expect(
            adapter.updateCursor(makeEvent(), { scope: { workspaceId: 'ws-1' }, deviceId: 'd1', version: 1 })
        ).rejects.toMatchObject({ statusCode: 401 });

        expect(resolveProviderTokenMock).toHaveBeenCalledTimes(3);
    });

    it('falls back to admin gateway client when provider token is unavailable', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        resolveProviderTokenMock.mockResolvedValue(null);
        runtimeConfig.sync.convexAdminKey = 'admin-key';
        resolveSessionContextMock.mockResolvedValue({
            authenticated: true,
            provider: 'basic-auth',
            providerUserId: 'user-1',
        });
        mutationMock.mockResolvedValue({ changes: [], nextCursor: 0, hasMore: false });

        await adapter.pull(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            cursor: 0,
            limit: 10,
        });

        expect(getConvexAdminGatewayClientMock).toHaveBeenCalledWith(
            expect.any(Object),
            'admin-key',
            { provider: 'basic-auth', providerUserId: 'user-1' }
        );
    });

    it('maps pull response and converts op strings to put|delete', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        mutationMock.mockResolvedValue({
            changes: [
                {
                    serverVersion: 1,
                    tableName: 'messages',
                    pk: 'm1',
                    op: 'put',
                    payload: { id: 'm1' },
                    stamp: { clock: 1, hlc: '1:0:d', deviceId: 'd', opId: 'o1' },
                },
                {
                    serverVersion: 2,
                    tableName: 'messages',
                    pk: 'm2',
                    op: 'delete',
                    payload: undefined,
                    stamp: { clock: 2, hlc: '2:0:d', deviceId: 'd', opId: 'o2' },
                },
            ],
            nextCursor: 2,
            hasMore: false,
            oldestRetainedVersion: 1,
            requiresSnapshot: false,
        });

        const result = await adapter.pull(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            cursor: 0,
            limit: 10,
        });

        expect(result).toEqual({
            changes: [
                expect.objectContaining({ op: 'put' }),
                expect.objectContaining({ op: 'delete' }),
            ],
            nextCursor: 2,
            hasMore: false,
            oldestRetainedVersion: 1,
            requiresSnapshot: false,
        });

        expect(mutationMock).toHaveBeenCalledWith('sync.pullChecked', {
            workspace_item_capability: undefined,
            history_incarnation: undefined,
            history_incarnation_capability: 'incarnation-v1',
            unavailable_record_capability: 'unavailable-v1',
            workspace_id: 'ws-1',
            cursor: 0,
            limit: 10,
            tables: undefined,
        });
    });

    it('maps bounded snapshot pages through the Convex mutation', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        mutationMock.mockResolvedValue({
            workspaceId: 'ws-1',
            snapshotId: 'snapshot-1',
            highWatermark: 7,
            items: [
                {
                    kind: 'tombstone',
                    tableName: 'projects',
                    pk: 'project-1',
                    revision: { clock: 3, hlc: '7:0:dev', opId: 'op-7' },
                    serverDeletedAt: 1007,
                },
            ],
            nextPageToken: null,
        });

        await expect(adapter.snapshot(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            pageSize: 50,
            tables: ['projects'],
        })).resolves.toMatchObject({
            snapshotId: 'snapshot-1',
            highWatermark: 7,
            nextPageToken: null,
        });

        expect(mutationMock).toHaveBeenCalledWith('sync.snapshot', {
            workspace_item_capability: undefined,
            history_incarnation: undefined,
            history_incarnation_capability: 'incarnation-v1',
            unavailable_record_capability: 'unavailable-v1',
            workspace_id: 'ws-1',
            page_size: 50,
            page_token: undefined,
            tables: ['projects'],
        });
    });

    it('maps an unavailable snapshot to 410 without retrying or hiding the backend code', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        const data = { code: 'OR3_SYNC_SNAPSHOT_UNAVAILABLE', statusCode: 410 };
        mutationMock.mockRejectedValueOnce(Object.assign(new Error('snapshot unavailable'), { data }));
        await expect(adapter.snapshot(makeEvent(), {
            scope: { workspaceId: 'ws-1' }, historyIncarnation: 'fixture-history', pageSize: 1, pageToken: 'saved',
        })).rejects.toMatchObject({ statusCode: 410, statusMessage: data.code, data });
        expect(mutationMock).toHaveBeenCalledTimes(1);
    });

    it('maps bounded canonical storage pages through the Convex query', async () => {
        queryMock.mockResolvedValue({
            items: [{ kind: 'metadata', hash: 'abc', sizeBytes: 12, updatedAt: 1 }],
            hasMore: false,
        });
        const adapter = new ConvexSyncGatewayAdapter();

        await expect(adapter.queryCanonicalStorage(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            kind: 'live_metadata',
            limit: 25,
            hash: 'sha256:abc',
            now: 123,
        })).resolves.toEqual({
            items: [{ kind: 'metadata', hash: 'abc', sizeBytes: 12, updatedAt: 1 }],
            hasMore: false,
        });
        expect(queryMock).toHaveBeenCalledWith('sync.queryCanonicalStorage', {
            workspace_id: 'ws-1',
            kind: 'live_metadata',
            page_size: 25,
            cursor: undefined,
            hash: 'sha256:abc',
            now: 123,
        });
    });

    it('maps push/updateCursor and verified retention methods to Convex API', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        mutationMock.mockResolvedValue({ results: [], serverVersion: 5 });

        await adapter.push(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            ops: [
                {
                    id: 'p1',
                    tableName: 'messages',
                    operation: 'put',
                    pk: 'm1',
                    payload: { id: 'm1' },
                    stamp: { opId: 'op-1', deviceId: 'd1', hlc: '1:0:d1', clock: 1 },
                    createdAt: Date.now(),
                    attempts: 0,
                    status: 'pending',
                },
            ],
        });

        expect(mutationMock).toHaveBeenCalledWith('sync.push', expect.objectContaining({
            workspace_id: 'ws-1',
            ops: [
                expect.objectContaining({
                    op_id: 'op-1',
                    table_name: 'messages',
                    operation: 'put',
                }),
            ],
        }));

        await adapter.updateCursor(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            deviceId: 'dev-1',
            version: 123,
        });
        expect(mutationMock).toHaveBeenCalledWith('sync.updateDeviceCursor', {
            workspace_id: 'ws-1',
            device_id: 'dev-1',
            last_seen_version: 123,
            history_incarnation: undefined,
            history_incarnation_capability: 'incarnation-v1',
            unavailable_record_capability: 'unavailable-v1',
        });

        runtimeConfig.sync.convexAdminKey = 'admin-key';
        resolveSessionContextMock.mockResolvedValue({
            authenticated: true,
            provider: 'clerk',
            providerUserId: 'subject-1',
        });

        await adapter.gcTombstones(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            retentionSeconds: 3600,
        });

        await adapter.gcChangeLog(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            retentionSeconds: 3600,
        });
        expect(mutationMock).toHaveBeenCalledWith('sync.gcTombstones', {
            workspace_id: 'ws-1',
            retention_seconds: 3600,
            cursor: 0,
        });
        expect(mutationMock).toHaveBeenCalledWith('sync.gcChangeLog', {
            workspace_id: 'ws-1',
            retention_seconds: 3600,
            cursor: 0,
        });
        expect(resolveProviderTokenMock).toHaveBeenCalledTimes(2);
    });

    it('calls resolveProviderToken for each method with provider/template', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        mutationMock.mockResolvedValueOnce({
            changes: [], nextCursor: 0, hasMore: false, oldestRetainedVersion: 0, requiresSnapshot: false,
        });
        mutationMock.mockResolvedValue({ results: [], serverVersion: 0 });

        await adapter.pull(makeEvent(), { scope: { workspaceId: 'ws-1' }, cursor: 0, limit: 10 });
        await adapter.push(makeEvent(), { scope: { workspaceId: 'ws-1' }, ops: [] });
        await adapter.updateCursor(makeEvent(), { scope: { workspaceId: 'ws-1' }, deviceId: 'd1', version: 1 });

        for (const call of resolveProviderTokenMock.mock.calls) {
            expect(call[1]).toEqual({ providerId: 'convex', template: 'convex' });
        }
        expect(resolveProviderTokenMock).toHaveBeenCalledTimes(3);
    });

    // The disposable backend harness supplies a mode-0600 connection file.
    // Keep the existing host-auth stub, but route both shipped reader codecs
    // over real HTTP to the deployed, schema-checked Convex functions.
    it.runIf(Boolean(process.env.OR3_CONVEX_QUALIFICATION_FILE))('qualifies direct and gateway readers against the deployed backend', async () => {
        const { readFileSync } = await import('node:fs');
        const { ConvexHttpClient } = await import('convex/browser');
        const { createConvexSyncProvider } = await import('../../../app/sync/convex-sync-provider');
        const { SnapshotResponseSchema, PullResponseSchema, PushResultSchema, compareSyncTuple, TABLE_PAYLOAD_SCHEMAS } = await import('~~/shared/sync/schemas');
        const fixture = JSON.parse(readFileSync(process.env.OR3_CONVEX_QUALIFICATION_FILE!, 'utf8'));
        const client = new ConvexHttpClient(fixture.url, { logger: false });
        (client as any).setAdminAuth(fixture.adminKey, { subject: fixture.workspace + 'a', issuer: 'https://clerk.example.test', tokenIdentifier: 'qualification' });
        const forwardQuery = (reference: string, args: any) => client.query(reference.replace('sync.', 'sync:') as any, args);
        const forwardMutation = (reference: string, args: any) => client.mutation(reference.replace('sync.', 'sync:') as any, args);
        queryMock.mockImplementation(forwardQuery);
        mutationMock.mockImplementation(forwardMutation);
        resolveSessionContextMock.mockResolvedValue({ authenticated: true, provider: 'clerk', providerUserId: fixture.workspace + 'a' });
        const gateway = new ConvexSyncGatewayAdapter();
        const direct = createConvexSyncProvider({ query: forwardQuery, mutation: forwardMutation } as any);
        const scope = { workspaceId: fixture.workspace };
        const historyIncarnation = await gateway.getHistoryIncarnation(makeEvent(), scope);
        const outputs = [];
        for (const reader of [direct, { pull: (input: any) => gateway.pull(makeEvent(), input), snapshot: (input: any) => gateway.snapshot(makeEvent(), input) }]) {
            const pulled = PullResponseSchema.parse(await reader.pull({ scope, historyIncarnation, cursor: 5, limit: 300 }));
            expect(pulled.changes).toHaveLength(5);
            const tuples: string[][] = []; let pageToken: string | undefined;
            for (let page = 0; page < 20; page++) {
                const response = SnapshotResponseSchema.parse(await reader.snapshot!({ scope, historyIncarnation, tables: ['kv'], pageSize: 1, pageToken }));
                for (const item of response.items) { if (item.kind === 'row') TABLE_PAYLOAD_SCHEMAS.kv!.parse(item.payload); tuples.push([item.tableName, item.pk, item.kind]); }
                if (!response.nextPageToken) break;
                expect(response.nextPageToken.length).toBeLessThanOrEqual(65536);
                pageToken = response.nextPageToken;
            }
            expect(tuples).toHaveLength(7);
            expect(tuples).toEqual([...tuples].sort(compareSyncTuple));
            outputs.push({ pulled, tuples });
        }
        expect(outputs[0]).toEqual(outputs[1]);
        // Direct and gateway transports must distinguish permanent expiry from an outage.
        const recipe = { scope, historyIncarnation, tables: ['kv'], pageSize: 1 };
        const parked = await direct.snapshot!(recipe);
        expect(parked.nextPageToken).toBeTruthy();
        const continuation = { ...recipe, pageToken: parked.nextPageToken! };
        const reopenedClient = new ConvexHttpClient(fixture.url, { logger: false });
        (reopenedClient as any).setAdminAuth(fixture.adminKey, {
            subject: fixture.workspace + 'a', issuer: 'https://clerk.example.test', tokenIdentifier: 'qualification-reopened',
        });
        const reopened = createConvexSyncProvider({ mutation: (reference: string, args: any) =>
            reopenedClient.mutation(reference.replace('sync.', 'sync:') as any, args),
        } as any);
        const resumed = await reopened.snapshot!(continuation);
        expect(resumed).toMatchObject({ snapshotId: parked.snapshotId, highWatermark: parked.highWatermark });
        expect(await gateway.snapshot(makeEvent(), continuation)).toEqual(resumed);
        await client.mutation('syncProbe:patch' as any, { id: parked.snapshotId, value: { expires_at: 0 } });
        const unavailable = { code: 'OR3_SYNC_SNAPSHOT_UNAVAILABLE', statusCode: 410 };
        await expect(reopened.snapshot!(continuation)).rejects.toMatchObject({ data: unavailable });
        await expect(gateway.snapshot(makeEvent(), continuation)).rejects.toMatchObject({ statusCode: 410, data: unavailable });

        const original = await client.query('syncProbe:read' as any, { workspace: fixture.workspace });
        await client.mutation('syncProbe:patch' as any, { id: original.change_log[0]._id, value: { op_id: 'invalid-legacy' } });
        const directPage = await direct.pull({ scope, historyIncarnation, cursor: 5, limit: 300 });
        const gatewayPage = await gateway.pull(makeEvent(), { scope, historyIncarnation, cursor: 5, limit: 300 });
        expect(directPage.unavailable).toHaveLength(1);
        expect(gatewayPage).toEqual(directPage);
        // Actual HTTP codecs must negotiate and preserve mixed push holds.
        const source = original.kv.find((row: any) => row.id === 'a');
        await client.mutation('syncProbe:patch' as any, { id: source._id, value: { value: 'x'.repeat(300 * 1024) } });
        const intent = (pk: string, clock: number) => ({ id: crypto.randomUUID(), status: 'pending', attempts: 0,
            tableName: 'kv', pk, operation: 'put', payload: { id: pk, name: 'intent', deleted: false, clock, created_at: 1, updated_at: 1 },
            stamp: { clock, hlc: `${clock}:0:dev`, deviceId: 'device', opId: crypto.randomUUID() } });
        const oldIntent = intent('a', 1), healthy = intent('http-healthy', 7);
        const batch = { scope, historyIncarnation, ops: [oldIntent, healthy] } as any;
        await expect(gateway.push(makeEvent(), batch)).rejects.toMatchObject({ statusCode: 426,
            data: { code: 'OR3_SYNC_UPDATE_REQUIRED', requiredCapability: 'stored-record-v1' } });
        const held = PushResultSchema.parse(await gateway.push(makeEvent(), { ...batch, storedRecordCapability: 'stored-record-v1' }));
        expect(held.results[0]).toMatchObject({ success: false, errorCode: 'STORED_RECORD_UNAVAILABLE', evidenceRef: expect.any(String) });
        expect(held.results[1]).toMatchObject({ success: true, applied: true });
        const directHeld = PushResultSchema.parse(await direct.push({ ...batch, ops: [oldIntent] }));
        expect(directHeld.results[0]).toEqual(held.results[0]);
        const next = crypto.randomUUID(), attempt = crypto.randomUUID();
        await client.mutation('syncHistory:beginReplacement' as any, { attempt_id: attempt, incarnation: next });
        while (!(await client.mutation('syncHistory:finishReplacement' as any, { attempt_id: attempt })).ready) { /* bounded provider pages */ }
        for (const transport of [direct, { pull: (input: any) => gateway.pull(makeEvent(), input), push: (input: any) => gateway.push(makeEvent(), input) }]) {
            expect(await transport.pull({ scope, historyIncarnation, cursor: 5, limit: 300 })).toMatchObject({ historyIncarnation: next, requiresSnapshot: true, changes: [], unavailable: [] });
            await expect(transport.push({ scope, historyIncarnation, ops: [] })).rejects.toMatchObject({ data: { code: 'OR3_SYNC_HISTORY_CHANGED', historyIncarnation: next } });
        }

    });

    it('preserves structured backend history failures at the adapter boundary', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        const actor = { userId: 'user-1', workspaceId: 'ws-1' };
        const admission = { version: 1 as const, kind: 'new-turn' as const, admissionId: 'admission-1', generationId: 'generation-1', workspaceId: 'ws-1', threadId: 'thread-1', messageId: 'assistant-1',
            thread: { id: 'thread-1', clock: 1, status: 'active', pinned: false, forked: false, deleted: false, created_at: 1, updated_at: 1 }, userMessage: { id: 'message-1', thread_id: 'thread-1', role: 'user', clock: 1, index: 0, order_key: 'a', deleted: false, created_at: 1, updated_at: 1 },
            assistantMessage: { id: 'assistant-1', thread_id: 'thread-1', role: 'assistant', clock: 1, index: 1, order_key: 'b', deleted: false, created_at: 1, updated_at: 1, data: { generation_id: 'generation-1' } } };
        mutationMock.mockRejectedValueOnce(Object.assign(new Error('rejected'), { data: { code: 'CONFLICT', message: 'rejected' } }));
        await expect(adapter.admitChatGeneration(actor, admission)).rejects.toMatchObject({ code: 'CONFLICT' });
    });

    it('emits admitted creates once and skips an existing thread', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        const actor = { userId: 'user-1', workspaceId: 'ws-1' };
        const admission = { version: 1 as const, kind: 'new-turn' as const, admissionId: 'admission-1', generationId: 'generation-1', workspaceId: 'ws-1', threadId: 'thread-1', messageId: 'assistant-1',
            thread: { id: 'thread-1', clock: 1, title: 'Chat', status: 'active', pinned: false, forked: false, deleted: false, created_at: 1, updated_at: 1 },
            userMessage: { id: 'message-1', thread_id: 'thread-1', role: 'user', clock: 1, index: 0, order_key: 'a', deleted: false, created_at: 1, updated_at: 1 },
            assistantMessage: { id: 'assistant-1', thread_id: 'thread-1', role: 'assistant', clock: 1, index: 1, order_key: 'b', deleted: false, created_at: 1, updated_at: 1, data: { generation_id: 'generation-1' } },
        };
        const rows = [
            { tableName: 'threads', payload: admission.thread, wasExisting: false, applied: true },
            { tableName: 'messages', payload: admission.userMessage, wasExisting: false, applied: true },
        ];
        mutationMock.mockResolvedValueOnce({ status: 'admitted', replayed: false, serverVersion: 3, hookRows: rows })
            .mockResolvedValueOnce({ status: 'admitted', replayed: true, serverVersion: 3 })
            .mockResolvedValueOnce({ status: 'admitted', replayed: false, serverVersion: 6, hookRows: [{ ...rows[0], wasExisting: true }] });
        await adapter.admitChatGeneration(actor, admission);
        expect(emitWebhookSystemHookMock.mock.calls.map((call) => call[0])).toEqual(['db.threads.create:action:after', 'db.messages.create:action:after']);
        expect(emitWebhookSystemHookMock).toHaveBeenCalledWith('db.messages.create:action:after', expect.objectContaining({ id: 'message-1', workspace_id: 'ws-1', user_id: 'user-1' }));
        emitWebhookSystemHookMock.mockClear();
        await adapter.admitChatGeneration(actor, admission);
        expect(emitWebhookSystemHookMock).not.toHaveBeenCalled();
        await adapter.admitChatGeneration(actor, admission);
        expect(emitWebhookSystemHookMock.mock.calls.map((call) => call[0])).not.toContain('db.threads.create:action:after');
        mutationMock.mockResolvedValueOnce({ status: 'admitted', replayed: false, serverVersion: 9, hookRows: rows });
        const errorLog = vi.spyOn(console, 'error').mockImplementation(() => {});
        emitWebhookSystemHookMock.mockRejectedValueOnce(new Error('hook failed'));
        try {
            await expect(adapter.admitChatGeneration(actor, admission)).resolves.toMatchObject({ status: 'admitted' });
            expect(emitWebhookSystemHookMock).toHaveBeenLastCalledWith('db.messages.create:action:after', expect.objectContaining({ id: 'message-1' }));
        } finally { errorLog.mockRestore(); }
    });

    it('emits webhook runtime hooks for successful push operations', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        resolveSessionContextMock.mockResolvedValue({
            authenticated: true,
            user: { id: 'user-1' },
        });
        mutationMock.mockResolvedValue({
            results: [
                {
                    opId: 'op-1',
                    success: true,
                    serverVersion: 7,
                    tableName: 'threads',
                    operation: 'put',
                    payload: {
                        id: 'thread-1',
                        title: 'Renamed',
                    },
                    wasExisting: false,
                    applied: true,
                },
            ],
            serverVersion: 7,
        });

        await adapter.push(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            ops: [
                {
                    id: 'pending-1',
                    tableName: 'threads',
                    operation: 'put',
                    pk: 'thread-1',
                    payload: { id: 'thread-1', title: 'Renamed' },
                    stamp: {
                        opId: 'op-1',
                        deviceId: 'device-1',
                        hlc: '1:0:device-1',
                        clock: 2,
                    },
                    createdAt: Date.now(),
                    attempts: 0,
                    status: 'pending',
                },
            ],
        });

        expect(emitWebhookSystemHookMock).toHaveBeenCalledWith(
            'db.threads.create:action:after',
            expect.objectContaining({
                id: 'thread-1',
                workspace_id: 'ws-1',
                user_id: 'user-1',
            })
        );
    });

    it('does not emit webhook hooks for idempotent replay', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        resolveSessionContextMock.mockResolvedValue({
            authenticated: true,
            user: { id: 'user-1' },
        });
        mutationMock.mockResolvedValue({
            results: [
                {
                    opId: 'op-1',
                    success: true,
                    serverVersion: 7,
                    tableName: 'threads',
                    operation: 'put',
                    payload: {
                        id: 'thread-1',
                        title: 'Renamed',
                    },
                    wasExisting: true,
                    applied: true,
                },
            ],
            serverVersion: 7,
        });

        await adapter.push(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            ops: [
                {
                    id: 'pending-1',
                    tableName: 'threads',
                    operation: 'put',
                    pk: 'thread-1',
                    payload: { id: 'thread-1', title: 'Renamed' },
                    stamp: {
                        opId: 'op-1',
                        deviceId: 'device-1',
                        hlc: '1:0:device-1',
                        clock: 2,
                    },
                    createdAt: Date.now(),
                    attempts: 0,
                    status: 'pending',
                },
            ],
        });

        expect(emitWebhookSystemHookMock).not.toHaveBeenCalled();
    });

    it('maps posts table pushes to document webhook hooks', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        resolveSessionContextMock.mockResolvedValue({
            authenticated: true,
            user: { id: 'user-1' },
        });
        mutationMock.mockResolvedValue({
            results: [
                {
                    opId: 'op-post-1',
                    success: true,
                    serverVersion: 9,
                    tableName: 'posts',
                    operation: 'put',
                    payload: {
                        id: 'doc-1',
                        title: 'Doc title',
                        post_type: 'document',
                    },
                    wasExisting: false,
                    applied: true,
                },
            ],
            serverVersion: 9,
        });

        await adapter.push(makeEvent(), {
            scope: { workspaceId: 'ws-1' },
            ops: [
                {
                    id: 'pending-post-1',
                    tableName: 'posts',
                    operation: 'put',
                    pk: 'doc-1',
                    payload: {
                        id: 'doc-1',
                        title: 'Doc title',
                        post_type: 'document',
                    },
                    stamp: {
                        opId: 'op-post-1',
                        deviceId: 'device-1',
                        hlc: '1:0:device-1',
                        clock: 1,
                    },
                    createdAt: Date.now(),
                    attempts: 0,
                    status: 'pending',
                },
            ],
        });

        expect(emitWebhookSystemHookMock).toHaveBeenCalledWith(
            'db.documents.create:action:after',
            expect.objectContaining({
                id: 'doc-1',
                workspace_id: 'ws-1',
                user_id: 'user-1',
            })
        );
    });

    it('retries transient transport errors before succeeding', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        mutationMock
            .mockRejectedValueOnce(createTransientTransportError())
            .mockResolvedValueOnce({
                changes: [],
                nextCursor: 0,
                hasMore: false,
                oldestRetainedVersion: 0,
                requiresSnapshot: false,
            });

        await expect(
            adapter.pull(makeEvent(), {
                scope: { workspaceId: 'ws-1' },
                cursor: 0,
                limit: 10,
            })
        ).resolves.toEqual({
            changes: [],
            nextCursor: 0,
            hasMore: false,
            oldestRetainedVersion: 0,
            requiresSnapshot: false,
        });

        expect(mutationMock).toHaveBeenCalledTimes(2);
    });

    it('returns an explicit update boundary for canonical workspace admission rejection', async () => {
        mutationMock.mockRejectedValue(new Error('[Convex] OR3_WORKSPACE_ITEM_UPDATE_REQUIRED: Update OR3 Chat'));
        const adapter = new ConvexSyncGatewayAdapter();
        await expect(adapter.pull(makeEvent(), { scope: { workspaceId: 'ws-1' }, cursor: 0, limit: 25, tables: ['posts'] })).rejects.toMatchObject({ statusCode: 426 });
        expect(mutationMock).toHaveBeenCalledTimes(1);
    });

    it('maps exhausted transient transport failures to 503', async () => {
        const adapter = new ConvexSyncGatewayAdapter();
        mutationMock.mockRejectedValue(createTransientTransportError());

        await expect(
            adapter.pull(makeEvent(), {
                scope: { workspaceId: 'ws-1' },
                cursor: 0,
                limit: 10,
            })
        ).rejects.toMatchObject({
            statusCode: 503,
            statusMessage: 'Sync backend unavailable',
        });

        expect(mutationMock).toHaveBeenCalledTimes(3);
    });
});
