import { describe, expect, it, vi } from 'vitest';
import {
    requireCallerSubject,
    requireCallerUserId,
    requireInviteAcceptance,
    requireWorkspaceRole,
} from '../../../templates/convex/authz';

const templateRootUrl = new URL('../../../templates/convex/', import.meta.url);
const adminFunctions = await import(
    /* @vite-ignore */ new URL('admin.ts', templateRootUrl).href
);
const syncFunctions = await import(
    /* @vite-ignore */ new URL('sync.ts', templateRootUrl).href
);
const userFunctions = await import(
    /* @vite-ignore */ new URL('users.ts', templateRootUrl).href
);
const workspaceFunctions = await import(
    /* @vite-ignore */ new URL('workspaces.ts', templateRootUrl).href
);
const backgroundJobFunctions = await import(
    /* @vite-ignore */ new URL('backgroundJobs.ts', templateRootUrl).href
);
const notificationFunctions = await import(
    /* @vite-ignore */ new URL('notifications.ts', templateRootUrl).href
);
const rateLimitFunctions = await import(
    /* @vite-ignore */ new URL('rateLimits.ts', templateRootUrl).href
);
const webhookFunctions = await import(
    /* @vite-ignore */ new URL('webhooks.ts', templateRootUrl).href
);

type Role = 'owner' | 'editor' | 'viewer';

function uuidOp(label: string): string {
    let hex = '';
    for (const ch of label) hex += ch.charCodeAt(0).toString(16).padStart(2, '0');
    hex = hex.padEnd(32, '0').slice(0, 32);
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-a${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

type RegisteredFunction = {
    _handler: (ctx: any, args: any) => Promise<any>;
    isInternal?: boolean;
    isPublic?: boolean;
};

function registered(value: unknown): RegisteredFunction {
    const fn = value as RegisteredFunction;
    return { ...fn, _handler: (ctx, args) => fn._handler(ctx, { history_incarnation: 'fixture-history', history_incarnation_capability: 'incarnation-v1', unavailable_record_capability: 'unavailable-v1', ...args }) };
}

function makeCtx(options: {
    identity?: {
        subject: string;
        issuer?: string;
        email?: string;
        or3_server?: boolean;
    } | null;
    userId?: string;
    role?: Role;
    workspaceDeleted?: boolean;
}) {
    const userId = options.userId ?? 'user-1';
    const query = vi.fn((table: string) => ({
        withIndex: (_index: string, build: (q: { eq: () => unknown }) => unknown) => {
            const chain = {
                eq: vi.fn(() => chain),
            };
            build(chain);
            return {
                unique: async () => table === 'sync_history' ? { incarnation: 'fixture-history', phase: 'ready' } : null,
                first: vi.fn(async () => {
                    if (table === 'auth_accounts') {
                        return { _id: 'account-1', user_id: userId };
                    }
                    if (table === 'workspace_members' && options.role) {
                        return { _id: 'member-1', user_id: userId, role: options.role };
                    }
                    return null;
                }),
            };
        },
    }));

    return {
        auth: {
            getUserIdentity: vi.fn(async () => options.identity ?? null),
        },
        db: {
            query,
            get: vi.fn(async () => ({
                _id: 'workspace-1',
                deleted: options.workspaceDeleted === true,
            })),
        },
    } as any;
}

function makeDirectCtx(options: {
    identity?: {
        subject: string;
        issuer?: string;
        email?: string;
        or3_server?: boolean;
    } | null;
    userId?: string;
    role?: Role;
    invite?: {
        workspace_id: string;
        status: 'pending' | 'accepted' | 'revoked' | 'expired';
    };
}) {
    const userId = options.userId ?? 'user-1';
    const inserted: Array<{ table: string; value: Record<string, unknown> }> = [];
    const query = vi.fn((table: string) => ({
        withIndex: (_index: string, build: (q: { eq: () => unknown; gt: () => unknown }) => unknown) => {
            const chain = {
                eq: vi.fn(() => chain),
                gt: vi.fn(() => chain),
            };
            build(chain);
            return {
                unique: async () => table === 'sync_history' ? { incarnation: 'fixture-history', phase: 'ready' } : null,
                first: vi.fn(async () => {
                    if (table === 'auth_accounts') {
                        return { _id: 'account-1', user_id: userId };
                    }
                    if (table === 'workspace_members' && options.role) {
                        return { _id: 'member-1', user_id: userId, role: options.role };
                    }
                    return null;
                }),
                collect: vi.fn(async () => []),
                order: vi.fn(() => ({
                    first: vi.fn(async () => null),
                    take: vi.fn(async () => []),
                    [Symbol.asyncIterator]: async function* () {},
                })),
                take: vi.fn(async () => []),
                    [Symbol.asyncIterator]: async function* () {},
            };
        },
        order: vi.fn(() => ({
            first: vi.fn(async () => null),
            take: vi.fn(async () => []),
                    [Symbol.asyncIterator]: async function* () {},
        })),
        take: vi.fn(async () => []),
                    [Symbol.asyncIterator]: async function* () {},
    }));

    return {
        ctx: {
            auth: {
                getUserIdentity: vi.fn(async () => options.identity ?? null),
            },
            db: {
                query,
                get: vi.fn(async (id: string) => id === 'workspace-1'
                    ? { _id: 'workspace-1', deleted: false }
                    : options.invite ?? null),
                insert: vi.fn(async (table: string, value: Record<string, unknown>) => {
                    inserted.push({ table, value });
                    return `${table}-1`;
                }),
                patch: vi.fn(async () => undefined),
            },
        } as any,
        inserted,
    };
}

function makeNotificationSyncCtx(changes: Array<Record<string, unknown>> = []) {
    const inserted: Array<{ table: string; value: Record<string, unknown> }> = [];
    const patch = vi.fn(async () => undefined);
    const query = vi.fn((table: string) => ({
        withIndex: (
            _index: string,
            build: (q: { eq: () => unknown; gt: () => unknown }) => unknown
        ) => {
            const chain = {
                eq: vi.fn(() => chain),
                gt: vi.fn(() => chain),
            };
            build(chain);
            return {
                unique: async () => table === 'sync_history' ? { incarnation: 'fixture-history', phase: 'ready' } : null,
                first: vi.fn(async () => {
                    if (table === 'auth_accounts') {
                        return { _id: 'account-1', user_id: 'user-1' };
                    }
                    if (table === 'workspace_members') {
                        return { _id: 'member-1', user_id: 'user-1', role: 'editor' };
                    }
                    if (table === 'server_version_counter') {
                        return { _id: 'counter-1', value: changes.at(-1)?.server_version ?? 0 };
                    }
                    return null;
                }),
                order: vi.fn(() => ({
                    take: vi.fn(async () => changes),
                    [Symbol.asyncIterator]: async function* () { yield* changes; },
                    first: vi.fn(async () => {
                        if (table === 'change_log' && changes[0]) {
                            return changes[0];
                        }
                        return null;
                    }),
                })),
            };
        },
    }));

    return {
        ctx: {
            auth: {
                getUserIdentity: vi.fn(async () => ({
                    subject: 'subject-1',
                    issuer: 'https://clerk.example.test',
                })),
            },
            db: {
                query,
                get: vi.fn(async () => ({ _id: 'workspace-1', deleted: false })),
                insert: vi.fn(async (table: string, value: Record<string, unknown>) => {
                    inserted.push({ table, value });
                    return `${table}-1`;
                }),
                patch,
            },
        } as any,
        inserted,
    };
}

describe('Convex authorization boundary', () => {
    it('fails closed for direct unauthenticated identity lookups', async () => {
        const ctx = makeCtx({ identity: null });

        await expect(
            requireCallerSubject(ctx, {
                provider: 'clerk',
                providerUserId: 'subject-1',
            })
        ).rejects.toThrow('Unauthorized');
        expect(ctx.db.query).not.toHaveBeenCalled();
    });

    it('rejects a direct caller resolving another provider subject', async () => {
        const ctx = makeCtx({
            identity: {
                subject: 'subject-1',
                issuer: 'https://clerk.example.test',
            },
        });

        await expect(
            requireCallerSubject(ctx, {
                provider: 'clerk',
                providerUserId: 'subject-2',
            })
        ).rejects.toThrow('Forbidden');
    });

    it('does not trust a server marker from an external identity issuer', async () => {
        const ctx = makeCtx({
            identity: {
                subject: 'subject-1',
                issuer: 'https://clerk.example.test',
                or3_server: true,
            },
        });

        await expect(
            requireCallerSubject(
                ctx,
                { provider: 'clerk', providerUserId: 'subject-2' },
                { allowTrustedServer: true }
            )
        ).rejects.toThrow('Forbidden');
    });

    it('allows the trusted OR3 Clerk server identity marker', async () => {
        const ctx = makeCtx({
            identity: {
                subject: 'server-subject',
                issuer: 'https://clerk.or3.ai',
                or3_server: true,
            },
        });

        await expect(
            requireCallerSubject(
                ctx,
                { provider: 'clerk', providerUserId: 'another-subject' },
                { allowTrustedServer: true }
            )
        ).resolves.toMatchObject({ subject: 'server-subject' });
    });

    it('allows an authenticated caller to resolve only its own identity mapping', async () => {
        const ctx = makeCtx({
            identity: {
                subject: 'subject-1',
                issuer: 'https://clerk.example.test',
            },
            userId: 'user-1',
        });

        await expect(
            requireCallerSubject(ctx, {
                provider: 'clerk',
                providerUserId: 'subject-1',
            })
        ).resolves.toMatchObject({ subject: 'subject-1' });
        await expect(requireCallerUserId(ctx, 'user-1' as any)).resolves.toBeUndefined();
        await expect(requireCallerUserId(ctx, 'user-2' as any)).rejects.toThrow('Forbidden');
    });

    it('blocks viewer sync and invite writes', async () => {
        const ctx = makeCtx({
            identity: {
                subject: 'subject-viewer',
                issuer: 'https://clerk.example.test',
            },
            role: 'viewer',
        });

        await expect(
            requireWorkspaceRole(ctx, 'workspace-1' as any, new Set(['owner', 'editor']))
        ).rejects.toThrow('Forbidden');
        await expect(
            requireWorkspaceRole(ctx, 'workspace-1' as any, new Set(['owner']))
        ).rejects.toThrow('Forbidden');
    });

    it('rejects cross-user invite consumption and derives the accepted user', async () => {
        const crossUserCtx = makeCtx({
            identity: {
                subject: 'subject-attacker',
                issuer: 'https://clerk.example.test',
                email: 'attacker@example.test',
            },
            userId: 'user-attacker',
        });
        await expect(
            requireInviteAcceptance(crossUserCtx, 'invited@example.test')
        ).rejects.toThrow('Forbidden');

        const directCrossUser = makeDirectCtx({
            identity: {
                subject: 'subject-attacker',
                issuer: 'https://clerk.example.test',
                email: 'attacker@example.test',
            },
            userId: 'user-attacker',
        });
        await expect(registered(workspaceFunctions.consumeInvite)._handler(
            directCrossUser.ctx,
            {
                workspace_id: 'workspace-1',
                email: 'invited@example.test',
                token_hash: 'hash',
            }
        )).rejects.toThrow('Forbidden');

        const invitedCtx = makeCtx({
            identity: {
                subject: 'subject-invited',
                issuer: 'https://clerk.example.test',
                email: 'Invited@Example.Test',
            },
            userId: 'user-invited',
        });
        await expect(
            requireInviteAcceptance(invitedCtx, 'invited@example.test')
        ).resolves.toBe('user-invited');
    });

    it.each([
        ['editor', new Set<Role>(['owner', 'editor'])],
        ['owner', new Set<Role>(['owner'])],
    ] as const)('allows authorized %s operations', async (role, allowedRoles) => {
        const ctx = makeCtx({
            identity: {
                subject: `subject-${role}`,
                issuer: 'https://clerk.example.test',
            },
            role,
        });

        await expect(
            requireWorkspaceRole(ctx, 'workspace-1' as any, allowedRoles)
        ).resolves.toMatchObject({ role, userId: 'user-1' });
    });

    it('denies all ordinary workspace roles after a soft delete', async () => {
        const ctx = makeCtx({
            identity: {
                subject: 'subject-owner',
                issuer: 'https://clerk.example.test',
            },
            role: 'owner',
            workspaceDeleted: true,
        });

        await expect(
            requireWorkspaceRole(ctx, 'workspace-1' as any, new Set(['owner', 'editor', 'viewer']))
        ).rejects.toThrow('Forbidden');
    });

    it('registers identity and session enumeration as internal-only functions', () => {
        for (const fn of [
            userFunctions.getAuthAccountByProvider,
            userFunctions.getAuthAccountByUserId,
            workspaceFunctions.resolveSession,
        ]) {
            expect(registered(fn).isInternal).toBe(true);
            expect(registered(fn).isPublic).not.toBe(true);
        }
    });

    it('exposes only signed enrollment from the administration module to direct clients', () => {
        expect(registered(adminFunctions.ensureDeploymentAdmin).isPublic).toBe(true);
        for (const [name, fn] of Object.entries(adminFunctions)) {
            if (name === 'ensureDeploymentAdmin' || !('_handler' in Object(fn))) continue;
            expect(registered(fn).isInternal, name).toBe(true);
        }
    });

    it('registers every auxiliary persistence function as internal-only', () => {
        const functions = [
            backgroundJobFunctions.create,
            backgroundJobFunctions.get,
            backgroundJobFunctions.update,
            backgroundJobFunctions.complete,
            backgroundJobFunctions.fail,
            backgroundJobFunctions.abort,
            backgroundJobFunctions.checkAborted,
            backgroundJobFunctions.claim,
            backgroundJobFunctions.claimNext,
            backgroundJobFunctions.cleanup,
            backgroundJobFunctions.getActiveCount,
            backgroundJobFunctions.renewLease,
            backgroundJobFunctions.updateExecution,
            backgroundJobFunctions.requestAdmissionCancel,
            backgroundJobFunctions.saveTerminalSnapshot,
            backgroundJobFunctions.setHistoryPhase,
            backgroundJobFunctions.claimClientTool,
            backgroundJobFunctions.settleClientTool,
            backgroundJobFunctions.listPendingHistory,
            notificationFunctions.create,
            notificationFunctions.getByUser,
            notificationFunctions.markRead,
            rateLimitFunctions.checkAndRecord,
            rateLimitFunctions.getStats,
            rateLimitFunctions.cleanup,
            webhookFunctions.createWebhook,
            webhookFunctions.updateWebhook,
            webhookFunctions.deleteWebhook,
            webhookFunctions.getWebhook,
            webhookFunctions.listWebhooks,
            webhookFunctions.listAdminWebhooks,
            webhookFunctions.listWebhooksByEvent,
            webhookFunctions.listWebhooksByCustomHook,
            webhookFunctions.listActiveCustomHookNames,
            webhookFunctions.updateWebhookHealth,
            webhookFunctions.disableAllWebhooks,
            webhookFunctions.createDeliveryLog,
            webhookFunctions.updateDeliveryLog,
            webhookFunctions.getDeliveryLogs,
            webhookFunctions.getRecentTerminalDeliveries,
            webhookFunctions.claimPendingDeliveries,
            webhookFunctions.resetStaleInFlightDeliveries,
            webhookFunctions.cancelDeliveriesByWebhook,
            webhookFunctions.deleteDeliveryLogsByWebhook,
            webhookFunctions.purgeExpiredLogs,
        ];

        for (const fn of functions) {
            expect(registered(fn).isInternal).toBe(true);
            expect(registered(fn).isPublic).not.toBe(true);
        }
    });

    it('rejects the legacy background-job wildcard owner bypass', async () => {
        const get = vi.fn(async () => ({
            _id: 'job-1',
            user_id: 'user-1',
            thread_id: 'thread-1',
            message_id: 'message-1',
            model: 'model-1',
            kind: 'chat',
            status: 'streaming',
            content: '',
            chunks_received: 0,
            started_at: Date.now(),
        }));
        const patch = vi.fn(async () => undefined);
        const ctx = { db: { get, patch } } as any;

        await expect(registered(backgroundJobFunctions.get)._handler(ctx, {
            job_id: 'job-1',
            user_id: '*',
        })).resolves.toBeNull();
        await expect(registered(backgroundJobFunctions.abort)._handler(ctx, {
            job_id: 'job-1',
            user_id: '*',
        })).resolves.toBe(false);
        expect(patch).not.toHaveBeenCalled();
    });

    it('enforces background admission and insert in one atomic mutation', async () => {
        const insert = vi.fn(async (_table: string, _value: unknown) => 'job-new');
        const active = [{
            _id: 'job-active', user_id: 'user-1', status: 'streaming',
            execution: { version: 1 },
        }];
        const query = vi.fn(() => ({
            withIndex: (index: string, build: (q: any) => unknown) => {
                const chain = { eq: vi.fn(() => chain) };
                build(chain);
                return index === 'by_user_idempotency'
                    ? { collect: vi.fn(async () => []) }
                    : { collect: vi.fn(async () => active) };
            },
        }));
        const ctx = { db: { query, insert } } as any;
        const input = {
            user_id: 'user-1',
            thread_id: 'thread-1',
            message_id: 'message-1',
            model: 'model-1',
            idempotency_key: 'message-1',
            max_concurrent_jobs: 2,
            max_concurrent_jobs_per_user: 1,
        };

        await expect(
            registered(backgroundJobFunctions.create)._handler(ctx, input)
        ).resolves.toEqual({ kind: 'capacity' });
        expect(insert).not.toHaveBeenCalled();

        await expect(
            registered(backgroundJobFunctions.create)._handler(ctx, {
                ...input,
                user_id: 'user-2',
            })
        ).resolves.toEqual({ kind: 'created', jobId: 'job-new' });
        expect(insert.mock.calls.filter(([table]) => table === 'background_jobs')).toHaveLength(1);
    });

    it('retains terminal admission idempotency and frees legacy job capacity', async () => {
        const insert = vi.fn(async (_table: string, _value: unknown) => 'job-new');
        const patch = vi.fn(async () => undefined);
        const terminal = {
            _id: 'job-terminal', user_id: 'user-1', status: 'complete',
            execution: { version: 1 },
        };
        const legacy = {
            _id: 'job-legacy', user_id: 'user-2', status: 'streaming',
        };
        let idempotencyMatches: unknown[] = [terminal];
        const query = vi.fn(() => ({
            withIndex: (index: string, build: (q: any) => unknown) => {
                const chain = { eq: vi.fn(() => chain) };
                build(chain);
                return {
                    first: vi.fn(async () => null),
                    collect: vi.fn(async () =>
                        index === 'by_user_idempotency'
                            ? idempotencyMatches
                            : [legacy]
                    ),
                };
            },
        }));
        const ctx = { db: { query, insert, patch } } as any;
        const input = {
            user_id: 'user-1', thread_id: 'thread-1',
            message_id: 'message-1', model: 'model-1',
            idempotency_key: 'admission-1', max_concurrent_jobs: 1,
            max_concurrent_jobs_per_user: 1, execution: { version: 1 },
        };

        await expect(
            registered(backgroundJobFunctions.create)._handler(ctx, input)
        ).resolves.toBe('job-terminal');
        expect(insert).not.toHaveBeenCalled();

        idempotencyMatches = [];
        await expect(
            registered(backgroundJobFunctions.create)._handler(ctx, {
                ...input, user_id: 'user-3', idempotency_key: 'admission-2',
            })
        ).resolves.toEqual({ kind: 'created', jobId: 'job-new' });
        expect(patch).toHaveBeenCalledWith(
            'job-legacy',
            expect.objectContaining({ status: 'error' })
        );
    });

    it('terminalizes legacy streaming jobs during startup cleanup', async () => {
        const patch = vi.fn(async () => undefined);
        const query = vi.fn(() => ({
            withIndex: (_index: string, build: (q: any) => unknown) => {
                let status: string | undefined;
                const chain = { eq: (field: string, value: string) => {
                    if (field === 'status') status = value;
                    return chain;
                } };
                build(chain);
                const jobs = status === 'streaming'
                    ? [{
                          _id: 'job-legacy', status: 'streaming',
                          started_at: Date.now(),
                      }]
                    : [];
                return { first: async () => null, async *[Symbol.asyncIterator]() { yield* jobs; } };
            },
        }));
        const ctx = { db: { query, patch, delete: vi.fn() } } as any;

        await expect(
            registered(backgroundJobFunctions.cleanup)._handler(ctx, {})
        ).resolves.toBe(1);
        expect(patch).toHaveBeenCalledWith(
            'job-legacy',
            expect.objectContaining({ status: 'error' })
        );
    });

    it('subject-binds notification changes crossing the public sync boundary', async () => {
        const changes = [
            {
                server_version: 1,
                table_name: 'threads',
                pk: 'thread-1',
                op: 'put',
                payload: { id: 'thread-1' },
                clock: 1,
                hlc: '1:a',
                device_id: 'device-1',
                op_id: uuidOp('op-thread'),
            },
            {
                server_version: 2,
                table_name: 'notifications',
                pk: 'notification-own',
                op: 'put',
                payload: { id: 'notification-own', user_id: 'user-1' },
                clock: 2,
                hlc: '2:a',
                device_id: 'server',
                op_id: uuidOp('op-own'),
            },
            {
                server_version: 3,
                table_name: 'notifications',
                pk: 'notification-other',
                op: 'put',
                payload: { id: 'notification-other', user_id: 'user-2' },
                clock: 3,
                hlc: '3:a',
                device_id: 'server',
                op_id: uuidOp('op-other'),
            },
        ];
        const readCtx = makeNotificationSyncCtx(changes);

        const pulled = await registered(syncFunctions.pullChecked)._handler(readCtx.ctx, {
            workspace_id: 'workspace-1',
            cursor: 0,
            limit: 10,
        });
        expect([...pulled.changes, ...pulled.unavailable].map((change: { pk: string }) => change.pk)).toEqual([
            'thread-1',
            'notification-own',
        ]);
        expect(pulled.nextCursor).toBe(3);

        const watched = await registered(syncFunctions.watchChanges)._handler(
            readCtx.ctx,
            {
                workspace_id: 'workspace-1',
                cursor: 0,
                limit: 10,
            }
        );
        expect(watched).toEqual({ historyIncarnation: 'fixture-history', version: 3 });

        const writeCtx = makeNotificationSyncCtx();
        const pushed = await registered(syncFunctions.push)._handler(writeCtx.ctx, {
            workspace_id: 'workspace-1',
            ops: [
                {
                    op_id: uuidOp('op-cross-user'),
                    table_name: 'notifications',
                    operation: 'put',
                    pk: 'notification-cross-user',
                    payload: {
                        id: 'notification-cross-user',
                        user_id: 'user-2',
                        type: 'test', title: 'Foreign', deleted: false, created_at: 1, updated_at: 1,
                    },
                    clock: 1,
                    hlc: '1:device',
                    device_id: 'device-1',
                },
            ],
        });
        expect(pushed.results).toEqual([
            expect.objectContaining({
                opId: uuidOp('op-cross-user'),
                success: false,
                error: expect.stringContaining('notification owner mismatch'),
            }),
        ]);
        expect(writeCtx.inserted).toEqual([]);

        const ownWriteCtx = makeNotificationSyncCtx();
        const ownPush = await registered(syncFunctions.push)._handler(
            ownWriteCtx.ctx,
            {
                workspace_id: 'workspace-1',
                ops: [
                    {
                        op_id: uuidOp('op-own-user'),
                        table_name: 'notifications',
                        operation: 'put',
                        pk: 'notification-own-user',
                        payload: {
                            id: 'notification-own-user',
                            type: 'test',
                            title: 'Own notification',
                            deleted: false,
                            created_at: 1, updated_at: 1,
                        },
                        clock: 1,
                        hlc: '1:device',
                        device_id: 'device-1',
                    },
                ],
            }
        );
        expect(ownPush.results).toEqual([
            expect.objectContaining({
                opId: uuidOp('op-own-user'),
                success: true,
                payload: expect.objectContaining({ user_id: 'user-1' }),
            }),
        ]);
        expect(ownWriteCtx.inserted).toContainEqual({
            table: 'notifications',
            value: expect.objectContaining({ user_id: 'user-1' }),
        });
    });

    it('fails closed when unauthenticated callers invoke invite handlers directly', async () => {
        const { ctx } = makeDirectCtx({ identity: null });

        await expect(registered(workspaceFunctions.createInvite)._handler(ctx, {
            workspace_id: 'workspace-1',
            email: 'invitee@example.test',
            role: 'viewer',
            token_hash: 'hash',
            expires_at: Date.now() + 60_000,
        })).rejects.toThrow('Unauthorized');
        await expect(registered(workspaceFunctions.listInvites)._handler(ctx, {
            workspace_id: 'workspace-1',
        })).rejects.toThrow('Unauthorized');
        await expect(registered(workspaceFunctions.revokeInvite)._handler(ctx, {
            workspace_id: 'workspace-1',
            invite_id: 'invite-1',
        })).rejects.toThrow('Unauthorized');
    });

    it('denies viewer invite management and derives the inviter for an owner', async () => {
        const viewer = makeDirectCtx({
            identity: {
                subject: 'viewer-subject',
                issuer: 'https://clerk.example.test',
            },
            userId: 'viewer-user',
            role: 'viewer',
        });
        await expect(registered(workspaceFunctions.createInvite)._handler(viewer.ctx, {
            workspace_id: 'workspace-1',
            email: 'invitee@example.test',
            role: 'viewer',
            token_hash: 'hash',
            expires_at: Date.now() + 60_000,
        })).rejects.toThrow('Forbidden');
        await expect(registered(workspaceFunctions.listInvites)._handler(viewer.ctx, {
            workspace_id: 'workspace-1',
        })).rejects.toThrow('Forbidden');
        await expect(registered(workspaceFunctions.revokeInvite)._handler(viewer.ctx, {
            workspace_id: 'workspace-1',
            invite_id: 'invite-1',
        })).rejects.toThrow('Forbidden');

        const owner = makeDirectCtx({
            identity: {
                subject: 'owner-subject',
                issuer: 'https://clerk.example.test',
            },
            userId: 'owner-user',
            role: 'owner',
            invite: {
                workspace_id: 'workspace-1',
                status: 'pending',
            },
        });
        await expect(registered(workspaceFunctions.createInvite)._handler(owner.ctx, {
            workspace_id: 'workspace-1',
            email: 'INVITEE@example.test',
            role: 'editor',
            token_hash: 'hash',
            expires_at: Date.now() + 60_000,
        })).resolves.toEqual({ invite_id: 'auth_invites-1' });
        expect(owner.inserted).toContainEqual({
            table: 'auth_invites',
            value: expect.objectContaining({
                email: 'invitee@example.test',
                role: 'editor',
                invited_by_user_id: 'owner-user',
            }),
        });
        await expect(registered(workspaceFunctions.listInvites)._handler(owner.ctx, {
            workspace_id: 'workspace-1',
        })).resolves.toEqual([]);
        await expect(registered(workspaceFunctions.revokeInvite)._handler(owner.ctx, {
            workspace_id: 'workspace-1',
            invite_id: 'invite-1',
        })).resolves.toEqual({ ok: true });
        expect(owner.ctx.db.patch).toHaveBeenCalledWith(
            'invite-1',
            expect.objectContaining({ status: 'revoked' })
        );
    });

    it('lets viewers pull but rejects viewer pushes and keeps GC internal', async () => {
        const viewer = makeDirectCtx({
            identity: {
                subject: 'viewer-subject',
                issuer: 'https://clerk.example.test',
            },
            userId: 'viewer-user',
            role: 'viewer',
        });

        await expect(registered(syncFunctions.pullChecked)._handler(viewer.ctx, {
            workspace_id: 'workspace-1',
            cursor: 0,
            limit: 10,
        })).resolves.toMatchObject({ changes: [] });
        await expect(registered(syncFunctions.push)._handler(viewer.ctx, {
            workspace_id: 'workspace-1',
            ops: [],
        })).rejects.toThrow('Forbidden');

        for (const fn of [syncFunctions.gcTombstones, syncFunctions.gcChangeLog]) {
            expect(registered(fn).isInternal).toBe(true);
            expect(registered(fn).isPublic).not.toBe(true);
        }
    });

});


describe('signup invitation trusted bridge', () => {
    it('retains the team role and creates a separate private active workspace on ambient admission', async () => {
        const email = 'recipient@example.test';
        const { ctx, inserted } = makeDirectCtx({ identity: {
            subject: 'recipient', issuer: 'https://or3.ai/auth/basic-auth', or3_server: true, email,
        } });
        ctx.db.query.mockImplementation((table: string) => ({
            withIndex: () => ({ first: async () => table === 'auth_invites'
                ? { _id: 'invite', workspace_id: 'workspace-1', role: 'editor', status: 'pending', email, expires_at: Date.now() + 60000 }
                : null }),
        }));
        const result = await registered(workspaceFunctions.acceptInviteAndProvisionUser)._handler(ctx, {
            provider: 'basic-auth', provider_user_id: 'recipient', email, workspace_id: 'workspace-1',
            token_hash: 'invite', personal_workspace: true,
        });
        expect(result.personalWorkspace).toMatchObject({ workspaceId: 'workspaces-1', workspaceName: 'My Workspace' });
        expect(inserted.filter(entry => entry.table === 'workspace_members').map(entry => entry.value)).toEqual(expect.arrayContaining([
            expect.objectContaining({ workspace_id: 'workspace-1', user_id: result.user_id, role: 'editor' }),
            expect.objectContaining({ workspace_id: 'workspaces-1', user_id: result.user_id, role: 'owner' }),
        ]));
        expect(ctx.db.patch).toHaveBeenCalledWith(result.user_id, { active_workspace_id: 'workspaces-1' });
    });

    it('refuses provider-only code lookup before reading invitation email addresses', async () => {
        const ctx = makeCtx({ identity: { subject: 'recipient', issuer: 'https://or3.ai/auth/basic-auth', email: 'recipient@example.test' } });
        await expect(registered(workspaceFunctions.findSignupInviteByTokenHash)._handler(ctx, { token_hash: 'hash' }))
            .rejects.toThrow('Forbidden');
        expect(ctx.db.query).not.toHaveBeenCalled();
    });

    it('refuses provider-only callers before any canonical writes', async () => {
        const ctx = makeCtx({ identity: { subject: 'recipient', issuer: 'https://or3.ai/auth/basic-auth', email: 'recipient@example.test' } });
        await expect(registered(workspaceFunctions.acceptSignupInviteAndProvisionUser)._handler(ctx, {
            provider: 'basic-auth', provider_user_id: 'recipient', email: 'recipient@example.test', invite_id: 'invite', token_hash: 'hash',
        })).rejects.toThrow('Forbidden');
        expect(ctx.db.query).not.toHaveBeenCalled();
    });
    it('refuses a trusted bridge with a mismatched subject', async () => {
        const ctx = makeCtx({ identity: { subject: 'other', issuer: 'https://or3.ai/auth/basic-auth', or3_server: true, email: 'recipient@example.test' } });
        await expect(registered(workspaceFunctions.acceptSignupInviteAndProvisionUser)._handler(ctx, {
            provider: 'basic-auth', provider_user_id: 'recipient', email: 'recipient@example.test', invite_id: 'invite', token_hash: 'hash',
        })).rejects.toThrow('Forbidden');
        expect(ctx.db.query).not.toHaveBeenCalled();
    });
});
