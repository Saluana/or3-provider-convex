/**
 * @module convex/workspaces
 *
 * Purpose:
 * Implements workspace lifecycle and membership mutations for OR3 Cloud.
 * Provides the primary user-facing API for creating, listing, and selecting
 * workspaces.
 *
 * Behavior:
 * - Authenticated users can create and list their workspaces
 * - Membership is required for updates, activation, and removal
 * - `ensure` and internal `resolveSession` support session bootstrapping
 *
 * Constraints:
 * - Provider identity is inferred from the JWT issuer
 * - Owner-only actions are enforced for updates and deletion
 *
 * Non-Goals:
 * - Admin-grade management of all workspaces (see convex/admin.ts)
 * - Fine-grained role permissions beyond owner checks
 */
import {
    internalMutation,
    internalQuery,
    mutation,
    query,
    type MutationCtx,
    type QueryCtx,
} from './_generated/server';
import { ConvexError, v } from 'convex/values';
import { makeFunctionReference } from 'convex/server';
import type { Id, TableNames } from './_generated/dataModel';
import {
    requireCallerSubject,
    isTrustedServerIdentity,
    requireInviteAcceptance,
    requireActiveWorkspace,
    requireWorkspaceRole,
} from './authz';

// ============================================================
// CONSTANTS
// ============================================================

/** Batch size for workspace data deletion operations */
const DELETE_BATCH_SIZE = 100;

// ============================================================
// HELPERS
// ============================================================

function inferProviderFromIssuer(issuer: string | undefined): string {
    if (!issuer) return 'clerk';

    if (issuer.includes('clerk')) {
        return 'clerk';
    }

    const marker = '/auth/';
    const markerIndex = issuer.lastIndexOf(marker);
    if (markerIndex === -1) {
        return 'clerk';
    }

    const provider = issuer.slice(markerIndex + marker.length).trim();
    return provider || 'clerk';
}

function normalizeEmail(email: string): string {
    return email.trim().toLowerCase();
}

async function markExpiredInvites(ctx: MutationCtx, workspaceId: Id<'workspaces'>, now: number) {
    const pending = await ctx.db
        .query('auth_invites')
        .withIndex('by_workspace_status', (q) =>
            q.eq('workspace_id', workspaceId).eq('status', 'pending')
        )
        .collect();

    await Promise.all(
        pending
            .filter((invite) => invite.expires_at <= now)
            .map((invite) =>
                ctx.db.patch(invite._id, {
                    status: 'expired',
                    updated_at: now,
                })
            )
    );
}

type InviteStatus = 'pending' | 'accepted' | 'revoked' | 'expired';

async function listWorkspaceInvites(
    ctx: MutationCtx | QueryCtx,
    args: {
        workspace_id: Id<'workspaces'>;
        status?: InviteStatus;
        limit?: number;
    }
) {
    const now = Date.now();
    const limit = Math.max(1, Math.min(args.limit ?? 100, 500));
    const rows = await ctx.db
        .query('auth_invites')
        .withIndex('by_workspace_status', (q) => q.eq('workspace_id', args.workspace_id))
        .collect();

    return rows
        .map((row) => ({
            row,
            status: row.status === 'pending' && row.expires_at <= now
                ? 'expired' as const
                : row.status,
        }))
        .filter(({ status }) => !args.status || status === args.status)
        .sort((a, b) => b.row.created_at - a.row.created_at)
        .slice(0, limit)
        .map(({ row, status }) => ({
            id: row._id,
            workspace_id: row.workspace_id,
            email: row.email,
            role: row.role,
            status,
            invited_by_user_id: row.invited_by_user_id,
            token_hash: row.token_hash,
            expires_at: row.expires_at,
            accepted_at: row.accepted_at ?? null,
            accepted_user_id: row.accepted_user_id ?? null,
            revoked_at: row.revoked_at ?? null,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }));
}

async function findInviteByTokenHash(
    ctx: MutationCtx | QueryCtx,
    workspaceId: Id<'workspaces'>,
    tokenHash: string
) {
    return await ctx.db
        .query('auth_invites')
        .withIndex('by_workspace_token_hash', (q) =>
            q.eq('workspace_id', workspaceId).eq('token_hash', tokenHash)
        )
        .first();
}

function validateInviteRecord(
    invite: Awaited<ReturnType<typeof findInviteByTokenHash>>,
    email: string,
    now: number
) {
    if (!invite) return { ok: false as const, reason: 'not_found' as const };
    if (invite.email !== normalizeEmail(email)) {
        return { ok: false as const, reason: 'email_mismatch' as const };
    }
    if (invite.status === 'accepted') {
        return { ok: false as const, reason: 'already_used' as const };
    }
    if (invite.status === 'revoked') {
        return { ok: false as const, reason: 'revoked' as const };
    }
    if (invite.status === 'expired' || invite.expires_at <= now) {
        return { ok: false as const, reason: 'expired' as const };
    }
    return { ok: true as const, role: invite.role, invite };
}

/**
 * Internal helper.
 *
 * Purpose:
 * Resolves the authenticated user's auth account mapping.
 */
async function getAuthAccount(
    ctx: MutationCtx | QueryCtx
): Promise<{ userId: Id<'users'>; authAccountId: Id<'auth_accounts'> }> {
    const identity = await ctx.auth.getUserIdentity();
    if (!identity) {
        throw new Error('Not authenticated');
    }
    const provider = inferProviderFromIssuer(identity.issuer);

    const authAccount = await ctx.db
        .query('auth_accounts')
        .withIndex('by_provider', (q) =>
            q.eq('provider', provider).eq('provider_user_id', identity.subject)
        )
        .first();

    if (!authAccount) {
        throw new Error('Unauthorized: User not found');
    }

    return { userId: authAccount.user_id, authAccountId: authAccount._id };
}

/**
 * Internal helper.
 *
 * Purpose:
 * Ensures a user is a member of a workspace and returns the membership row.
 */
async function requireWorkspaceMembership(
    ctx: MutationCtx | QueryCtx,
    workspaceId: Id<'workspaces'>,
    userId: Id<'users'>
) {
    await requireActiveWorkspace(ctx, workspaceId);
    const membership = await ctx.db
        .query('workspace_members')
        .withIndex('by_workspace_user', (q) =>
            q.eq('workspace_id', workspaceId).eq('user_id', userId)
        )
        .first();

    if (!membership) {
        throw new Error('Forbidden: Not a workspace member');
    }

    return membership;
}

/**
 * Internal helper.
 *
 * Purpose:
 * Deletes workspace-scoped data in batches to avoid large transactions.
 */
async function deleteWorkspaceData(ctx: MutationCtx, workspaceId: Id<'workspaces'>) {
    type IndexQueryBuilder = {
        eq: (field: string, value: unknown) => IndexQueryBuilder;
    };
    type ConvexDoc = {
        _id: Id<TableNames>;
    } & Record<string, unknown>;
    type QueryByIndex = {
        withIndex: (
            index: string,
            cb: (q: IndexQueryBuilder) => IndexQueryBuilder
        ) => { collect: () => Promise<ConvexDoc[]>; take: (n: number) => Promise<ConvexDoc[]> };
    };

    const deleteByIndexBatched = async (table: TableNames, indexName: string) => {
        let totalDeleted = 0;
        let hasMore = true;
        while (hasMore) {
            const rows = await (ctx.db.query(table) as unknown as QueryByIndex)
                .withIndex(indexName, (q) => q.eq('workspace_id', workspaceId))
                .take(DELETE_BATCH_SIZE);

            if (rows.length === 0) {
                hasMore = false;
                break;
            }

            await Promise.all(rows.map((r) => ctx.db.delete(r._id)));
            totalDeleted += rows.length;

            if (rows.length < DELETE_BATCH_SIZE) {
                hasMore = false;
            }
        }
        return totalDeleted;
    };

    await deleteByIndexBatched('threads', 'by_workspace_id');
    await deleteByIndexBatched('messages', 'by_workspace_id');
    await deleteByIndexBatched('chat_history_revisions', 'by_workspace_thread');
    await deleteByIndexBatched('projects', 'by_workspace_id');
    await deleteByIndexBatched('posts', 'by_workspace_id');
    await deleteByIndexBatched('kv', 'by_workspace_name');
    await deleteByIndexBatched('host_settings', 'by_workspace_key');
    await deleteByIndexBatched('plugin_connections', 'by_workspace_owner');
    await deleteByIndexBatched('plugin_connection_tests', 'by_workspace');
    await deleteByIndexBatched('file_meta', 'by_workspace_hash');
    await deleteByIndexBatched('storage_deletion_claims', 'by_workspace_hash');
    await deleteByIndexBatched('notifications', 'by_workspace');
    await deleteByIndexBatched('sync_snapshot_sessions', 'by_workspace');
    await deleteByIndexBatched('sync_record_versions', 'by_workspace_table_pk_version');
    await deleteByIndexBatched('change_log', 'by_workspace_version');
    await deleteByIndexBatched('tombstones', 'by_workspace_version');
    await deleteByIndexBatched('device_cursors', 'by_workspace_device');
    await deleteByIndexBatched('workspace_members', 'by_workspace');
    await deleteByIndexBatched('server_version_counter', 'by_workspace');
    await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('sync:purgeSnapshotPages'), { workspace_id: workspaceId });
    await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('storage:purgeWorkspaceUploads'), { workspace_id: workspaceId });
}

/**
 * `workspaces.listMyWorkspaces` (query)
 *
 * Purpose:
 * Lists all workspaces for the current authenticated user.
 *
 * Behavior:
 * - Returns an empty array for unauthenticated users
 * - Marks the active workspace via `is_active`
 */
export const listMyWorkspaces = query({
    args: {},
    handler: async (ctx) => {
        const identity = await ctx.auth.getUserIdentity();
        if (!identity) {
            return [];
        }
        const provider = inferProviderFromIssuer(identity.issuer);

        const authAccount = await ctx.db
            .query('auth_accounts')
            .withIndex('by_provider', (q) =>
                q.eq('provider', provider).eq('provider_user_id', identity.subject)
            )
            .first();

        if (!authAccount) {
            return [];
        }

        const user = await ctx.db.get(authAccount.user_id);
        const activeWorkspaceId = user?.active_workspace_id ?? null;

        const memberships = await ctx.db
            .query('workspace_members')
            .withIndex('by_user', (q) => q.eq('user_id', authAccount.user_id))
            .collect();

        // Batch fetch all workspaces at once to avoid N+1 queries
        const workspaceIds = memberships.map((m) => m.workspace_id);
        const allWorkspaces = await Promise.all(workspaceIds.map((id) => ctx.db.get(id)));
        const workspaceMap = new Map(
            allWorkspaces.filter(Boolean).map((w) => [w!._id, w!] as const)
        );

        const workspaces = memberships
            .map((m) => {
                const workspace = workspaceMap.get(m.workspace_id);
                if (!workspace || workspace.deleted === true) return null;
                return {
                    _id: workspace._id,
                    name: workspace.name,
                    description: workspace.description ?? null,
                    role: m.role,
                    created_at: workspace.created_at,
                    is_active: activeWorkspaceId === workspace._id,
                };
            })
            .filter(Boolean);

        return workspaces;
    },
});

/** Resolves a durable grant against the named workspace and its current membership. */
export const getUserWorkspace = internalQuery({
    args: { user_id: v.string(), workspace_id: v.string() },
    handler: async (ctx, args) => {
        const identity = await ctx.auth.getUserIdentity();
        if (!identity || !isTrustedServerIdentity(identity)) throw new Error('Forbidden');
        const userId = ctx.db.normalizeId('users', args.user_id);
        const workspaceId = ctx.db.normalizeId('workspaces', args.workspace_id);
        if (!userId || !workspaceId) return null;

        const provider = inferProviderFromIssuer(identity.issuer);
        const [user, workspace, account, membership] = await Promise.all([
            ctx.db.get(userId),
            ctx.db.get(workspaceId),
            ctx.db.query('auth_accounts').withIndex('by_user_provider', q =>
                q.eq('user_id', userId).eq('provider', provider)).first(),
            ctx.db.query('workspace_members').withIndex('by_workspace_user', q =>
                q.eq('workspace_id', workspaceId).eq('user_id', userId)).first(),
        ]);
        if (!user || !workspace || workspace.deleted || !account || !membership) return null;
        return {
            id: workspace._id,
            name: workspace.name,
            description: workspace.description ?? null,
            role: membership.role,
            createdAt: workspace.created_at,
            isActive: user.active_workspace_id === workspace._id,
        };
    },
});

/**
 * `workspaces.create` (mutation)
 *
 * Purpose:
 * Creates a workspace and grants the current user owner membership.
 *
 * Behavior:
 * - Requires a user already admitted by the host
 * - Initializes `server_version_counter` for sync
 */
export const create = mutation({
    args: {
        name: v.string(),
        description: v.optional(v.string()),
    },
    handler: async (ctx, args) => {
        // Enrollment is owned by the host registration policy. A public token
        // may create workspaces only after that canonical mapping exists.
        const { userId } = await getAuthAccount(ctx);
        const now = Date.now();

        // Create workspace
        const workspaceId = await ctx.db.insert('workspaces', {
            name: args.name,
            description: args.description ?? undefined,
            owner_user_id: userId,
            created_at: now,
        });

        // Add user as owner member
        await ctx.db.insert('workspace_members', {
            workspace_id: workspaceId,
            user_id: userId,
            role: 'owner',
            created_at: now,
        });

        // Initialize server version counter for this workspace
        await ctx.db.insert('server_version_counter', {
            workspace_id: workspaceId,
            value: 0,
        });

        return workspaceId;
    },
});

/**
 * `workspaces.update` (mutation)
 *
 * Purpose:
 * Updates workspace name and description.
 *
 * Constraints:
 * - Only workspace owners can update
 */
export const update = mutation({
    args: {
        workspace_id: v.id('workspaces'),
        name: v.string(),
        description: v.optional(v.string()),
    },
    handler: async (ctx, args) => {
        const { userId } = await getAuthAccount(ctx);
        const membership = await requireWorkspaceMembership(ctx, args.workspace_id, userId);
        if (membership.role !== 'owner') {
            throw new Error('Forbidden: Only owners can edit workspaces');
        }

        await ctx.db.patch(args.workspace_id, {
            name: args.name,
            description: args.description ?? undefined,
        });

        return { id: args.workspace_id };
    },
});

/**
 * `workspaces.setActive` (mutation)
 *
 * Purpose:
 * Sets the current user's active workspace.
 *
 * Behavior:
 * - Requires membership in the target workspace
 */
export const setActive = mutation({
    args: {
        workspace_id: v.id('workspaces'),
    },
    handler: async (ctx, args) => {
        const { userId } = await getAuthAccount(ctx);
        await requireWorkspaceMembership(ctx, args.workspace_id, userId);
        await ctx.db.patch(userId, { active_workspace_id: args.workspace_id });
        const workspace = await ctx.db.get(args.workspace_id);
        return {
            id: args.workspace_id,
            name: workspace?.name ?? 'Workspace',
            description: workspace?.description ?? null,
        };
    },
});

/**
 * `workspaces.remove` (mutation)
 *
 * Purpose:
 * Deletes a workspace and all workspace-scoped data.
 *
 * Constraints:
 * - Only owners can delete
 * - Updates `active_workspace_id` for affected users
 */
export const remove = mutation({
    args: {
        workspace_id: v.id('workspaces'),
    },
    handler: async (ctx, args) => {
        const { userId } = await getAuthAccount(ctx);
        const membership = await requireWorkspaceMembership(ctx, args.workspace_id, userId);
        if (membership.role !== 'owner') {
            throw new Error('Forbidden: Only owners can delete workspaces');
        }

        const members = await ctx.db
            .query('workspace_members')
            .withIndex('by_workspace', (q) => q.eq('workspace_id', args.workspace_id))
            .collect();

        await deleteWorkspaceData(ctx, args.workspace_id);
        await ctx.db.delete(args.workspace_id);

        for (const member of members) {
            const user = await ctx.db.get(member.user_id);
            if (user?.active_workspace_id === args.workspace_id) {
                const nextMembership = await ctx.db
                    .query('workspace_members')
                    .withIndex('by_user', (q) => q.eq('user_id', member.user_id))
                    .order('asc') // Deterministic: oldest workspace first
                    .first();
                await ctx.db.patch(member.user_id, {
                    active_workspace_id: nextMembership?.workspace_id ?? undefined,
                });
            }
        }

        return { id: args.workspace_id };
    },
});

/**
 * `workspaces.ensure` (mutation)
 *
 * Purpose:
 * Ensures a user and a default workspace exist on first login.
 *
 * Behavior:
 * - Validates provider and JWT subject; first enrollment requires the trusted host
 * - Creates a personal workspace if none exists
 * - Sets active workspace for the user
 */
export const ensure = mutation({
    args: {
        provider: v.string(),
        provider_user_id: v.string(),
        email: v.optional(v.string()),
        name: v.optional(v.string()),
    },
    handler: async (ctx, args) => {
        // Verify JWT subject matches provider_user_id
        const identity = await ctx.auth.getUserIdentity();
        if (!identity || identity.subject !== args.provider_user_id) {
            throw new Error('Provider user ID mismatch: JWT subject does not match request');
        }
        const provider = inferProviderFromIssuer(identity.issuer);
        if (args.provider !== provider) {
            throw new Error(
                `Provider mismatch: request "${args.provider}" does not match JWT "${provider}"`
            );
        }

        const now = Date.now();

        let authAccount = await ctx.db
            .query('auth_accounts')
            .withIndex('by_provider', (q) =>
                q.eq('provider', provider).eq('provider_user_id', args.provider_user_id)
            )
            .first();

        let userId: Id<'users'>;
        if (!authAccount) {
            if (!isTrustedServerIdentity(identity)) {
                throw new Error('Host admission is required before provisioning an account');
            }
            // Only the trusted host supplies canonical, verified profile data.
            // Public ensure calls may maintain an admitted user's workspace,
            // but cannot invent an email identity or skip registration policy.
            userId = await ctx.db.insert('users', {
                email: args.email,
                normalized_email: normalizeEmail(args.email ?? ''),
                display_name: args.name,
                created_at: now,
            });

            await ctx.db.insert('auth_accounts', {
                user_id: userId,
                provider,
                provider_user_id: args.provider_user_id,
                created_at: now,
            });
        } else {
            userId = authAccount.user_id;
        }

        const user = await ctx.db.get(userId);

        const memberships = await ctx.db
            .query('workspace_members')
            .withIndex('by_user', (q) => q.eq('user_id', userId))
            .order('asc') // Deterministic: oldest workspace first
            .collect();
        const workspaceRows = await Promise.all(
            memberships.map((membership) => ctx.db.get(membership.workspace_id))
        );
        const workspaceMap = new Map(
            workspaceRows.filter(Boolean).map((workspace) => [workspace!._id, workspace!] as const)
        );
        const firstMembership = memberships.find((membership) => {
            const workspace = workspaceMap.get(membership.workspace_id);
            return workspace && workspace.deleted !== true;
        });

        let workspaceId = user?.active_workspace_id ?? undefined;

        if (workspaceId) {
            const activeWorkspaceId = workspaceId as Id<'workspaces'>;
            const activeMembership = await ctx.db
                .query('workspace_members')
                .withIndex('by_workspace_user', (q) =>
                    q.eq('workspace_id', activeWorkspaceId).eq('user_id', userId)
                )
                .first();
            if (
                !activeMembership
                || !workspaceMap.has(activeWorkspaceId)
                || workspaceMap.get(activeWorkspaceId)?.deleted === true
            ) {
                workspaceId = undefined;
            }
        }

        if (!workspaceId) {
            if (!firstMembership) {
                workspaceId = await ctx.db.insert('workspaces', {
                    name: 'Personal Workspace',
                    description: undefined,
                    owner_user_id: userId,
                    created_at: now,
                });

                await ctx.db.insert('workspace_members', {
                    workspace_id: workspaceId,
                    user_id: userId,
                    role: 'owner',
                    created_at: now,
                });

                await ctx.db.insert('server_version_counter', {
                    workspace_id: workspaceId,
                    value: 0,
                });
            } else {
                workspaceId = firstMembership.workspace_id;
            }

            await ctx.db.patch(userId, { active_workspace_id: workspaceId });
        }

        if (!workspaceId) {
            throw new Error('No workspace available');
        }

        const workspace = await ctx.db.get(workspaceId);
        const membership = await ctx.db
            .query('workspace_members')
            .withIndex('by_workspace_user', (q) =>
                q.eq('workspace_id', workspaceId).eq('user_id', userId)
            )
            .first();

        if (!workspace || workspace.deleted === true || !membership) {
            throw new Error('No workspace membership found');
        }

        return {
            user_id: userId,
            id: workspaceId,
            name: workspace?.name ?? 'Personal Workspace',
            description: workspace?.description ?? null,
            role: membership.role,
        };
    },
});

/**
 * `workspaces.resolveSession` (internal query)
 *
 * Purpose:
 * Resolves a user and workspace session without mutating state.
 * This is not registered in the public Convex API.
 *
 * Behavior:
 * - Returns `null` when the mapping or workspace cannot be found
 * - Falls back to the oldest membership when no active workspace is set
 */
export const resolveSession = internalQuery({
    args: {
        provider: v.string(),
        provider_user_id: v.string(),
    },
    handler: async (ctx, args) => {
        await requireCallerSubject(
            ctx,
            {
                provider: args.provider,
                providerUserId: args.provider_user_id,
            },
            { allowTrustedServer: true }
        );

        const authAccount = await ctx.db
            .query('auth_accounts')
            .withIndex('by_provider', (q) =>
                q.eq('provider', args.provider).eq('provider_user_id', args.provider_user_id)
            )
            .first();

        if (!authAccount) return null;

        const userId = authAccount.user_id;
        const user = await ctx.db.get(userId);

        const memberships = await ctx.db
            .query('workspace_members')
            .withIndex('by_user', (q) => q.eq('user_id', userId))
            .order('asc')
            .collect();
        const workspaceRows = await Promise.all(
            memberships.map((membership) => ctx.db.get(membership.workspace_id))
        );
        const workspaceMap = new Map(
            workspaceRows.filter(Boolean).map((workspace) => [workspace!._id, workspace!] as const)
        );

        let workspaceId = user?.active_workspace_id ?? undefined;

        if (workspaceId) {
            const activeWorkspaceId = workspaceId as Id<'workspaces'>;
            const activeMembership = await ctx.db
                .query('workspace_members')
                .withIndex('by_workspace_user', (q) =>
                    q.eq('workspace_id', activeWorkspaceId).eq('user_id', userId)
                )
                .first();
            if (
                !activeMembership
                || !workspaceMap.has(activeWorkspaceId)
                || workspaceMap.get(activeWorkspaceId)?.deleted === true
            ) {
                workspaceId = undefined;
            }
        }

        if (!workspaceId) {
            const firstMembership = memberships.find((membership) => {
                const workspace = workspaceMap.get(membership.workspace_id);
                return workspace && workspace.deleted !== true;
            });
            workspaceId = firstMembership?.workspace_id;
        }

        if (!workspaceId) return null;

        const workspace = await ctx.db.get(workspaceId);
        if (!workspace || workspace.deleted === true) return null;

        const membership = await ctx.db
            .query('workspace_members')
            .withIndex('by_workspace_user', (q) =>
                q.eq('workspace_id', workspaceId).eq('user_id', userId)
            )
            .first();

        if (!membership) return null;

        return {
            user_id: userId,
            id: workspaceId,
            name: workspace.name,
            description: workspace.description ?? null,
            role: membership.role,
        };
    },
});

export const createInvite = mutation({
    args: {
        workspace_id: v.id('workspaces'),
        email: v.string(),
        role: v.union(v.literal('owner'), v.literal('editor'), v.literal('viewer')),
        token_hash: v.string(),
        expires_at: v.number(),
    },
    handler: async (ctx, args) => {
        const { userId } = await requireWorkspaceRole(ctx, args.workspace_id, new Set(['owner']));
        if (!userId) throw new Error('Forbidden');

        const now = Date.now();
        const inviteId = await ctx.db.insert('auth_invites', {
            workspace_id: args.workspace_id,
            email: normalizeEmail(args.email),
            role: args.role,
            status: 'pending',
            invited_by_user_id: userId,
            token_hash: args.token_hash,
            expires_at: args.expires_at,
            created_at: now,
            updated_at: now,
        });
        return { invite_id: inviteId };
    },
});

export const listInvites = query({
    args: {
        workspace_id: v.id('workspaces'),
        status: v.optional(
            v.union(v.literal('pending'), v.literal('accepted'), v.literal('revoked'), v.literal('expired'))
        ),
        limit: v.optional(v.number()),
    },
    handler: async (ctx, args) => {
        await requireWorkspaceRole(ctx, args.workspace_id, new Set(['owner']));
        return listWorkspaceInvites(ctx, args);
    },
});

export const listInvitesInternal = internalQuery({
    args: {
        workspace_id: v.id('workspaces'),
        status: v.optional(
            v.union(v.literal('pending'), v.literal('accepted'), v.literal('revoked'), v.literal('expired'))
        ),
        limit: v.optional(v.number()),
    },
    handler: async (ctx, args) => listWorkspaceInvites(ctx, args),
});

export const validateInviteInternal = internalQuery({
    args: {
        workspace_id: v.id('workspaces'),
        email: v.string(),
        token_hash: v.string(),
    },
    handler: async (ctx, args) => {
        const workspace = await ctx.db.get(args.workspace_id);
        if (!workspace || workspace.deleted === true) {
            return { ok: false as const, reason: 'not_found' as const };
        }
        const invite = await findInviteByTokenHash(
            ctx,
            args.workspace_id,
            args.token_hash
        );
        const result = validateInviteRecord(invite, args.email, Date.now());
        if (!result.ok) return result;
        return { ok: true as const, role: result.role };
    },
});

export const acceptInviteAndProvisionUser = internalMutation({
    args: {
        provider: v.string(),
        provider_user_id: v.string(),
        email: v.string(),
        name: v.optional(v.string()),
        workspace_id: v.id('workspaces'),
        token_hash: v.string(),
        personal_workspace: v.optional(v.boolean()),
    },
    handler: async (ctx, args) => {
        const workspace = await ctx.db.get(args.workspace_id);
        if (!workspace || workspace.deleted === true) {
            return { ok: false as const, reason: 'not_found' as const };
        }
        const identity = await requireCallerSubject(
            ctx,
            {
                provider: args.provider,
                providerUserId: args.provider_user_id,
            },
            { allowTrustedServer: true }
        );
        const identityEmail = typeof identity.email === 'string'
            ? normalizeEmail(identity.email)
            : '';
        const email = normalizeEmail(args.email);
        if (!identityEmail || identityEmail !== email) {
            throw new Error('Forbidden');
        }

        const now = Date.now();
        const invite = await findInviteByTokenHash(
            ctx,
            args.workspace_id,
            args.token_hash
        );
        const validation = validateInviteRecord(invite, email, now);
        if (!validation.ok) return validation;

        const authAccount = await ctx.db
            .query('auth_accounts')
            .withIndex('by_provider', (q) =>
                q.eq('provider', args.provider).eq('provider_user_id', args.provider_user_id)
            )
            .first();
        let userId: Id<'users'>;
        let createdUser = false;
        if (authAccount) {
            userId = authAccount.user_id;
        } else {
            userId = await ctx.db.insert('users', {
                email,
                normalized_email: email,
                display_name: args.name,
                created_at: now,
            });
            await ctx.db.insert('auth_accounts', {
                user_id: userId,
                provider: args.provider,
                provider_user_id: args.provider_user_id,
                created_at: now,
            });
            createdUser = true;
        }

        let personalWorkspace: { workspaceId: Id<'workspaces'>; workspaceName: string } | undefined;
        if (args.personal_workspace) {
            const active = authAccount ? (await ctx.db.get(userId))?.active_workspace_id : undefined;
            const current = active ? await ctx.db.get(active) : null;
            const membership = current && !current.deleted ? await ctx.db.query('workspace_members')
                .withIndex('by_workspace_user', q => q.eq('workspace_id', current._id).eq('user_id', userId)).first() : null;
            if (!membership) {
                const name = 'My Workspace';
                const id = await ctx.db.insert('workspaces', { name, owner_user_id: userId, created_at: now });
                await ctx.db.insert('workspace_members', { workspace_id: id, user_id: userId, role: 'owner', created_at: now });
                await ctx.db.patch(userId, { active_workspace_id: id });
                personalWorkspace = { workspaceId: id, workspaceName: name };
            }
        } else {
            await ctx.db.patch(userId, { active_workspace_id: args.workspace_id });
        }
        const existingMembership = await ctx.db
            .query('workspace_members')
            .withIndex('by_workspace_user', (q) =>
                q.eq('workspace_id', args.workspace_id).eq('user_id', userId)
            )
            .first();
        if (existingMembership) {
            await ctx.db.patch(existingMembership._id, { role: validation.role });
        } else {
            await ctx.db.insert('workspace_members', {
                workspace_id: args.workspace_id,
                user_id: userId,
                role: validation.role,
                created_at: now,
            });
        }

        await ctx.db.patch(validation.invite._id, {
            status: 'accepted',
            accepted_at: now,
            accepted_user_id: userId,
            updated_at: now,
        });

        return {
            ok: true as const,
            user_id: userId,
            role: validation.role,
            createdUser,
            ...(personalWorkspace ? { personalWorkspace } : {}),
        };
    },
});

export const revokeInvite = mutation({
    args: {
        workspace_id: v.id('workspaces'),
        invite_id: v.id('auth_invites'),
    },
    handler: async (ctx, args) => {
        await requireWorkspaceRole(ctx, args.workspace_id, new Set(['owner']));

        const now = Date.now();
        const invite = await ctx.db.get(args.invite_id);
        if (!invite || invite.workspace_id !== args.workspace_id) {
            throw new Error('Invite not found');
        }
        if (invite.status !== 'pending') {
            return { ok: true };
        }
        await ctx.db.patch(args.invite_id, {
            status: 'revoked',
            revoked_at: now,
            updated_at: now,
        });
        return { ok: true };
    },
});

export const consumeInvite = mutation({
    args: {
        workspace_id: v.id('workspaces'),
        email: v.string(),
        token_hash: v.string(),
    },
    handler: async (ctx, args) => {
        const workspace = await ctx.db.get(args.workspace_id);
        if (!workspace || workspace.deleted === true) {
            return { ok: false as const, reason: 'not_found' as const };
        }
        const now = Date.now();
        await markExpiredInvites(ctx, args.workspace_id, now);
        const email = normalizeEmail(args.email);
        const acceptedUserId = await requireInviteAcceptance(ctx, email);

        const candidates = await ctx.db
            .query('auth_invites')
            .withIndex('by_workspace_email_status', (q) =>
                q.eq('workspace_id', args.workspace_id).eq('email', email)
            )
            .collect();

        const invite = candidates
            .filter((row) => row.status === 'pending')
            .sort((a, b) => a.created_at - b.created_at)[0];

        if (!invite) {
            return { ok: false as const, reason: 'not_found' as const };
        }
        if (invite.expires_at <= now) {
            await ctx.db.patch(invite._id, { status: 'expired', updated_at: now });
            return { ok: false as const, reason: 'expired' as const };
        }
        if (invite.token_hash !== args.token_hash) {
            return { ok: false as const, reason: 'token_mismatch' as const };
        }

        await ctx.db.patch(invite._id, {
            status: 'accepted',
            accepted_at: now,
            accepted_user_id: acceptedUserId,
            updated_at: now,
        });

        const existingMembership = await ctx.db
            .query('workspace_members')
            .withIndex('by_workspace_user', (q) =>
                q.eq('workspace_id', args.workspace_id).eq('user_id', acceptedUserId)
            )
            .first();

        if (existingMembership) {
            await ctx.db.patch(existingMembership._id, { role: invite.role });
        } else {
            await ctx.db.insert('workspace_members', {
                workspace_id: args.workspace_id,
                user_id: acceptedUserId,
                role: invite.role,
                created_at: now,
            });
        }

        await ctx.db.patch(acceptedUserId, {
            active_workspace_id: args.workspace_id,
        });

        return { ok: true as const, role: invite.role };
    },
});


// Signup invitations are internal-only and require the existing SSR admin bridge.
async function requireSignupServer(ctx: MutationCtx | QueryCtx) {
    const identity = await ctx.auth.getUserIdentity();
    if (!identity || !isTrustedServerIdentity(identity)) throw new Error('Forbidden');
    return identity;
}
async function cleanupSignupInvites(ctx: MutationCtx) {
    const rows = await ctx.db.query('signup_invites').withIndex('by_retention', q => q.lt('retain_until', Date.now())).take(100);
    for (const row of rows) await ctx.db.delete(row._id);
}
async function signupInvite(ctx: MutationCtx | QueryCtx, id: string) {
    return ctx.db.query('signup_invites').withIndex('by_invite_id', (q: any) => q.eq('id', id)).unique();
}
function checkSignupInvite(invite: any, email: string, hash: string) {
    if (!invite) return { ok: false as const, reason: 'not_found' as const };
    if (invite.token_hash !== hash) return { ok: false as const, reason: 'token_mismatch' as const };
    if (invite.email !== normalizeEmail(email)) return { ok: false as const, reason: 'email_mismatch' as const };
    if (invite.status === 'accepted') return { ok: false as const, reason: 'already_used' as const };
    if (invite.status === 'revoked') return { ok: false as const, reason: 'revoked' as const };
    if (invite.expires_at <= Date.now()) return { ok: false as const, reason: 'expired' as const };
    return { ok: true as const };
}
// Missing index values are the persistent migration queue. Each transaction
// handles at most 100 legacy rows, so interruptions and concurrent callers can
// resume without rescanning migrated users or retaining an in-memory cursor.
export const backfillSignupInviteEmails = internalMutation({
    args: {},
    handler: async (ctx) => {
        await requireSignupServer(ctx);
        const users = await ctx.db.query('users')
            .withIndex('by_normalized_email', q => q.eq('normalized_email', undefined))
            .take(100);
        for (const user of users) {
            await ctx.db.patch(user._id, { normalized_email: normalizeEmail(user.email ?? '') });
        }
        return { done: users.length < 100, updated: users.length };
    },
});

export const createSignupInvite = internalMutation({
    args: { id: v.string(), email: v.string(), token_hash: v.string(), expires_at: v.number(), created_by_admin: v.string() },
    handler: async (ctx, args) => {
        await requireSignupServer(ctx);
        await cleanupSignupInvites(ctx);
        if (await signupInvite(ctx, args.id) || await ctx.db.query('signup_invites').withIndex('by_token_hash', q => q.eq('token_hash', args.token_hash)).first()) throw new Error('Invitation already exists');
        await ctx.db.insert('signup_invites', { ...args, email: normalizeEmail(args.email), status: 'pending', created_at: Date.now(), retain_until: args.expires_at + 90 * 86400_000 });
        return { id: args.id };
    },
});
export const findSignupInviteByTokenHash = internalQuery({
    args: { token_hash: v.string() },
    handler: async (ctx, args) => {
        await requireSignupServer(ctx);
        const row = await ctx.db.query('signup_invites').withIndex('by_token_hash', q => q.eq('token_hash', args.token_hash)).unique();
        return row?.status === 'pending' ? { id: row.id, email: row.email, expires_at: row.expires_at } : null;
    },
});
export const listSignupInvites = internalMutation({
    args: { limit: v.number(), cursor: v.optional(v.string()) },
    handler: async (ctx, args) => {
        await requireSignupServer(ctx);
        await cleanupSignupInvites(ctx);
        let page;
        try {
            page = await ctx.db.query('signup_invites').withIndex('by_created').order('desc')
                .paginate({ numItems: Math.max(1, Math.min(100, Math.trunc(args.limit))), cursor: args.cursor ?? null });
        } catch (error) {
            // Malformed cursors fail during decoding; query-mismatched cursors
            // use the system error recognized by Convex's pagination client.
            if (
                (error instanceof ConvexError && typeof error.data === 'object' &&
                    error.data?.isConvexSystemError === true && error.data?.paginationError === 'InvalidCursor') ||
                (error instanceof Error && (error.message === 'Failed to parse cursor' || error.message.includes('InvalidCursor')))
            ) {
                throw new ConvexError({ code: 'invalid_signup_invite_cursor' });
            }
            throw error;
        }
        return { invites: page.page.map(row => ({
            id: row.id, email: row.email, status: row.status === 'pending' && row.expires_at <= Date.now() ? 'expired' : row.status,
            expires_at: row.expires_at, created_at: row.created_at, created_by_admin: row.created_by_admin,
            revoked_at: row.revoked_at, accepted_at: row.accepted_at, user_id: row.user_id, workspace_id: row.workspace_id,
        })), next_cursor: page.isDone ? null : page.continueCursor };
    },
});
export const revokeSignupInvite = internalMutation({
    args: { id: v.string() },
    handler: async (ctx, args) => {
        await requireSignupServer(ctx);
        const row = await signupInvite(ctx, args.id);
        if (!row) return { ok: false as const, reason: 'not_found' as const };
        if (row.status !== 'pending' || row.expires_at <= Date.now()) return { ok: false as const, reason: 'already_used' as const };
        const now = Date.now();
        await ctx.db.patch(row._id, { status: 'revoked', revoked_at: now, retain_until: now + 90 * 86400_000 });
        return { ok: true as const };
    },
});
export const validateSignupInvite = internalQuery({
    args: { id: v.string(), email: v.string(), token_hash: v.string() },
    handler: async (ctx, args) => {
        await requireSignupServer(ctx);
        return checkSignupInvite(await signupInvite(ctx, args.id), args.email, args.token_hash);
    },
});
export const acceptSignupInviteAndProvisionUser = internalMutation({
    args: { invite_id: v.string(), token_hash: v.string(), provider: v.string(), provider_user_id: v.string(), email: v.string(), display_name: v.optional(v.string()) },
    handler: async (ctx, args) => {
        const identity = await requireSignupServer(ctx);
        await requireCallerSubject(ctx, { provider: args.provider, providerUserId: args.provider_user_id });
        const email = normalizeEmail(args.email);
        if (typeof identity.email !== 'string' || normalizeEmail(identity.email) !== email) throw new Error('Forbidden');
        const row = await signupInvite(ctx, args.invite_id);
        if (row?.status === 'accepted' && row.token_hash === args.token_hash && row.email === email
            && row.accepted_provider === args.provider && row.accepted_provider_user_id === args.provider_user_id) {
            return { ok: true as const, user_id: row.user_id!, workspace_id: row.workspace_id!, workspace_name: 'My Workspace', created: false };
        }
        const check = checkSignupInvite(row, email, args.token_hash);
        if (!check.ok) return check;
        const mapped = await ctx.db.query('auth_accounts').withIndex('by_provider', q => q.eq('provider', args.provider).eq('provider_user_id', args.provider_user_id)).first();
        // Refuse partial migration rather than overlooking a legacy address.
        // The provider completes bounded backfill transactions before this call.
        const unindexed = await ctx.db.query('users')
            .withIndex('by_normalized_email', q => q.eq('normalized_email', undefined)).first();
        if (unindexed) throw new Error('Signup email index requires backfill');
        const existing = await ctx.db.query('users').withIndex('by_normalized_email', q => q.eq('normalized_email', email)).first();
        if (mapped || existing) return { ok: false as const, reason: 'account_exists' as const };
        const now = Date.now();
        const userId = await ctx.db.insert('users', { email, normalized_email: email, display_name: args.display_name, created_at: now });
        await ctx.db.insert('auth_accounts', { user_id: userId, provider: args.provider, provider_user_id: args.provider_user_id, created_at: now });
        const workspaceId = await ctx.db.insert('workspaces', { name: 'My Workspace', owner_user_id: userId, created_at: now });
        await ctx.db.insert('workspace_members', { workspace_id: workspaceId, user_id: userId, role: 'owner', created_at: now });
        await ctx.db.patch(userId, { active_workspace_id: workspaceId });
        await ctx.db.patch(row!._id, { status: 'accepted', accepted_at: now, user_id: userId, workspace_id: workspaceId,
            accepted_provider: args.provider, accepted_provider_user_id: args.provider_user_id, retain_until: now + 90 * 86400_000 });
        return { ok: true as const, user_id: userId, workspace_id: workspaceId, workspace_name: 'My Workspace', created: true };
    },
});
