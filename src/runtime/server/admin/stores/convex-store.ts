/**
 * @module server/admin/stores/convex/convex-store.ts
 *
 * Purpose:
 * Provides a concrete implementation of the Admin Store interfaces using Convex
 * as the backend. This module handles the complexities of server-side
 * authentication and privileged data access.
 *
 * Administrative data calls use the deployment key and the authenticated
 * dashboard principal. The host authorizes each route and the backend checks
 * live grants and membership for workspace management. Private host settings
 * use a distinct server identity after their host route authorizes the action.
 */
import type { H3Event } from 'h3';
import { createError } from 'h3';
import { createHmac } from 'crypto';
import { convexApi as api, convexInternalApi as internalApi } from '../../../utils/convex-api';
import { getAdminConvexClient } from '../../auth/convex-auth-workspace-store';
import type { GenericId as Id } from 'convex/values';
import type {
    WorkspaceAccessStore,
    WorkspaceSettingsStore,
    AdminUserStore,
    WorkspaceSummary,
    AdminUserInfo,
} from '~~/server/admin/stores/types';
import {
    getConvexAdminGatewayClient,
    getConvexGatewayClient,
} from '../../utils/convex-gateway';
import { CONVEX_JWT_TEMPLATE, CONVEX_PROVIDER_ID } from '~~/shared/cloud/provider-ids';
import { ADMIN_IDENTITY_ISSUER } from '~~/shared/cloud/admin-identity';
import { useRuntimeConfig } from '#imports';
import { resolveProviderToken } from '~~/server/auth/token-broker/resolve';
import { listProviderTokenBrokerIds } from '~~/server/auth/token-broker/registry';

type AdminContextShape = {
    principal?: { kind?: string; username?: string; userId?: string };
    session?: { providerUserId?: string; user?: { id: string }; workspace?: { id: string } };
};

/**
 * Constructs a mock OIDC identity for super admins when using Convex Admin Keys.
 *
 * Internal utility.
 */
function buildAdminIdentity(username: string) {
    const normalized = username.trim() || 'super_admin';
    return {
        subject: normalized,
        issuer: ADMIN_IDENTITY_ISSUER,
        name: normalized,
        preferredUsername: normalized,
    };
}

// A super admin may explicitly enroll the linked Clerk account using the
// signed bridge. Its JWT and grant cannot authorize administrative data calls.
async function enrollLinkedClerkAccount(event: H3Event, providerUserId: string, adminUsername: string) {
    if (!listProviderTokenBrokerIds().includes('clerk')) {
        throw createError({ statusCode: 501, statusMessage: 'Clerk token broker is unavailable' });
    }
    const token = await resolveProviderToken(event, { providerId: CONVEX_PROVIDER_ID, template: CONVEX_JWT_TEMPLATE });
    if (!token) throw createError({ statusCode: 401, statusMessage: 'Missing authentication token' });
    const client = getConvexGatewayClient(event, token);
    const config = useRuntimeConfig(event);
    const secret = config.admin.auth.jwtSecret;
    if (!secret) {
        throw createError({
            statusCode: 500,
            statusMessage:
                'OR3_ADMIN_JWT_SECRET is required for super admin bridging',
        });
    }

    const bridgeSignature = createHmac('sha256', secret)
        .update(`or3-admin-bridge:${providerUserId}:${adminUsername}`)
        .digest('hex');

    try {
        await client.mutation(api.admin.ensureDeploymentAdmin, {
            bridge_signature: bridgeSignature,
            admin_username: adminUsername,
        });
    } catch (error) {
        throw createError({
            statusCode: 403,
            statusMessage:
                'Super admin bridging failed. Ensure OR3_ADMIN_JWT_SECRET is set in the Convex environment.',
            data: {
                original: error instanceof Error ? error.message : String(error),
            },
        });
    }
}

/**
 * Validate and convert a workspace ID string to Convex Id type.
 * Throws if the ID is empty/invalid.
 */
function validateWorkspaceId(id: string): Id<'workspaces'> {
    if (!id || typeof id !== 'string') {
        throw createError({
            statusCode: 400,
            statusMessage: 'Invalid workspace ID: must be a non-empty string',
        });
    }
    // Convex Ids are opaque strings; some deployments prefix with "workspaces:"
    return id as Id<'workspaces'>;
}

/**
 * Validate and convert a user ID string to Convex Id type.
 *
 * @throws 400 Error if the ID is malformed.
 * Internal utility.
 */
function validateUserId(id: string): Id<'users'> {
    if (!id || typeof id !== 'string') {
        throw createError({
            statusCode: 400,
            statusMessage: 'Invalid user ID: must be a non-empty string',
        });
    }
    // Convex Ids are opaque strings; some deployments prefix with "users:"
    return id as Id<'users'>;
}

function getConvexClientWithAuth(event: H3Event, workspaceId?: string) {
    const config = useRuntimeConfig(event);
    const admin = event.context.admin as AdminContextShape | undefined;
    const principal = admin?.principal;
    if (!principal) throw createError({ statusCode: 401, statusMessage: 'Dashboard authentication required' });
    const adminKey = config.sync.convexAdminKey?.trim();
    if (!adminKey) throw createError({ statusCode: 503, statusMessage: 'Convex admin key is required for dashboard operations' });
    if (principal.kind === 'super_admin') {
        return getConvexAdminGatewayClient(event, adminKey, buildAdminIdentity(principal.username || 'super_admin'));
    }
    if (principal.kind === 'workspace_admin' && workspaceId && workspaceId === admin?.session?.workspace?.id
        && principal.userId && principal.userId === admin.session.user?.id && admin.session.providerUserId) {
        return getAdminConvexClient(config.auth.provider, admin.session.providerUserId);
    }
    throw createError({ statusCode: 403, statusMessage: 'Forbidden' });
}

/**
 * Creates a WorkspaceAccessStore implemented for Convex.
 */
export function createConvexWorkspaceAccessStore(
    event: H3Event
): WorkspaceAccessStore & { upsertExistingMember: WorkspaceAccessStore['upsertMember'] } {
    async function upsertMember(input: {
        workspaceId: string;
        emailOrProviderId: string;
        role: 'owner' | 'editor' | 'viewer';
        provider?: string;
    }) {
        const { workspaceId, emailOrProviderId, role, provider } = input;
        const client = getConvexClientWithAuth(event, workspaceId);
        await client.mutation(internalApi.admin.upsertWorkspaceMember, {
            workspace_id: validateWorkspaceId(workspaceId),
            email_or_provider_id: emailOrProviderId,
            role,
            provider,
        });
    }

    return {
        async listMembers({ workspaceId }) {
            const client = getConvexClientWithAuth(event, workspaceId);
            return await client.query(internalApi.admin.listWorkspaceMembers, {
                workspace_id: validateWorkspaceId(workspaceId),
            });
        },
        upsertMember,
        upsertExistingMember: upsertMember,
        async setMemberRole({ workspaceId, userId, role }) {
            const client = getConvexClientWithAuth(event, workspaceId);
            await client.mutation(internalApi.admin.setWorkspaceMemberRole, {
                workspace_id: validateWorkspaceId(workspaceId),
                user_id: userId,
                role,
            });
        },
        async removeMember({ workspaceId, userId }) {
            const client = getConvexClientWithAuth(event, workspaceId);
            await client.mutation(internalApi.admin.removeWorkspaceMember, {
                workspace_id: validateWorkspaceId(workspaceId),
                user_id: userId,
            });
        },
        async listWorkspaces({ search, includeDeleted, page, perPage }) {
            const client = getConvexClientWithAuth(event);
            return await client.query(internalApi.admin.listWorkspaces, {
                search,
                include_deleted: includeDeleted,
                page,
                per_page: perPage,
            });
        },
        async getWorkspace({ workspaceId }) {
            const client = getConvexClientWithAuth(event, workspaceId);
            const result = await client.query(internalApi.admin.getWorkspace, {
                workspace_id: validateWorkspaceId(workspaceId),
            });
            return result as WorkspaceSummary | null;
        },
        async createWorkspace({ name, description, ownerUserId }) {
            const client = getConvexClientWithAuth(event);
            const result = await client.mutation(internalApi.admin.createWorkspace, {
                name,
                description,
                owner_user_id: validateUserId(ownerUserId),
            });
            return { workspaceId: result.workspace_id };
        },
        async softDeleteWorkspace({ workspaceId, deletedAt }) {
            const client = getConvexClientWithAuth(event);
            await client.mutation(internalApi.admin.softDeleteWorkspace, {
                workspace_id: validateWorkspaceId(workspaceId),
                deleted_at: deletedAt,
            });
        },
        async restoreWorkspace({ workspaceId }) {
            const client = getConvexClientWithAuth(event);
            await client.mutation(internalApi.admin.restoreWorkspace, {
                workspace_id: validateWorkspaceId(workspaceId),
            });
        },
        async searchUsers({ query, limit }) {
            const client = getConvexClientWithAuth(event);
            return await client.query(internalApi.admin.searchUsers, {
                query,
                limit,
            });
        },
    };
}

/**
 * Builds the trusted host-server identity used for private host settings.
 *
 * Host settings are server-mediated: the OR3 host route checks the business
 * authorization (`can()`), then storage primitives run with the deployment
 * admin key. Ordinary workspace users never need deployment-admin membership.
 */
function buildHostSettingsServerIdentity() {
    const issuer = 'https://or3.ai/auth/server';
    return {
        subject: 'or3-host-settings',
        issuer,
        tokenIdentifier: `${issuer}|or3-host-settings`,
        or3_server: true,
    };
}

/**
 * Resolves the admin-key client used for the private host-settings table.
 *
 * Constraints:
 * - Fails closed without `sync.convexAdminKey`; clients must never be able to
 *   reach host enforcement state with their own token.
 */
function getConvexHostSettingsClient(event: H3Event) {
    const config = useRuntimeConfig(event);
    const adminKey = config.sync.convexAdminKey?.trim();
    if (!adminKey) {
        throw createError({
            statusCode: 503,
            statusMessage:
                'Convex admin key is required for private workspace host settings',
        });
    }
    return getConvexAdminGatewayClient(
        event,
        adminKey,
        buildHostSettingsServerIdentity()
    );
}

/**
 * Creates a WorkspaceSettingsStore implemented for Convex.
 *
 * All access goes through the private `host_settings` table using a trusted
 * server identity, so a workspace editor's sync writes to the old `kv` table
 * can never change enforcement state, and ordinary plugin users do not need
 * deployment-admin membership.
 */
export function createConvexWorkspaceSettingsStore(
    event: H3Event
): WorkspaceSettingsStore {
    return {
        async get(workspaceId, key) {
            const client = getConvexHostSettingsClient(event);
            return await client.query(internalApi.hostSettings.getHostSetting, {
                workspace_id: validateWorkspaceId(workspaceId),
                key,
            });
        },
        async getLegacy(workspaceId, key) {
            const client = getConvexHostSettingsClient(event);
            return await client.query(internalApi.hostSettings.getLegacyWorkspaceSetting, {
                workspace_id: validateWorkspaceId(workspaceId),
                key,
            });
        },
        async set(workspaceId, key, value) {
            const client = getConvexHostSettingsClient(event);
            await client.mutation(internalApi.hostSettings.setHostSetting, {
                workspace_id: validateWorkspaceId(workspaceId),
                key,
                value,
            });
        },
        async compareAndSet(workspaceId, key, expectedValue, value) {
            const client = getConvexHostSettingsClient(event);
            return await client.mutation(internalApi.hostSettings.compareAndSetHostSetting, {
                workspace_id: validateWorkspaceId(workspaceId),
                key,
                expected_value: expectedValue,
                value,
            });
        },
    };
}

/**
 * Creates an AdminUserStore implemented for Convex.
 */
export function createConvexAdminUserStore(event: H3Event): AdminUserStore {
    return {
        async listAdmins(): Promise<AdminUserInfo[]> {
            const client = getConvexClientWithAuth(event);
            return await client.query(internalApi.admin.listAdmins, {});
        },
        async grantAdmin({ userId }) {
            const admin = event.context.admin as AdminContextShape | undefined;
            const config = useRuntimeConfig(event);
            const session = admin?.session;
            if (!config.sync.convexAdminKey?.trim() && config.auth.provider === 'clerk'
                && admin?.principal?.kind === 'super_admin' && admin.principal.username
                && session?.providerUserId && session.user?.id === userId) {
                await enrollLinkedClerkAccount(event, session.providerUserId, admin.principal.username);
                return;
            }
            const client = getConvexClientWithAuth(event);
            await client.mutation(internalApi.admin.grantAdmin, {
                user_id: validateUserId(userId),
            });
        },
        async revokeAdmin({ userId }) {
            const client = getConvexClientWithAuth(event);
            await client.mutation(internalApi.admin.revokeAdmin, {
                user_id: validateUserId(userId),
            });
        },
        async isAdmin({ userId }) {
            const client = getConvexClientWithAuth(event);
            return await client.query(internalApi.admin.isAdmin, {
                user_id: validateUserId(userId),
            });
        },
        async searchUsers({ query, limit }) {
            const client = getConvexClientWithAuth(event);
            return await client.query(internalApi.admin.searchUsers, {
                query,
                limit,
            });
        },
    };
}
