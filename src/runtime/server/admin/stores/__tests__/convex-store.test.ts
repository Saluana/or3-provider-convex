import { describe, it, expect, vi, beforeEach } from 'vitest';

const getAdminConvexClient = vi.hoisted(() => vi.fn());
vi.mock('../../../auth/convex-auth-workspace-store', () => ({ getAdminConvexClient }));

const getConvexGatewayClient = vi.fn();
const getConvexAdminGatewayClient = vi.fn();
const useRuntimeConfig = vi.fn();
const resolveProviderToken = vi.fn<(...args: unknown[]) => Promise<string | null>>();
const listProviderTokenBrokerIds = vi.fn<() => string[]>();

vi.mock('../../../utils/convex-gateway', () => ({
    getConvexGatewayClient: (...args: any[]) => getConvexGatewayClient(...args),
    getConvexAdminGatewayClient: (...args: any[]) => getConvexAdminGatewayClient(...args),
}));

vi.mock('~~/server/auth/token-broker/resolve', () => ({
    resolveProviderToken: (...args: unknown[]) => resolveProviderToken(...args),
}));

vi.mock('~~/server/auth/token-broker/registry', () => ({
    listProviderTokenBrokerIds: () => listProviderTokenBrokerIds(),
}));

vi.mock('#imports', () => ({
    useRuntimeConfig: (...args: unknown[]) => useRuntimeConfig(...args),
}));

vi.mock('convex/server', () => ({
    anyApi: {
        admin: {
            compareAndSetWorkspaceSetting: 'admin.compareAndSetWorkspaceSetting',
            createWorkspace: 'admin.createWorkspace',
            ensureDeploymentAdmin: 'admin.ensureDeploymentAdmin',
            getWorkspace: 'admin.getWorkspace',
            getWorkspaceSetting: 'admin.getWorkspaceSetting',
            grantAdmin: 'admin.grantAdmin',
            isAdmin: 'admin.isAdmin',
            listAdmins: 'admin.listAdmins',
            listWorkspaceMembers: 'admin.listWorkspaceMembers',
            listWorkspaces: 'admin.listWorkspaces',
            removeWorkspaceMember: 'admin.removeWorkspaceMember',
            restoreWorkspace: 'admin.restoreWorkspace',
            revokeAdmin: 'admin.revokeAdmin',
            searchUsers: 'admin.searchUsers',
            setWorkspaceMemberRole: 'admin.setWorkspaceMemberRole',
            setWorkspaceSetting: 'admin.setWorkspaceSetting',
            softDeleteWorkspace: 'admin.softDeleteWorkspace',
            upsertWorkspaceMember: 'admin.upsertWorkspaceMember',
        },
        hostSettings: {
            compareAndSetHostSetting: 'hostSettings.compareAndSetHostSetting',
            getHostSetting: 'hostSettings.getHostSetting',
            getLegacyWorkspaceSetting: 'hostSettings.getLegacyWorkspaceSetting',
            setHostSetting: 'hostSettings.setHostSetting',
        },
    },
}));

vi.mock('~~/shared/cloud/provider-ids', () => ({
    CONVEX_JWT_TEMPLATE: 'convex',
    CONVEX_PROVIDER_ID: 'convex',
}));

vi.mock('~~/shared/cloud/admin-identity', () => ({
    ADMIN_IDENTITY_ISSUER: 'https://admin.or3.ai',
}));

describe('createConvexWorkspaceAccessStore', () => {
    beforeEach(() => {
        vi.clearAllMocks();
        getConvexGatewayClient.mockReset();
        getConvexAdminGatewayClient.mockReset();
        useRuntimeConfig.mockReset();
        resolveProviderToken.mockReset();
        listProviderTokenBrokerIds.mockReset();
    });

    it('uses admin key for super_admin without Clerk', async () => {
        useRuntimeConfig.mockReturnValue({
            auth: { provider: 'clerk' },
            sync: { convexAdminKey: 'admin-key', convexUrl: 'https://example.convex.cloud' },
        });
        getConvexAdminGatewayClient.mockReturnValue({
            query: vi.fn().mockResolvedValue([]),
        });
        resolveProviderToken.mockResolvedValue('clerk-token');
        listProviderTokenBrokerIds.mockReturnValue(['clerk']);

        const { createConvexWorkspaceAccessStore } = await import('../convex-store');
        const event = {
            context: {
                admin: { principal: { kind: 'super_admin', username: 'root' } },
            },
        } as any;

        const store = createConvexWorkspaceAccessStore(event);
        await store.listMembers({ workspaceId: 'workspaces:123' });

        expect(getConvexAdminGatewayClient).toHaveBeenCalledTimes(1);
        expect(resolveProviderToken).not.toHaveBeenCalled();
    });

    it('keeps a workspace dashboard usable for a bound owner without a browser token broker', async () => {
        useRuntimeConfig.mockReturnValue({ auth: { provider: 'basic-auth' }, sync: { convexAdminKey: 'admin-key' } });
        listProviderTokenBrokerIds.mockReturnValue([]);
        const rows = [{ userId: 'owner-id', role: 'owner' }];
        const query = vi.fn().mockResolvedValue(rows);
        getAdminConvexClient.mockReturnValue({ query });
        const event = { context: { admin: {
            principal: { kind: 'workspace_admin', userId: 'owner-id' },
            session: { authenticated: true, user: { id: 'owner-id' }, providerUserId: 'subject-owner', workspace: { id: 'ws' } },
        } } } as any;
        const { createConvexWorkspaceAccessStore } = await import('../convex-store');
        await expect(createConvexWorkspaceAccessStore(event).listMembers({ workspaceId: 'ws' })).resolves.toEqual(rows);
        expect(getAdminConvexClient).toHaveBeenCalledWith('basic-auth', 'subject-owner');
    });

    it('preserves signed Clerk enrollment for the operator’s linked account without authorizing other grant targets', async () => {
        useRuntimeConfig.mockReturnValue({ auth: { provider: 'clerk' }, sync: { convexAdminKey: '' }, admin: { auth: { jwtSecret: 'fixture' } } });
        listProviderTokenBrokerIds.mockReturnValue(['clerk']);
        resolveProviderToken.mockResolvedValue('fixture-token');
        const mutation = vi.fn().mockResolvedValue({ created: true });
        getConvexGatewayClient.mockReturnValue({ mutation });
        const event = { context: { admin: {
            principal: { kind: 'super_admin', username: 'operator' },
            session: { user: { id: 'linked-user' }, providerUserId: 'linked-subject' },
        } } } as any;
        const { createConvexAdminUserStore } = await import('../convex-store');
        const store = createConvexAdminUserStore(event);
        await store.grantAdmin({ userId: 'linked-user' });
        expect(mutation).toHaveBeenCalledExactlyOnceWith('admin.ensureDeploymentAdmin', {
            admin_username: 'operator', bridge_signature: expect.stringMatching(/^[a-f0-9]{64}$/),
        });
        await expect(store.grantAdmin({ userId: 'other-user' })).rejects.toMatchObject({ statusCode: 503 });
        expect(mutation).toHaveBeenCalledTimes(1);
    });

    it('uses the private host-settings compare-and-set without admin membership', async () => {
        useRuntimeConfig.mockReturnValue({
            auth: { provider: 'clerk' },
            sync: { convexAdminKey: 'admin-key', convexUrl: 'https://example.convex.cloud' },
        });
        const mutation = vi.fn().mockResolvedValue(true);
        getConvexAdminGatewayClient.mockReturnValue({ mutation });

        const { createConvexWorkspaceSettingsStore } = await import('../convex-store');
        // A normal workspace editor: no admin principal, no provider token.
        const event = { context: {} } as any;
        const store = createConvexWorkspaceSettingsStore(event);
        await expect(store.compareAndSet!('workspaces:123', 'setup', null, 'next')).resolves.toBe(true);
        expect(getConvexAdminGatewayClient).toHaveBeenCalledTimes(1);
        expect(resolveProviderToken).not.toHaveBeenCalled();
        expect(mutation).toHaveBeenCalledWith(
            'hostSettings.compareAndSetHostSetting',
            expect.objectContaining({ expected_value: null, value: 'next' })
        );
        const identity = getConvexAdminGatewayClient.mock.calls[0]?.[2];
        expect(identity).toMatchObject({ or3_server: true });
    });

    it('reads and writes private host settings and never touches the kv namespace', async () => {
        useRuntimeConfig.mockReturnValue({
            auth: { provider: 'clerk' },
            sync: { convexAdminKey: 'admin-key', convexUrl: 'https://example.convex.cloud' },
        });
        const query = vi.fn().mockResolvedValue('stored');
        const mutation = vi.fn().mockResolvedValue(undefined);
        getConvexAdminGatewayClient.mockReturnValue({ query, mutation });

        const { createConvexWorkspaceSettingsStore } = await import('../convex-store');
        const store = createConvexWorkspaceSettingsStore({ context: {} } as any);

        await expect(store.get('workspaces:123', 'plugins.enabled')).resolves.toBe('stored');
        expect(query).toHaveBeenCalledWith(
            'hostSettings.getHostSetting',
            expect.objectContaining({ key: 'plugins.enabled' })
        );
        await store.set('workspaces:123', 'plugins.enabled', '[]');
        expect(mutation).toHaveBeenCalledWith(
            'hostSettings.setHostSetting',
            expect.objectContaining({ key: 'plugins.enabled', value: '[]' })
        );
        await expect(store.getLegacy!('workspaces:123', 'plugins.enabled')).resolves.toBe('stored');
        expect(query).toHaveBeenCalledWith(
            'hostSettings.getLegacyWorkspaceSetting',
            expect.objectContaining({ key: 'plugins.enabled' })
        );
    });

    it('fails closed when no admin key is configured for private host settings', async () => {
        useRuntimeConfig.mockReturnValue({
            auth: { provider: 'clerk' },
            sync: { convexAdminKey: '', convexUrl: 'https://example.convex.cloud' },
        });

        const { createConvexWorkspaceSettingsStore } = await import('../convex-store');
        const store = createConvexWorkspaceSettingsStore({ context: {} } as any);
        await expect(store.get('workspaces:123', 'plugins.enabled')).rejects.toMatchObject({
            statusCode: 503,
        });
        expect(getConvexAdminGatewayClient).not.toHaveBeenCalled();
    });
});
