import { beforeEach, it, vi, expect } from 'vitest';

const host = vi.hoisted(() => ({
    config: { auth: { enabled: true }, sync: { provider: 'convex' }, public: { sync: { provider: 'convex' } } },
    registerInboxStore: vi.fn(), async: true,
}));
vi.mock('#imports', () => ({ useRuntimeConfig: () => host.config }));
vi.mock('nitropack/runtime/plugin', () => ({ defineNitroPlugin: (plugin: () => void) => plugin() }));
vi.mock('~~/server/mcp/store', () => ({
    get supportsAsyncInboxStore() { return host.async; },
    registerInboxStore: host.registerInboxStore,
}));
vi.mock('../../utils/convex-client', () => ({ getConvexClient: vi.fn() }));

beforeEach(() => {
    vi.resetModules();
    host.registerInboxStore.mockReset();
});
it.each([
    [true, true, 'convex', 1],
    [true, true, '', 1],
    [true, false, 'convex', 0],
    [false, true, 'convex', 0],
    [true, true, 'sqlite', 0],
] as const)('requires async host %s, auth %s and provider "%s"', async (supported, enabled, provider, count) => {
    host.async = supported;
    host.config.auth.enabled = enabled;
    host.config.sync.provider = provider;
    await import('../register-inbox');
    expect(host.registerInboxStore).toHaveBeenCalledTimes(count);
    if (count) {
        const registration = host.registerInboxStore.mock.calls[0]![0];
        expect(registration.id).toBe('convex');
        expect(registration.create().version).toBe(1);
    }
});
