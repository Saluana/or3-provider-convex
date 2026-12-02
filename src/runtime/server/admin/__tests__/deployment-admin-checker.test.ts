import { beforeEach, describe, expect, it, vi } from 'vitest';

const queryMock = vi.hoisted(() => vi.fn());
const getAdminConvexClientMock = vi.hoisted(() =>
    vi.fn(() => ({ query: queryMock }))
);

vi.mock('../../auth/convex-auth-workspace-store', () => ({
    getAdminConvexClient: getAdminConvexClientMock,
}));

vi.mock('../../../utils/convex-api', () => ({
    convexInternalApi: { admin: { isAdmin: 'admin.isAdmin' } },
}));

import { ConvexDeploymentAdminChecker } from '../deployment-admin-checker';

describe('ConvexDeploymentAdminChecker', () => {
    beforeEach(() => {
        queryMock.mockReset();
        getAdminConvexClientMock.mockClear();
    });

    it('uses the subject-bound admin client for identity lookup', async () => {
        queryMock.mockResolvedValueOnce(true);

        await expect(
            new ConvexDeploymentAdminChecker().checkDeploymentAdmin('subject-1', 'clerk')
        ).resolves.toBe(true);

        expect(getAdminConvexClientMock).toHaveBeenCalledWith('clerk', 'subject-1');
        expect(queryMock).toHaveBeenCalledExactlyOnceWith('admin.isAdmin', {});
    });

    it('fails closed when the subject has no internal mapping', async () => {
        queryMock.mockResolvedValueOnce(false);

        await expect(
            new ConvexDeploymentAdminChecker().checkDeploymentAdmin('missing', 'clerk')
        ).resolves.toBe(false);
        expect(queryMock).toHaveBeenCalledTimes(1);
    });
});
