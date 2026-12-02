/**
 * @module or3-provider-convex/runtime/server/admin/deployment-admin-checker
 *
 * Purpose:
 * Convex-backed deployment admin checker.
 */
import type { DeploymentAdminChecker } from '~~/server/auth/deployment-admin';
import { convexInternalApi as internalApi } from '../../utils/convex-api';
import { getAdminConvexClient } from '../auth/convex-auth-workspace-store';

export class ConvexDeploymentAdminChecker implements DeploymentAdminChecker {
    async checkDeploymentAdmin(
        providerUserId: string,
        provider: string
    ): Promise<boolean> {
        try {
            const convex = getAdminConvexClient(provider, providerUserId);

            return await convex.query(internalApi.admin.isAdmin, {});
        } catch {
            return false;
        }
    }
}

export function createConvexDeploymentAdminChecker(): DeploymentAdminChecker {
    return new ConvexDeploymentAdminChecker();
}
