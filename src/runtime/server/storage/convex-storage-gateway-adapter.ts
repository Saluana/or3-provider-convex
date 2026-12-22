import { templateMedia } from '../admin/stores/workspace-templates';
/**
 * @module server/storage/gateway/impls/convex-storage-gateway-adapter.ts
 *
 * Purpose:
 * Convex implementation of StorageGatewayAdapter.
 *
 * DO NOT import this file directly in core. Use getActiveStorageGatewayAdapter()
 * after the Convex provider package registers the adapter.
 */
import type { H3Event } from 'h3';
import { createError, setResponseHeader } from 'h3';
import { z } from 'zod';
import { useRuntimeConfig } from '#imports';
import type {
    StorageGatewayAdapter,
    PresignUploadRequest,
    PresignUploadResponse,
    PresignDownloadRequest,
    PresignDownloadResponse,
    DeleteObjectRequest,
} from '~~/server/storage/gateway/types';
import { ConvexError, type GenericId as Id } from 'convex/values';
import { convexApi as api, convexInternalApi as internalApi } from '../../utils/convex-api';
import {
    buildGatewayAdminIdentity,
    getConvexAdminGatewayClient,
} from '../utils/convex-gateway';
import { resolveConvexAuthProvider } from '../utils/provider-compat';
import { resolvePresignExpiresAt } from '~~/server/utils/storage/presign-expiry';
import { resolveSessionContext } from '~~/server/auth/session';
import { createConvexDownloadUrl, readConvexBackupFile, readConvexChatAttachment } from './convex-download';

const CommitInputSchema = z.object({
    workspace_id: z.string().min(1),
    intent_id: z.string().min(1),
    hash: z.string().min(1),
    storage_id: z.string().min(1),
    storage_provider_id: z.string().min(1),
    mime_type: z.string().min(1),
    size_bytes: z.number().int().nonnegative(),
    name: z.string().min(1),
    kind: z.enum(['image', 'pdf', 'file']),
    width: z.number().int().positive().optional(),
    height: z.number().int().positive().optional(),
    page_count: z.number().int().positive().optional(),
});

const GcInputSchema = z.object({
    workspace_id: z.string().min(1),
    retention_seconds: z.number().int().nonnegative(),
    limit: z.number().int().positive().optional(),
});

function toWorkspaceId(workspaceId: string): Id<'workspaces'> {
    if (!workspaceId.trim()) {
        throw createError({ statusCode: 400, statusMessage: 'workspace_id is required' });
    }
    return workspaceId as Id<'workspaces'>;
}

function toStorageId(storageId: string): Id<'_storage'> {
    if (!storageId.trim()) {
        throw createError({ statusCode: 400, statusMessage: 'storage_id is required' });
    }
    return storageId as Id<'_storage'>;
}

async function getStorageGatewayClient(event: H3Event) {
    // Native writes are host-internal so browser JWTs cannot bypass the host's
    // quota, file policy, or administration guards.
    const session = await resolveSessionContext(event);
    if (!session.authenticated || !session.user?.id || !session.provider || !session.providerUserId) {
        throw createError({ statusCode: 401, statusMessage: 'Unauthorized' });
    }
    const config = useRuntimeConfig(event);
    const adminKey = config.sync?.convexAdminKey;
    if (!adminKey) {
        throw createError({ statusCode: 503, statusMessage: 'Convex storage writes require the server admin key' });
    }

    return getConvexAdminGatewayClient(
        event,
        adminKey,
        buildGatewayAdminIdentity(
            resolveConvexAuthProvider(session.provider),
            session.providerUserId
        )
    );
}

/**
 * Convex-backed StorageGatewayAdapter implementation.
 *
 * Implementation:
 * - Uses Convex HTTP client for server-side queries/mutations
 * - Uses session-bound admin calls for native storage writes
 * - Maps types between gateway interface and Convex API
 */
export class ConvexStorageGatewayAdapter implements StorageGatewayAdapter {
    readonly templateMedia = templateMedia;
    id = 'convex';
    readonly atomicUploadQuota = 'retained-v1' as const;
    deletionCoordination = { version: 1 as const, syncProviderId: 'convex' };

    async presignUpload(event: H3Event, input: PresignUploadRequest): Promise<PresignUploadResponse> {
        const client = await getStorageGatewayClient(event);
        const reserve = async () => {
            try {
                return await client.mutation(internalApi.storage.generateUploadUrl, {
                    workspace_id: toWorkspaceId(input.workspaceId), hash: input.hash,
                    mime_type: input.mimeType, size_bytes: input.sizeBytes,
                    workspace_quota_bytes: input.workspaceQuotaBytes,
                });
            } catch (error) {
                if (error instanceof ConvexError && error.data === 'Workspace storage quota exceeded') {
                    throw createError({ statusCode: 413, statusMessage: 'Workspace storage quota exceeded' });
                }
                throw error;
            }
        };
        let result = await reserve();

        // Persist bounded migration pages before retrying. Never issue an
        // upload authority while existing retained bytes remain unaccounted.
        for (let page = 1; result.quotaInitializing && page < 8; page++) {
            result = await reserve();
        }
        if (result.quotaInitializing) {
            setResponseHeader(event, 'Retry-After', 1);
            throw createError({ statusCode: 503, statusMessage: 'Storage quota upgrade in progress. Retry shortly.' });
        }
        if (input.workspaceQuotaBytes !== undefined && result.quotaVersion !== 'retained-v1') {
            throw createError({ statusCode: 503, statusMessage: 'Update the Convex scaffold to enforce retained storage quotas.' });
        }

        if (typeof result.intentId !== 'string' || !result.intentId) {
            throw createError({ statusCode: 502, statusMessage: 'Convex did not persist an upload intent' });
        }

        const expiresAt = resolvePresignExpiresAt(result);

        return {
            url: result.uploadUrl,
            expiresAt,
            intentId: result.intentId,
        };
    }

    async presignDownload(event: H3Event, input: PresignDownloadRequest): Promise<PresignDownloadResponse> {
        return createConvexDownloadUrl(event, input);
    }

    readonly readChatAttachment = readConvexChatAttachment;

    async readBackupFile(event: H3Event, input: { workspaceId: string; hash: string; storageId: string; signal?: AbortSignal }): Promise<Response> {
        return readConvexBackupFile(event, input);
    }

    async commit(event: H3Event, input: unknown): Promise<void> {
        const client = await getStorageGatewayClient(event);
        const parsed = CommitInputSchema.safeParse(input);
        if (!parsed.success) {
            throw createError({ statusCode: 400, statusMessage: 'Invalid commit payload' });
        }
        const commitInput = parsed.data;

        await client.mutation(internalApi.storage.commitUpload, {
            workspace_id: toWorkspaceId(commitInput.workspace_id),
            intent_id: commitInput.intent_id as Id<'upload_intents'>,
            hash: commitInput.hash,
            storage_id: toStorageId(commitInput.storage_id),
            storage_provider_id: commitInput.storage_provider_id,
            mime_type: commitInput.mime_type,
            size_bytes: commitInput.size_bytes,
            name: commitInput.name,
            kind: commitInput.kind,
            width: commitInput.width,
            height: commitInput.height,
            page_count: commitInput.page_count,
        });
    }

    private async requireDeletionProtocol(client: Awaited<ReturnType<typeof getStorageGatewayClient>>, workspaceId: string) {
        try {
            const capability = await client.query(api.storage.deletionCapability, { workspace_id: toWorkspaceId(workspaceId) });
            if (capability?.version !== 1) throw new Error('Unsupported deletion protocol');
        } catch {
            throw createError({ statusCode: 503, statusMessage: 'Convex backend deletion coordination is unavailable. Update the provider scaffold.' });
        }
    }
    async deleteObject(event: H3Event, input: DeleteObjectRequest): Promise<void> {
        const client = await getStorageGatewayClient(event);
        await this.requireDeletionProtocol(client, input.workspaceId);
        await client.mutation(internalApi.storage.deleteObject, {
            workspace_id: toWorkspaceId(input.workspaceId),
            hash: input.hash,
            storage_id: input.storageId
                ? toStorageId(input.storageId)
                : undefined,
        });
    }

    async gc(event: H3Event, input: unknown): Promise<unknown> {
        const client = await getStorageGatewayClient(event);
        const parsed = GcInputSchema.safeParse(input);
        if (!parsed.success) {
            throw createError({ statusCode: 400, statusMessage: 'Invalid gc payload' });
        }
        const gcInput = parsed.data;
        await this.requireDeletionProtocol(client, gcInput.workspace_id);
        const result = await client.mutation(internalApi.storage.gcDeletedFiles, {
            workspace_id: toWorkspaceId(gcInput.workspace_id),
            retention_seconds: gcInput.retention_seconds,
            limit: gcInput.limit,
        });

        return { deleted_count: result.deletedCount };
    }
}

/**
 * Factory function for creating Convex StorageGatewayAdapter instances.
 */
export function createConvexStorageGatewayAdapter(): StorageGatewayAdapter {
    return new ConvexStorageGatewayAdapter();
}
