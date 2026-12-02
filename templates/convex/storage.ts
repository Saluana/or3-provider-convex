/**
 * @module convex/storage
 *
 * Purpose:
 * Manages file metadata and storage URLs for OR3 Cloud.
 * Blob bytes are stored in Convex storage while metadata is stored in `file_meta`.
 *
 * Behavior:
 * - Validates workspace membership for all operations
 * - Generates short-lived upload URLs
 * - Commits metadata and deduplicates by `hash`
 * - Keeps native download URLs in an internal server-only query
 * - Supports GC of deleted metadata and storage blobs
 *
 * Constraints:
 * - File size is capped at 100MB in `generateUploadUrl`
 * - `hash` is the canonical identifier and must be stable across devices
 *
 * Non-Goals:
 * - Streaming uploads or multipart coordination
 * - Per-file authorization beyond workspace membership
 */

import { makeFunctionReference } from 'convex/server';
import { ConvexError, v } from 'convex/values';
import { internalMutation, internalQuery, query, type MutationCtx, type QueryCtx } from './_generated/server';
import type { Id } from './_generated/dataModel';
import { getNativeStorageReceipt, claimStorageDeletion, releaseStorageDeletion } from './storageDeletion';
import { applyServerAuthoredOp } from './syncAuthoring';
import { requireActiveWorkspace } from './authz';
import { prepareStorageUsage, releaseCollectedStorage } from './storageUsage';

// ============================================================
// CONSTANTS
// ============================================================

/** Maximum file size in bytes (100MB) */
const MAX_FILE_SIZE_BYTES = 100 * 1024 * 1024;
const UPLOAD_INTENT_TTL_SECONDS = 15 * 60;
const MAX_GC_DELETE_LIMIT = 100;
const MAX_GC_CANDIDATE_SCAN = 500;
const MAX_GC_REFERENCE_ROWS_PER_TABLE = 500;

function normalizeHash(value: string): string {
    return value.replace(/^sha256:/i, '').trim().toLowerCase();
}

function normalizeMime(value: string): string {
    return value.split(';', 1)[0]?.trim().toLowerCase() || '';
}

function hexToBase64(hex: string): string {
    let binary = '';
    for (let i = 0; i < hex.length; i += 2) {
        binary += String.fromCharCode(Number.parseInt(hex.slice(i, i + 2), 16));
    }
    return btoa(binary);
}

function parseSerializedHashes(value: string | null | undefined): string[] | null {
    if (!value) return [];
    try {
        const parsed = JSON.parse(value) as unknown;
        if (!Array.isArray(parsed) || parsed.some((entry) => typeof entry !== 'string')) {
            return null;
        }
        return parsed.map((entry) => normalizeHash(entry as string));
    } catch {
        // Malformed canonical rows are treated conservatively as potentially
        // referenced; GC must never turn corrupt metadata into data loss.
        return null;
    }
}

async function loadCanonicalReferencedHashes(
    ctx: MutationCtx,
    workspaceId: Id<'workspaces'>,
    access: 'read' | 'write' = 'read'
): Promise<Set<string> | null> {
    const messages = await ctx.db
        .query('messages')
        .withIndex('by_workspace_id', (q) => q.eq('workspace_id', workspaceId))
        .take(MAX_GC_REFERENCE_ROWS_PER_TABLE + 1);
    if (messages.length > MAX_GC_REFERENCE_ROWS_PER_TABLE) return null;

    const posts = await ctx.db
        .query('posts')
        .withIndex('by_workspace_id', (q) => q.eq('workspace_id', workspaceId))
        .take(MAX_GC_REFERENCE_ROWS_PER_TABLE + 1);
    if (posts.length > MAX_GC_REFERENCE_ROWS_PER_TABLE) return null;
    const hashes = new Set<string>();
    for (const row of [...messages, ...posts]) {
        if (row.deleted) continue;
        const parsed = parseSerializedHashes(row.file_hashes);
        if (parsed === null) return null;
        for (const hash of parsed) hashes.add(hash);
    }
    return hashes;
}

function inferProviderFromIssuer(issuer: string | undefined): string {
    if (!issuer) return 'clerk';
    if (issuer.includes('clerk')) return 'clerk';
    const marker = '/auth/';
    const markerIndex = issuer.lastIndexOf(marker);
    if (markerIndex === -1) return 'clerk';
    const provider = issuer.slice(markerIndex + marker.length).trim();
    return provider || 'clerk';
}

// ============================================================
// HELPERS
// ============================================================

const nowSec = (): number => Math.floor(Date.now() / 1000);

/**
 * Internal authorization helper.
 *
 * Purpose:
 * Ensures the caller is authenticated and a member of the target workspace.
 */
async function verifyWorkspaceMembership(
    ctx: MutationCtx | QueryCtx,
    workspaceId: Id<'workspaces'>,
    access: 'read' | 'write' = 'read'
): Promise<Id<'users'>> {
    const identity = await ctx.auth.getUserIdentity();
    if (!identity) {
        throw new Error('Unauthorized: No identity');
    }
    await requireActiveWorkspace(ctx, workspaceId);
    const provider = inferProviderFromIssuer(identity.issuer);

    const authAccount = await ctx.db
        .query('auth_accounts')
        .withIndex('by_provider', (q: any) =>
            q.eq('provider', provider).eq('provider_user_id', identity.subject)
        )
        .first();

    if (!authAccount) {
        throw new Error('Unauthorized: No auth account');
    }

    const membership = await ctx.db
        .query('workspace_members')
        .withIndex('by_workspace_user', (q: any) =>
            q.eq('workspace_id', workspaceId).eq('user_id', authAccount.user_id)
        )
        .first();

    if (!membership || (access === 'write' && !['owner', 'editor'].includes(membership.role))) {
        throw new Error('Forbidden: Not a workspace member');
    }

    return authAccount.user_id;
}

/**
 * `storage.generateUploadUrl` (mutation)
 *
 * Purpose:
 * Returns a short-lived upload URL for Convex storage.
 *
 * Constraints:
 * - Enforces a 100MB size cap
 */
export const generateUploadUrl = internalMutation({
    args: {
        workspace_id: v.id('workspaces'),
        hash: v.string(),
        mime_type: v.string(),
        size_bytes: v.number(),
        workspace_quota_bytes: v.optional(v.number()),
    },
    handler: async (ctx, args) => {
        const userId = await verifyWorkspaceMembership(ctx, args.workspace_id, 'write');

        // Enforce file size limit
        if (!Number.isSafeInteger(args.size_bytes) || args.size_bytes < 0) {
            throw new Error('File size must be a nonnegative integer');
        }
        if (args.size_bytes > MAX_FILE_SIZE_BYTES) {
            throw new Error(
                `File size ${args.size_bytes} exceeds maximum allowed size of ${MAX_FILE_SIZE_BYTES} bytes (100MB)`
            );
        }

        const hash = normalizeHash(args.hash);
        if (!/^[0-9a-f]{64}$/.test(hash)) throw new Error('Invalid SHA-256 digest');
        const mimeType = normalizeMime(args.mime_type);
        if (!mimeType) throw new Error('Invalid MIME type');
        if (args.workspace_quota_bytes !== undefined &&
            (!Number.isSafeInteger(args.workspace_quota_bytes) || args.workspace_quota_bytes < 1)) {
            throw new Error('Invalid workspace quota');
        }
        const now = nowSec();
        const usage = await prepareStorageUsage(ctx, args.workspace_id);
        if (!usage.ready) return { quotaInitializing: true as const };
        const stored = await ctx.db.query('retained_storage').withIndex('by_workspace_hash', q =>
            q.eq('workspace_id', args.workspace_id).eq('hash', hash)).first();
        const activeIntents = await ctx.db.query('upload_intents')
            .withIndex('by_workspace_status_expiry', (q: any) =>
                q.eq('workspace_id', args.workspace_id).eq('status', 'active').gt('expires_at', now))
            .collect();
        // Charge content once while any unexpired intent can still commit it.
        // A historical per-intent delta cannot survive cancellation/expiry of
        // the first intent, or a later same-hash intent reserving more bytes.
        const reservations = new Map<string, number>();
        for (const intent of activeIntents) {
            if (intent.expires_at <= now) continue;
            if (!Number.isSafeInteger(intent.expires_at) ||
                !Number.isSafeInteger(intent.size_bytes) || intent.size_bytes < 0 ||
                !/^[0-9a-f]{64}$/.test(intent.hash)) {
                throw new Error('Invalid upload reservation');
            }
            reservations.set(intent.hash, Math.max(reservations.get(intent.hash) ?? 0, intent.size_bytes));
        }
        // Old metadata can understate a file's size. Reserve the increase
        // while counting duplicate holds and retained bytes only once.
        const reservedBytes = Math.max(0, args.size_bytes - Math.max(stored?.size_bytes ?? 0, reservations.get(hash) ?? 0));
        if (args.workspace_quota_bytes !== undefined) {
            const usedBytes = usage.used_bytes;
            let activeReservedBytes = 0;
            for (const [digest, size] of reservations) {
                const retained = digest === hash ? stored : await ctx.db.query('retained_storage')
                    .withIndex('by_workspace_hash', q => q.eq('workspace_id', args.workspace_id).eq('hash', digest)).first();
                activeReservedBytes += Math.max(0, size - (retained?.size_bytes ?? 0));
            }
            if (usedBytes + activeReservedBytes + reservedBytes > args.workspace_quota_bytes) {
                throw new ConvexError('Workspace storage quota exceeded');
            }
        }

        const uploadUrl = await ctx.storage.generateUploadUrl();
        const intentId = await ctx.db.insert('upload_intents', {
            workspace_id: args.workspace_id,
            user_id: userId,
            hash,
            mime_type: mimeType,
            size_bytes: args.size_bytes,
            reserved_bytes: reservedBytes,
            expires_at: now + UPLOAD_INTENT_TTL_SECONDS,
            status: 'active',
            created_at: now,
        });
        return { quotaVersion: 'retained-v1' as const, uploadUrl, intentId, expiresAt: (now + UPLOAD_INTENT_TTL_SECONDS) * 1000 };
    },
});

export const cancelUploadIntent = internalMutation({
    args: { workspace_id: v.id('workspaces'), intent_id: v.id('upload_intents') },
    handler: async (ctx, args) => {
        const userId = await verifyWorkspaceMembership(ctx, args.workspace_id, 'write');
        const intent = await ctx.db.get(args.intent_id);
        if (!intent || intent.workspace_id !== args.workspace_id || intent.user_id !== userId) {
            throw new Error('Upload intent not found');
        }
        if (intent.status !== 'active') throw new Error('Upload intent is not active');
        await ctx.db.patch(intent._id, { status: 'cancelled', cancelled_at: nowSec() });
    },
});

/**
 * `storage.commitUpload` (mutation)
 *
 * Purpose:
 * Persists file metadata and associates a Convex storage object.
 *
 * Behavior:
 * - If a record with the same `hash` exists, updates storage metadata only
 * - Otherwise inserts a new row with `ref_count = 1`
 * - Performs a small dedup sweep to resolve rare race duplicates
 */
export const commitUpload = internalMutation({
    args: {
        workspace_id: v.id('workspaces'),
        intent_id: v.id('upload_intents'),
        hash: v.string(),
        storage_id: v.id('_storage'),
        storage_provider_id: v.string(),
        mime_type: v.string(),
        size_bytes: v.number(),
        name: v.string(),
        kind: v.union(v.literal('image'), v.literal('pdf'), v.literal('file')),
        width: v.optional(v.number()),
        height: v.optional(v.number()),
        page_count: v.optional(v.number()),
    },
    handler: async (ctx, args) => {
        const userId = await verifyWorkspaceMembership(ctx, args.workspace_id, 'write');
        const intent = await ctx.db.get(args.intent_id);
        const hash = normalizeHash(args.hash);
        const mimeType = normalizeMime(args.mime_type);
        if (!intent || intent.workspace_id !== args.workspace_id || intent.user_id !== userId) {
            throw new Error('Upload intent not found');
        }
        if (intent.hash !== hash || intent.size_bytes !== args.size_bytes || intent.mime_type !== mimeType) {
            throw new Error('Upload metadata does not match intent');
        }
        if (intent.status === 'consumed') {
            if (intent.storage_id !== args.storage_id || intent.storage_provider_id !== args.storage_provider_id) {
                throw new Error('Upload metadata does not match committed intent');
            }
            // Receipt replay acknowledges the prior commit without changing
            // materialized metadata or releasing a later deletion claim.
            return;
        }
        if (intent.status !== 'active') throw new Error('Upload intent already consumed or cancelled');
        if (intent.expires_at <= nowSec()) throw new Error('Upload intent expired');
        const object = await ctx.db.system.get(args.storage_id);
        if (!object) throw new Error('Uploaded storage object not found');
        if (object.size !== intent.size_bytes || normalizeMime(object.contentType ?? '') !== intent.mime_type) {
            throw new Error('Uploaded object metadata does not match intent');
        }
        if (object.sha256 !== hexToBase64(intent.hash)) {
            throw new Error('Uploaded object digest does not match intent');
        }

        if (args.storage_provider_id && args.storage_provider_id !== 'convex') {
            throw new Error('Native storage cannot commit another storage provider');
        }
        const owner = await ctx.db.query('upload_intents').withIndex('by_storage_id', (q: any) =>
            q.eq('storage_id', args.storage_id)).first();
        if (owner && !await getNativeStorageReceipt(ctx, args.workspace_id, args.hash, args.storage_id)) {
            throw new Error('Storage object is committed to another workspace or hash');
        }
        // Pre-receipt originals cannot be claimed from another workspace's
        // metadata. This check only refuses a claim; metadata never grants one.
        const foreign = await ctx.db.query('file_meta').withIndex('by_storage_id', (q: any) =>
            q.eq('storage_id', args.storage_id))
            .filter((q: any) => q.neq(q.field('workspace_id'), args.workspace_id)).first();
        if (foreign) throw new Error('Storage object belongs to another workspace');
        const existing = await ctx.db.query('file_meta')
            .withIndex('by_workspace_hash', (q: any) =>
                q.eq('workspace_id', args.workspace_id).eq('hash', args.hash)).first();
        // syncAuthoring preserves a winning deletion while publishing verified
        // replacement bytes. Only an explicit canonical restore makes it live.
        // Receipt and canonical metadata commit atomically. Admission below
        // verifies this binding even for server-authored sync operations.
        await ctx.db.patch(intent._id, {
            status: 'consumed', storage_id: args.storage_id,
            storage_provider_id: args.storage_provider_id, consumed_at: nowSec(),
        });
        await releaseStorageDeletion(ctx, args.workspace_id, args.hash);
        if (existing) {
            await applyServerAuthoredOp(ctx, args.workspace_id, {
                table: 'file_meta',
                operation: 'put',
                pk: args.hash,
                payload: {
                    hash: args.hash,
                    name: existing.name,
                    mime_type: existing.mime_type,
                    kind: existing.kind,
                    size_bytes: object.size,
                    width: existing.width,
                    height: existing.height,
                    page_count: existing.page_count,
                    ref_count: existing.ref_count,
                    storage_id: args.storage_id,
                    storage_provider_id: args.storage_provider_id,
                    deleted: false,
                },
            });
            return;
        }

        await applyServerAuthoredOp(ctx, args.workspace_id, {
            table: 'file_meta',
            operation: 'put',
            pk: args.hash,
            payload: {
                hash: args.hash,
                name: args.name,
                mime_type: args.mime_type,
                kind: args.kind,
                size_bytes: args.size_bytes,
                width: args.width,
                height: args.height,
                page_count: args.page_count,
                ref_count: 1,
                storage_id: args.storage_id,
                storage_provider_id: args.storage_provider_id,
                deleted: false,
            },
        });

        // Cleanup any race condition duplicates (should be rare with .first() check above)
        // Use .take() instead of .collect() for safety
        const matches = await ctx.db
            .query('file_meta')
            .withIndex('by_workspace_hash', (q: any) =>
                q.eq('workspace_id', args.workspace_id).eq('hash', args.hash)
            )
            .take(10); // Limit to prevent abuse

        if (matches.length > 1) {
            const sorted = [...matches].sort(
                (a, b) => a._creationTime - b._creationTime
            );
            const keeper = sorted[0];
            if (!keeper) return;
            for (const file of sorted.slice(1)) {
                if (file._id === keeper._id) continue;
                await ctx.db.delete(file._id);
            }
            if (keeper.hash === args.hash) {
                await ctx.db.patch(keeper._id, {
                    storage_id: args.storage_id,
                    storage_provider_id: args.storage_provider_id,
                    updated_at: nowSec(),
                });
            }
        }

    },
});

/**
 * `storage.getFileUrl` (internal query)
 *
 * Purpose:
 * Retrieves a native URL and canonical response metadata for the server gateway.
 * Native Convex URLs do not expire and must never be exposed to browsers.
 *
 * Behavior:
 * - Returns `null` when metadata exists but the blob is missing
 */
export const getFileUrl = internalQuery({
    args: {
        workspace_id: v.id('workspaces'),
        hash: v.string(),
        verify_content: v.optional(v.boolean()),
    },
    handler: (ctx, args) => readWorkspaceFileUrl(ctx, args.workspace_id, args.hash, undefined, args.verify_content),
});

/** Only the authenticated host archive reader may read retained Trash.
 * The snapshot's exact storage ID cannot select an arbitrary storage object.
 */
export const getBackupFileUrl = internalQuery({
    args: {
        workspace_id: v.id('workspaces'),
        hash: v.string(),
        storage_id: v.id('_storage'),
    },
    handler: (ctx, args) => readWorkspaceFileUrl(ctx, args.workspace_id, args.hash, args.storage_id),
});

async function readWorkspaceFileUrl(ctx: QueryCtx, workspaceId: Id<'workspaces'>, hash: string, backupStorageId?: Id<'_storage'>, verifyContent = false) {
    await verifyWorkspaceMembership(ctx, workspaceId);

    const normalizedHash = normalizeHash(hash);
    const canonicalHash = `sha256:${normalizedHash}`;
    let file = await ctx.db
        .query('file_meta')
        .withIndex('by_workspace_hash', (q: any) =>
            q.eq('workspace_id', workspaceId).eq('hash', canonicalHash)
        )
        .first();

    // Older metadata rows may store the digest without the sha256 prefix.
    // Only the canonical workspace row selects the storage object ID.
    if (!file) {
        file = await ctx.db
            .query('file_meta')
            .withIndex('by_workspace_hash', (q: any) =>
                q.eq('workspace_id', workspaceId).eq('hash', normalizedHash)
            )
            .first();
    }

    if (!file || !file.storage_id || (file.storage_provider_id && file.storage_provider_id !== 'convex')) return null;
    if (backupStorageId === undefined ? file.deleted : file.storage_id !== backupStorageId) return null;

    let verifiedContent: { hash: string; sizeBytes: number } | undefined;
    if (verifyContent) {
        const object = await ctx.db.system.get(file.storage_id as Id<'_storage'>);
        if (object && object.sha256 === hexToBase64(normalizedHash) &&
            Number.isSafeInteger(object.size) && object.size >= 0) {
            verifiedContent = { hash: canonicalHash, sizeBytes: object.size };
        }
    }
    const url = await ctx.storage.getUrl(file.storage_id as Id<'_storage'>);
    if (!url) return null;
    return {
        url, storageId: file.storage_id,
        ...(verifiedContent ? { verifiedContent } : {}),
        mimeType: file.mime_type, name: file.name, fileKind: file.kind,
    };
}

/**
 * Deletes one unreferenced workspace file. Missing metadata is a successful
 * no-op, making retries safe. A caller-supplied storage id is accepted only
 * when it matches the canonical workspace/hash metadata record.
 */
export const deleteObject = internalMutation({
    args: {
        workspace_id: v.id('workspaces'),
        hash: v.string(),
        storage_id: v.optional(v.id('_storage')),
    },
    handler: async (ctx, args) => {
        await verifyWorkspaceMembership(ctx, args.workspace_id, 'write');
        const file = await ctx.db
            .query('file_meta')
            .withIndex('by_workspace_hash', (q: any) =>
                q.eq('workspace_id', args.workspace_id).eq('hash', args.hash)
            )
            .first();

        if (!file) return { deleted: false };
        if (file.storage_provider_id && file.storage_provider_id !== 'convex') throw new Error('File belongs to another storage provider');
        if (args.storage_id !== undefined && file.storage_id !== args.storage_id) {
            throw new Error('storage_id does not match workspace file metadata');
        }

        const referencedHashes = await loadCanonicalReferencedHashes(ctx, args.workspace_id);
        if (referencedHashes === null) {
            throw new Error('Unable to prove file is unreferenced');
        }
        if (referencedHashes.has(normalizeHash(file.hash))) {
            throw new Error('Cannot delete a referenced file');
        }

        if (!file.deleted) throw new Error('Cannot delete retained live metadata');
        if (file.storage_id && !await getNativeStorageReceipt(ctx, args.workspace_id, file.hash, file.storage_id)) {
            throw new Error('Storage ownership requires a matching committed upload');
        }
        await claimStorageDeletion(ctx, args.workspace_id, file.hash);
        if (file.storage_id) {
            await ctx.storage.delete(file.storage_id as Id<'_storage'>);
        }
        await applyServerAuthoredOp(ctx, args.workspace_id, {
            table: 'file_meta',
            operation: 'delete',
            pk: file.hash,
            payload: {
                hash: file.hash,
                name: file.name,
                mime_type: file.mime_type,
                kind: file.kind,
                size_bytes: file.size_bytes,
                ref_count: file.ref_count,
                deleted: true,
            },
        });
        await ctx.db.delete(file._id);
        await releaseCollectedStorage(ctx, args.workspace_id, file.hash);
        return { deleted: true };
    },
});

/**
 * `storage.gcDeletedFiles` (mutation)
 *
 * Purpose:
 * Deletes storage blobs and metadata for files that are soft-deleted and
 * no longer referenced.
 *
 * Constraints:
 * - Ignores the compatibility-only `ref_count` cache and verifies canonical
 *   materialized message/post references before deleting
 * - Bounds candidate and reference reads independently of dataset size
 * - Uses a caller-provided retention window in seconds
 */
export const gcDeletedFiles = internalMutation({
    args: {
        workspace_id: v.id('workspaces'),
        retention_seconds: v.number(),
        limit: v.optional(v.number()),
    },
    handler: async (ctx, args) => {
        await verifyWorkspaceMembership(ctx, args.workspace_id, 'write');

        if (!Number.isSafeInteger(args.retention_seconds) || args.retention_seconds < 0) {
            throw new Error('Invalid retention window');
        }
        const limit = args.limit ?? 25;
        if (!Number.isSafeInteger(limit) || limit <= 0 || limit > MAX_GC_DELETE_LIMIT) {
            throw new Error(`GC limit must be between 1 and ${MAX_GC_DELETE_LIMIT}`);
        }
        const cutoff = nowSec() - args.retention_seconds;
        let deletedCount = 0;
        const candidateScanLimit = Math.min(
            MAX_GC_CANDIDATE_SCAN,
            Math.max(limit, limit * 4)
        );

        const candidates = await ctx.db
            .query('file_meta')
            .withIndex('by_workspace_deleted', (q: any) =>
                q.eq('workspace_id', args.workspace_id).eq('deleted', true)
            )
            .take(candidateScanLimit);
        const referencedHashes = await loadCanonicalReferencedHashes(ctx, args.workspace_id);
        if (referencedHashes === null) {
            return { deletedCount: 0, scannedCount: candidates.length };
        }

        for (const file of candidates) {
            if (deletedCount >= limit) break;
            if (!file.deleted_at || file.deleted_at > cutoff) continue;
            if (file.storage_provider_id && file.storage_provider_id !== 'convex') continue;
            // A bounded scan that cannot prove absence fails closed. This may
            // defer collection in a very large workspace, but cannot delete a
            // live blob or allocate an unbounded result set.
            if (referencedHashes.has(normalizeHash(file.hash))) continue;

            if (file.storage_id && !await getNativeStorageReceipt(ctx, args.workspace_id, file.hash, file.storage_id)) continue;
            await claimStorageDeletion(ctx, args.workspace_id, file.hash);
            if (file.storage_id) {
                await ctx.storage.delete(file.storage_id as Id<'_storage'>);
            }
            await ctx.db.delete(file._id);
            await releaseCollectedStorage(ctx, args.workspace_id, file.hash);
            deletedCount += 1;
        }

        return { deletedCount, scannedCount: candidates.length };
    },
});

// Hard deletion removes canonical metadata. Verified upload receipts survive
// long enough to identify native originals, including replaced versions. Each
// transaction advances by deleting one page of this workspace’s receipts.
export const purgeWorkspaceUploads = internalMutation({
    args: { workspace_id: v.id('workspaces') },
    handler: async (ctx, args) => {
        if (await ctx.db.get(args.workspace_id)) return;
        const receipts = await ctx.db.query('upload_intents').withIndex('by_workspace_status',
            q => q.eq('workspace_id', args.workspace_id)).take(MAX_GC_DELETE_LIMIT);
        for (const receipt of receipts) {
            const id = receipt.storage_id;
            if (id && receipt.status === 'consumed' && (!receipt.storage_provider_id || receipt.storage_provider_id === 'convex')) {
                // Historical records may disagree about ownership. Any
                // surviving workspace binding keeps the object intact.
                const foreignMetadata = await ctx.db.query('file_meta').withIndex('by_storage_id', q => q.eq('storage_id', id)).first();
                const owners = await ctx.db.query('upload_intents')
                    .withIndex('by_storage_id', q => q.eq('storage_id', id)).take(2);
                // Duplicates from this workspace will be removed on this or a
                // later page. Delete bytes only when their last receipt goes.
                if (!foreignMetadata && owners.length === 1 && owners[0]?._id === receipt._id
                    && await ctx.db.system.get(id)) {
                    await ctx.storage.delete(id);
                }
            }
            await ctx.db.delete(receipt._id);
        }
        const remaining = MAX_GC_DELETE_LIMIT - receipts.length;
        const retained = remaining ? await ctx.db.query('retained_storage').withIndex('by_workspace_hash',
            q => q.eq('workspace_id', args.workspace_id)).take(remaining) : [];
        for (const row of retained) await ctx.db.delete(row._id);
        if (retained.length === remaining) {
            await ctx.scheduler.runAfter(0, makeFunctionReference<'mutation'>('storage:purgeWorkspaceUploads'), args);
            return;
        }
        const usage = await ctx.db.query('storage_usage').withIndex('by_workspace',
            q => q.eq('workspace_id', args.workspace_id)).first();
        if (usage) await ctx.db.delete(usage._id);
    },
});

/** Present only when deletion mutations and sync writers share the claim protocol. */
export const deletionCapability = query({
    args: { workspace_id: v.id('workspaces') },
    handler: async (ctx, args) => {
        await verifyWorkspaceMembership(ctx, args.workspace_id, 'read');
        return { version: 1 as const };
    },
});
