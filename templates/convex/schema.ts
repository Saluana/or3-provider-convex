/**
 * @module convex/schema
 *
 * Purpose:
 * Declares the Convex schema that backs OR3 Cloud auth, sync, storage, and
 * admin operations.
 *
 * Behavior:
 * - Tables are organized around auth, sync infrastructure, synced data, and
 *   operational utilities such as rate limits and background jobs.
 * - Field naming is snake_case to align with the Dexie wire schema.
 *
 * Constraints:
 * - The schema is the source of truth for Convex validation.
 * - Sync payloads rely on flexible `v.any()` fields for evolving data shapes.
 *
 * Non-Goals:
 * - Enforcing application-level invariants. Those are handled in mutations and
 *   in client-side validators.
 */
import { defineSchema, defineTable } from 'convex/server';
import { v } from 'convex/values';
import { inboxTables } from './inboxTables';
import { requestUsageValidator } from './requestUsage';

const titleSource = v.optional(v.union(
    v.literal('temporary'), v.literal('generating'), v.literal('generated'),
    v.literal('heading'), v.literal('manual'), v.literal('failed'),
));

export default defineSchema({
    ...inboxTables,
    // ============================================================
    // AUTH TABLES
    // ============================================================

    /**
     * Users table - maps auth provider identities to internal user records
     */
    users: defineTable({
        email: v.optional(v.string()),
        // Absent only on pre-migration rows; an empty string represents no email.
        normalized_email: v.optional(v.string()),
        display_name: v.optional(v.string()),
        active_workspace_id: v.optional(v.id('workspaces')),
        created_at: v.number(),
    })
        .index('by_email', ['email'])
        .index('by_normalized_email', ['normalized_email'])
        .index('by_display_name', ['display_name']),


    /**
     * Auth accounts - links provider identities to users
     * One user can have multiple auth accounts (email, Google, GitHub, etc.)
     */
    auth_accounts: defineTable({
        user_id: v.id('users'),
        provider: v.string(), // 'clerk', 'firebase', etc.
        provider_user_id: v.string(), // ID from the auth provider
        created_at: v.number(),
    })
        .index('by_provider', ['provider', 'provider_user_id'])
        .index('by_user_provider', ['user_id', 'provider']),

    /**
     * Workspaces - team/organization containers for data isolation
     */
    workspaces: defineTable({
        inbox_epoch: v.optional(v.string()),
        name: v.string(),
        description: v.optional(v.string()),
        owner_user_id: v.id('users'),
        created_at: v.number(),
        deleted: v.optional(v.boolean()),
        deleted_at: v.optional(v.number()),
    }).index('by_deleted', ['deleted']),

    /**
     * Workspace members - role-based access per workspace
     */
    workspace_members: defineTable({
        workspace_id: v.id('workspaces'),
        user_id: v.id('users'),
        role: v.union(v.literal('owner'), v.literal('editor'), v.literal('viewer')),
        created_at: v.number(),
    })
        .index('by_workspace', ['workspace_id'])
        .index('by_user', ['user_id'])
        .index('by_workspace_user', ['workspace_id', 'user_id']),

    /**
     * Workspace invites - invite-only onboarding records.
     */
    signup_invites: defineTable({
        id: v.string(), email: v.string(), token_hash: v.string(),
        status: v.union(v.literal('pending'), v.literal('accepted'), v.literal('revoked')),
        expires_at: v.number(), created_at: v.number(), created_by_admin: v.string(),
        revoked_at: v.optional(v.number()), accepted_at: v.optional(v.number()),
        user_id: v.optional(v.id('users')), workspace_id: v.optional(v.id('workspaces')),
        accepted_provider: v.optional(v.string()), accepted_provider_user_id: v.optional(v.string()),
        retain_until: v.number(),
    }).index('by_invite_id', ['id']).index('by_token_hash', ['token_hash'])
        .index('by_created', ['created_at', 'id']).index('by_retention', ['retain_until']),

    auth_invites: defineTable({
        workspace_id: v.id('workspaces'),
        email: v.string(),
        role: v.union(v.literal('owner'), v.literal('editor'), v.literal('viewer')),
        status: v.union(
            v.literal('pending'),
            v.literal('accepted'),
            v.literal('revoked'),
            v.literal('expired')
        ),
        invited_by_user_id: v.id('users'),
        token_hash: v.string(),
        expires_at: v.number(),
        accepted_at: v.optional(v.number()),
        accepted_user_id: v.optional(v.id('users')),
        revoked_at: v.optional(v.number()),
        created_at: v.number(),
        updated_at: v.number(),
    })
        .index('by_workspace_status', ['workspace_id', 'status'])
        .index('by_workspace_email_status', ['workspace_id', 'email', 'status'])
        .index('by_workspace_token_hash', ['workspace_id', 'token_hash']),

    /**
     * Admin users - deployment-scoped admin grants
     * Users in this table have admin access to the admin dashboard
     */
    admin_users: defineTable({
        user_id: v.id('users'),
        created_at: v.number(),
        created_by_user_id: v.optional(v.id('users')),
    })
        .index('by_user', ['user_id'])
        .index('by_created_by', ['created_by_user_id']),

    /**
     * Audit log - tracks admin actions for security and compliance
     */
    audit_log: defineTable({
        action: v.string(), // e.g., 'workspace.create', 'workspace.delete', 'admin.grant'
        actor_id: v.string(), // User ID or super admin username
        actor_type: v.union(v.literal('super_admin'), v.literal('workspace_admin')),
        target_type: v.optional(v.string()), // e.g., 'workspace', 'user'
        target_id: v.optional(v.string()), // ID of the affected resource
        details: v.optional(v.any()), // Additional action-specific data
        created_at: v.number(),
    })
        .index('by_actor', ['actor_id'])
        .index('by_target', ['target_type', 'target_id'])
        .index('by_created_at', ['created_at']),

    // ============================================================
    // SYNC INFRASTRUCTURE
    // ============================================================

    /**
     * Change log - central to sync, stores all changes with monotonic server_version
     * Clients pull changes > their cursor to catch up
     */
    change_log: defineTable({
        workspace_id: v.id('workspaces'),
        server_version: v.number(), // Monotonic counter per workspace
        table_name: v.string(),
        pk: v.string(), // Primary key of the record
        op: v.union(v.literal('put'), v.literal('delete')),
        payload: v.optional(v.any()), // Full record for puts. Uses v.any() intentionally for schema flexibility since table structures evolve. Runtime validation happens in ConflictResolver.applyPut() via Zod schemas.
        clock: v.number(), // Record's clock value
        hlc: v.string(), // Hybrid logical clock
        device_id: v.string(),
        op_id: v.string(), // UUID for idempotency
        created_at: v.number(),
        request_fingerprint: v.optional(v.string()),
    })
        .index('by_workspace_version', ['workspace_id', 'server_version'])
        .index('by_op_id', ['op_id']),

    /**
     * Server version counter - atomic increment per workspace
     */
    // Identity is initialized explicitly once, never minted by readers/startup.
    sync_history: defineTable({
        key: v.literal('history'), incarnation: v.string(), phase: v.union(v.literal('ready'), v.literal('resetting')),
        attempt_id: v.string(), target: v.string(),
    }).index('by_key', ['key']),
    // No source foreign keys or GC: unresolved evidence outlives source history.
    sync_unavailable_records: defineTable({
        workspace_id: v.id('workspaces'), history_incarnation: v.string(), source_key: v.string(),
        table_name: v.string(), pk: v.string(), reason: v.string(), status: v.string(),
        source_id: v.string(), source_version: v.optional(v.number()), source_op_id: v.optional(v.string()),
        source_clock: v.optional(v.number()), created_at: v.number(), chunks: v.number(),
        repaired_op_id: v.optional(v.string()),
        source_document_id: v.id('sync_unavailable_sources'), source_creation_time: v.optional(v.number()),
    }).index('by_source', ['workspace_id', 'history_incarnation', 'source_key'])
      .index('by_workspace', ['workspace_id']),
    // Exact original user fields, with no wrapper/depth/size expansion. Original
    // system ID/time live in the evidence header. No GC or public query surface.
    sync_unavailable_sources: defineTable(v.any()),

    server_version_counter: defineTable({
        workspace_id: v.id('workspaces'),
        value: v.number(),
    }).index('by_workspace', ['workspace_id']),

    /**
     * Device cursors - tracks each device's last seen version for retention
     */
    device_cursors: defineTable({
        workspace_id: v.id('workspaces'),
        device_id: v.string(),
        owner_user_id: v.optional(v.id('users')),
        last_seen_version: v.number(),
        updated_at: v.number(),
    })
        .index('by_workspace_device', ['workspace_id', 'device_id'])
        .index('by_workspace_user_device', ['workspace_id', 'owner_user_id', 'device_id'])
        .index('by_workspace_updated', ['workspace_id', 'updated_at'])
        .index('by_workspace_version', ['workspace_id', 'last_seen_version']),

    /**
     * Tombstones - prevents resurrection after deletes and supports retention
     */
    tombstones: defineTable({
        workspace_id: v.id('workspaces'),
        table_name: v.string(),
        pk: v.string(),
        deleted_at: v.number(),
        server_deleted_at: v.optional(v.number()),
        clock: v.number(),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.number(),
        created_at: v.number(),
    })
        .index('by_workspace_version', ['workspace_id', 'server_version'])
        .index('by_workspace_table_pk', ['workspace_id', 'table_name', 'pk']),

    /** Frozen high-watermarks and table filters for paginated snapshots. */
    sync_snapshot_sessions: defineTable({
        workspace_id: v.id('workspaces'),
        user_id: v.string(),
        high_watermark: v.number(),
        tables: v.array(v.string()),
        retained_files: v.optional(v.boolean()),
        created_at: v.number(),
        expires_at: v.number(),
    })
        .index('by_workspace', ['workspace_id'])
        .index('by_workspace_expiry', ['workspace_id', 'expires_at'])
        .index('by_expires_at', ['expires_at']),

    /** Continuation responses are immutable for the lifetime of their session.
     * Split UTF-8 bytes keep each document below Convex's 1 MiB ceiling. */
    sync_snapshot_pages: defineTable({
        workspace_id: v.id('workspaces'),
        session_id: v.id('sync_snapshot_sessions'),
        table_index: v.number(),
        after_pk: v.union(v.string(), v.null()),
        page_size: v.number(),
        chunk: v.number(),
        data: v.bytes(),
        expires_at: v.number(),
    })
        .index('by_page', ['session_id', 'table_index', 'after_pk', 'page_size', 'chunk'])
        .index('by_workspace', ['workspace_id'])
        .index('by_workspace_expiry', ['workspace_id', 'expires_at']),

    /**
     * Applied materialized pre-images used only when a later write occurs
     * after a snapshot's frozen high-watermark.
     */
    sync_record_versions: defineTable({
        workspace_id: v.id('workspaces'),
        table_name: v.string(),
        pk: v.string(),
        server_version: v.number(),
        kind: v.union(v.literal('row'), v.literal('tombstone')),
        payload: v.optional(v.any()),
        clock: v.number(),
        hlc: v.string(),
        op_id: v.string(),
        server_deleted_at: v.optional(v.number()),
        retain_until: v.optional(v.number()),
    }).index('by_workspace_expiry', ['workspace_id', 'retain_until']).index('by_workspace_version', ['workspace_id', 'server_version']).index('by_workspace_table_pk_version', [
        'workspace_id',
        'table_name',
        'pk',
        'server_version',
    ]),

    // ============================================================
    // SYNCED DATA TABLES
    // ============================================================

    /**
     * Threads - chat conversations
     */
    chat_history_revisions: defineTable({
        workspace_id: v.id('workspaces'), thread_id: v.string(), value: v.number(),
    }).index('by_workspace_thread', ['workspace_id', 'thread_id']),

    threads: defineTable({
        workspace_id: v.id('workspaces'),
        id: v.string(), // Dexie ID (client-generated)
        title: v.optional(v.nullable(v.string())),
        title_source: titleSource,
        status: v.string(),
        deleted: v.boolean(),
        deleted_at: v.optional(v.number()),
        pinned: v.boolean(),
        created_at: v.number(),
        updated_at: v.number(),
        last_message_at: v.optional(v.nullable(v.number())),
        parent_thread_id: v.optional(v.nullable(v.string())),
        project_id: v.optional(v.nullable(v.string())),
        system_prompt_id: v.optional(v.nullable(v.string())),
        clock: v.number(),
        anchor_message_id: v.optional(v.nullable(v.string())),
        anchor_index: v.optional(v.nullable(v.number())),
        branch_mode: v.optional(v.nullable(v.union(v.literal('reference'), v.literal('copy'), v.literal('compacted')))),
        root_thread_id: v.optional(v.nullable(v.string())),
        summary_message_id: v.optional(v.nullable(v.string())),
        fork_reason: v.optional(v.nullable(v.union(v.literal('manual'), v.literal('retry'), v.literal('compaction')))),
        forked: v.boolean(),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.optional(v.number()),
    })
        .index('by_workspace', ['workspace_id', 'updated_at'])
        .index('by_workspace_id', ['workspace_id', 'id']),

    /**
     * Messages - chat messages within threads
     * Includes order_key for deterministic ordering when index collides
     */
    messages: defineTable({
        workspace_id: v.id('workspaces'),
        id: v.string(),
        thread_id: v.string(),
        role: v.string(),
        data: v.optional(v.any()), // Message data structure varies by role/type. Intentionally flexible to support tool calls, reasoning, etc.
        index: v.number(),
        order_key: v.string(), // HLC-derived for deterministic ordering
        file_hashes: v.optional(v.nullable(v.string())), // JSON array of file hashes
        pending: v.optional(v.boolean()),
        deleted: v.boolean(),
        deleted_at: v.optional(v.number()),
        error: v.optional(v.string()),
        created_at: v.number(),
        updated_at: v.number(),
        clock: v.number(),
        stream_id: v.optional(v.nullable(v.string())),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.optional(v.number()),
    })
        .index('by_thread', ['workspace_id', 'thread_id', 'index', 'order_key'])
        .index('by_history_order', ['workspace_id', 'thread_id', 'index', 'order_key', 'id'])
        .index('by_workspace_id', ['workspace_id', 'id']),

    /**
     * Projects - containers for threads and documents
     */
    projects: defineTable({
        workspace_id: v.id('workspaces'),
        id: v.string(),
        name: v.string(),
        description: v.optional(v.nullable(v.string())),
        data: v.optional(v.any()), // Project-specific metadata/config. Intentionally flexible for extensibility.
        deleted: v.boolean(),
        deleted_at: v.optional(v.number()),
        created_at: v.number(),
        updated_at: v.number(),
        clock: v.number(),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.optional(v.number()),
    })
        .index('by_workspace', ['workspace_id', 'updated_at'])
        .index('by_workspace_id', ['workspace_id', 'id']),

    /**
     * Posts - markdown documents and other content
     */
    posts: defineTable({
        workspace_id: v.id('workspaces'),
        id: v.string(),
        title: v.string(),
        content: v.string(),
        title_source: titleSource,
        post_type: v.string(),
        meta: v.optional(v.any()), // Post metadata/frontmatter. Intentionally flexible for different post types.
        file_hashes: v.optional(v.nullable(v.string())),
        deleted: v.boolean(),
        deleted_at: v.optional(v.number()),
        created_at: v.number(),
        updated_at: v.number(),
        clock: v.number(),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.optional(v.number()),
    })
        .index('by_workspace', ['workspace_id', 'updated_at'])
        .index('by_workspace_id', ['workspace_id', 'id']),

    /**
     * File metadata - syncs metadata only, blobs transferred separately
     */
    file_meta: defineTable({
        workspace_id: v.id('workspaces'),
        hash: v.string(), // sha256:<hex> or md5:<hex>
        name: v.string(),
        mime_type: v.string(),
        kind: v.union(v.literal('image'), v.literal('pdf'), v.literal('file')),
        size_bytes: v.number(),
        width: v.optional(v.number()),
        height: v.optional(v.number()),
        page_count: v.optional(v.number()),
        ref_count: v.number(), // Compatibility cache only; never imported as authority
        storage_id: v.optional(v.string()), // Opaque ID owned by storage_provider_id (sync and storage providers may differ)
        storage_provider_id: v.optional(v.string()),
        deleted: v.boolean(),
        deleted_at: v.optional(v.number()),
        created_at: v.number(),
        updated_at: v.number(),
        clock: v.number(),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.optional(v.number()),
    })
        .index('by_workspace_hash', ['workspace_id', 'hash'])
        .index('by_storage_id', ['storage_id'])
        .index('by_workspace_deleted', ['workspace_id', 'deleted']),

    /** Persisted, expiring, one-time upload intents and quota reservations. */
    // Permanent barrier per physically collected content hash. A verified
    // re-upload releases it; history GC must never expire this safety state.
    storage_deletion_claims: defineTable({
        workspace_id: v.id('workspaces'), hash: v.string(), deleted_at: v.number(),
    }).index('by_workspace_hash', ['workspace_id', 'hash']),

    retained_storage: defineTable({
        workspace_id: v.id('workspaces'), hash: v.string(), size_bytes: v.number(),
        metadata_aliases: v.array(v.string()),
    }).index('by_workspace_hash', ['workspace_id', 'hash']),
    storage_usage: defineTable({
        workspace_id: v.id('workspaces'), used_bytes: v.number(), ready: v.boolean(), cursor: v.optional(v.string()),
    }).index('by_workspace', ['workspace_id']),

    upload_intents: defineTable({
        workspace_id: v.id('workspaces'),
        user_id: v.id('users'),
        hash: v.string(),
        mime_type: v.string(),
        size_bytes: v.number(),
        reserved_bytes: v.number(),
        expires_at: v.number(),
        status: v.union(
            v.literal('active'),
            v.literal('consumed'),
            v.literal('cancelled')
        ),
        storage_id: v.optional(v.id('_storage')),
        storage_provider_id: v.optional(v.string()),
        created_at: v.number(),
        consumed_at: v.optional(v.number()),
        cancelled_at: v.optional(v.number()),
    })
        .index('by_workspace_status', ['workspace_id', 'status'])
        .index('by_workspace_status_expiry', ['workspace_id', 'status', 'expires_at'])
        .index('by_workspace_hash_status', ['workspace_id', 'hash', 'status'])
        .index('by_workspace_hash_status_expiry', ['workspace_id', 'hash', 'status', 'expires_at'])
        .index('by_expiry', ['expires_at'])
        .index('by_storage_id', ['storage_id']),

    /**
     * KV store - key-value pairs for user preferences
     */
    kv: defineTable({
        workspace_id: v.id('workspaces'),
        id: v.string(),
        name: v.string(), // Key name
        value: v.optional(v.string()),
        deleted: v.boolean(),
        deleted_at: v.optional(v.number()),
        created_at: v.number(),
        updated_at: v.number(),
        clock: v.number(),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.optional(v.number()),
    })
        .index('by_workspace_name', ['workspace_id', 'name'])
        .index('by_workspace_id', ['workspace_id', 'id']),

    /**
     * Host settings - private, workspace-scoped host-enforcement state.
     *
     * This table is the trusted home for plugin enablement, consent reviews,
     * access policy, setup revisions, AI spend reservations and similar
     * authority. It is deliberately absent from sync push/pull, snapshots and
     * `change_log`: only host-server identities may read or write it, and the
     * OR3 host route remains the business authorization boundary.
     *
     * Never add this table to the sync table maps or syncAuthoring.
     */
    workspace_template_records: defineTable({
        key: v.string(), part: v.number(), value: v.string(),
    }).index('by_key_part', ['key', 'part']),
    workspace_template_media: defineTable({ storageId: v.id('_storage') }),

    host_settings: defineTable({
        workspace_id: v.id('workspaces'),
        key: v.string(),
        value: v.string(),
        updated_at: v.number(),
    }).index('by_workspace_key', ['workspace_id', 'key']),

    // Private encrypted plugin credentials and revision-bound test evidence.
    // These tables must never enter sync, snapshots or change_log.
    plugin_connections: defineTable({
        id: v.string(), ownerUserId: v.string(), workspace_id: v.id('workspaces'),
        pluginId: v.string(), providerId: v.string(), slotId: v.optional(v.string()),
        label: v.string(), scopes: v.array(v.string()), revision: v.number(),
        secretCiphertext: v.string(), createdAt: v.number(), updatedAt: v.number(),
    }).index('by_connection_id', ['id']).index('by_workspace_owner', ['workspace_id', 'ownerUserId']),
    plugin_connection_tests: defineTable({
        workspace_id: v.id('workspaces'), connectionId: v.string(), revision: v.number(),
        operationId: v.string(), ok: v.boolean(), code: v.optional(v.string()),
        checkedAt: v.number(), detail: v.optional(v.string()),
    }).index('by_connection', ['connectionId']).index('by_workspace', ['workspace_id']),

    /**
     * Notifications - user notification center entries
     */
    notifications: defineTable({
        workspace_id: v.id('workspaces'),
        id: v.string(),
        user_id: v.string(),
        thread_id: v.optional(v.string()),
        document_id: v.optional(v.string()),
        type: v.string(),
        title: v.string(),
        body: v.optional(v.string()),
        actions: v.optional(v.any()), // NotificationAction[] (stored as JSON-compatible data)
        read_at: v.optional(v.number()),
        deleted: v.boolean(),
        deleted_at: v.optional(v.number()),
        created_at: v.number(),
        updated_at: v.number(),
        clock: v.number(),
        hlc: v.optional(v.string()),
        op_id: v.optional(v.string()),
        server_version: v.optional(v.number()),
    })
        .index('by_workspace', ['workspace_id', 'updated_at'])
        .index('by_workspace_id', ['workspace_id', 'id'])
        .index('by_workspace_user', ['workspace_id', 'user_id', 'created_at']),

    // ============================================================
    // WEBHOOKS
    // ============================================================

    /**
     * Webhook registrations - stores user/admin webhook subscriptions.
     */
    webhook_registrations: defineTable({
        id: v.string(),
        scope: v.union(v.literal('user'), v.literal('admin')),
        user_id: v.optional(v.string()),
        workspace_id: v.optional(v.string()),
        url: v.string(),
        label: v.string(),
        events: v.array(v.string()),
        custom_hooks: v.array(v.string()),
        signing_secret_enc: v.string(),
        enabled: v.boolean(),
        health: v.union(v.literal('healthy'), v.literal('failing'), v.literal('unknown')),
        created_at: v.number(),
        updated_at: v.number(),
    })
        .index('by_webhook_id', ['id'])
        .index('by_scope_created', ['scope', 'created_at'])
        .index('by_scope_enabled_created', ['scope', 'enabled', 'created_at'])
        .index('by_scope_user_workspace_created', ['scope', 'user_id', 'workspace_id', 'created_at']),

    /**
     * Webhook delivery logs - durable queue/history for webhook attempts.
     */
    webhook_delivery_logs: defineTable({
        id: v.string(),
        webhook_id: v.string(),
        event_id: v.string(),
        event_type: v.string(),
        attempt: v.number(),
        status: v.union(
            v.literal('pending'),
            v.literal('in_flight'),
            v.literal('success'),
            v.literal('failed'),
            v.literal('cancelled')
        ),
        claimed_by: v.optional(v.string()),
        claimed_at: v.optional(v.number()),
        claimed_at_sort: v.number(),
        http_status: v.optional(v.number()),
        error_message: v.optional(v.string()),
        request_payload: v.string(),
        response_body: v.optional(v.string()),
        duration_ms: v.optional(v.number()),
        next_retry_at: v.optional(v.number()),
        next_retry_at_sort: v.number(),
        created_at: v.number(),
    })
        .index('by_log_id', ['id'])
        .index('by_created', ['created_at'])
        .index('by_webhook_created', ['webhook_id', 'created_at'])
        .index('by_webhook_status_created', ['webhook_id', 'status', 'created_at'])
        .index('by_status_retry_created', ['status', 'next_retry_at_sort', 'created_at'])
        .index('by_status_claimed', ['status', 'claimed_at_sort']),

    // ============================================================
    // RATE LIMITING
    // ============================================================

    /**
     * Rate limits - persistent storage for rate limiting counters.
     * Used for daily limits that should survive server restarts.
     */
    rate_limits: defineTable({
        key: v.string(), // e.g., "daily:user:xxx" or "daily:ip:xxx"
        count: v.number(), // Current count in window
        window_start: v.number(), // Timestamp when window started
        updated_at: v.number(),
    }).index('by_key', ['key']),

    // ============================================================
    // BACKGROUND JOBS
    // ============================================================

    /**
     * Background jobs - persistent storage for background streaming jobs.
     * Allows jobs to survive server restarts and work across instances.
     */
    /** Small lifecycle row; large response bodies stay out of control polls. */
    background_job_controls: defineTable({
        job_id: v.id('background_jobs'), user_id: v.string(), status: v.union(v.literal('streaming'), v.literal('complete'), v.literal('error'), v.literal('aborted')),
        cancel_requested: v.optional(v.boolean()), revision: v.number(), attempts: v.number(), lease_owner: v.optional(v.string()), workspace_id: v.optional(v.string()),
    }).index('by_job', ['job_id']),

    background_jobs: defineTable({
        user_id: v.string(), // User who created the job
        thread_id: v.string(), // Thread the message belongs to
        message_id: v.string(), // Message ID being generated
        model: v.string(), // Model being used
        kind: v.optional(
            v.union(v.literal('chat'), v.literal('workflow'))
        ),
        status: v.union(
            v.literal('streaming'),
            v.literal('complete'),
            v.literal('error'),
            v.literal('aborted')
        ),
        content: v.string(), // Accumulated content
        reasoning: v.optional(v.string()), // Accumulated model reasoning
        usage: v.optional(requestUsageValidator), // Last measured provider request
        generation_id: v.optional(v.string()), // Stable generation identity
        history_waiting: v.optional(v.boolean()),
        restart_after: v.optional(v.number()),
        history_phase: v.optional(v.string()), // Canonical history phase
        history_retry_at: v.optional(v.number()),
        delegation_parent: v.optional(v.id('background_jobs')),
        delegation_digest: v.optional(v.string()),
        delegation_deadline: v.optional(v.number()),
        delegation_due: v.optional(v.number()),
        sync_provider_id: v.optional(v.string()), // Canonical sync provider
        chunks_received: v.number(), // Progress tracking
        tool_calls: v.optional(v.any()), // Tool call state snapshots
        workflow_state: v.optional(v.any()), // Workflow execution state snapshots
        execution: v.optional(v.any()), // Encrypted server-only resume input
        idempotency_key: v.optional(v.string()),
        lease_owner: v.optional(v.string()),
        lease_expires_at: v.optional(v.number()),
        attempts: v.optional(v.number()),
        started_at: v.number(), // Unix timestamp
        last_activity_at: v.optional(v.number()),
        completed_at: v.optional(v.number()),
        error: v.optional(v.string()),
    })
        .index('by_user', ['user_id'])
        .index('by_status', ['status'])
        .index('by_history_phase', ['history_phase'])
        .index('by_restart_wait', ['restart_after', 'delegation_deadline'])
        .index('by_restart_status', ['restart_after', 'status'])
        .index('by_restart_history', ['restart_after', 'history_phase'])
        .index('by_available_history', ['history_phase', 'history_waiting', 'history_retry_at'])
        .index('by_delegation_parent', ['delegation_parent'])
        .index('by_delegation_due', ['delegation_due'])
        .index('by_delegation_deadline', ['delegation_deadline'])
        .index('by_message', ['message_id'])
        .index('by_user_idempotency', ['user_id', 'idempotency_key']),

    /**
     * Durable admission cancellations. Creation and cancellation both read
     * this table so a Stop that arrives before the job row commits cannot
     * launch work.
     */
    background_admission_cancels: defineTable({
        user_id: v.string(),
        admission_id: v.string(),
        expires_at: v.number(),
    }).index('by_user_admission', ['user_id', 'admission_id']),

    /** Idempotent receipts for atomic canonical generation writes. */
    background_generation_receipts: defineTable({
        admission_lookup_key: v.optional(v.string()),
        workspace_id: v.id('workspaces'),
        generation_id: v.string(),
        stage: v.union(v.literal('admission'), v.literal('finalization')),
        fingerprint: v.string(),
        outcome: v.string(),
        server_version: v.optional(v.number()),
        created_at: v.number(),
    }).index('by_workspace_generation_stage', [
        'workspace_id',
        'generation_id',
        'stage',
    ]),

    // ============================================================
    // OR3 CONNECT
    // ============================================================

    connect_device_authorizations: defineTable({
        device_code_hash: v.string(),
        user_code_hash: v.string(),
        // Upgrade-only compatibility. New writes omit this field and the
        // provider purges legacy values before serving Connect requests.
        user_code_display: v.optional(v.string()),
        status: v.union(
            v.literal('pending'),
            v.literal('provisioning'),
            v.literal('approved'),
            v.literal('delivering'),
            v.literal('denied'),
            v.literal('consumed'),
            v.literal('expired')
        ),
        host: v.object({
            name: v.string(),
            platform: v.string(),
            architecture: v.string(),
            intern_version: v.optional(v.string()),
            runtime: v.optional(
                v.union(v.literal('intern'), v.literal('openclaw'), v.literal('hermes'))
            ),
            runtime_version: v.optional(v.string()),
            driver: v.optional(v.union(v.literal('intern'), v.literal('runs'))),
            base_path: v.optional(v.union(v.literal('/'), v.literal('/or3/'))),
            host_id: v.optional(v.string()),
            signing_public_key: v.optional(v.string()),
            noise_public_key: v.optional(v.string()),
        }),
        approved_user_id: v.optional(v.id('users')),
        approved_workspace_id: v.optional(v.id('workspaces')),
        environment_id: v.optional(v.string()),
        credential_ciphertext: v.optional(v.string()),
        credential_delivery_started_at: v.optional(v.number()),
        credential_redeliver_until: v.optional(v.number()),
        expires_at: v.number(),
        created_at: v.number(),
        updated_at: v.number(),
    })
        .index('by_device_code_hash', ['device_code_hash'])
        .index('by_user_code_hash', ['user_code_hash'])
        .index('by_environment_id', ['environment_id'])
        .index('by_status_expires', ['status', 'expires_at'])
        .index('by_status_updated', ['status', 'updated_at']),

    connect_environments: defineTable({
        id: v.string(),
        user_id: v.id('users'),
        workspace_id: v.id('workspaces'),
        name: v.string(),
        platform: v.string(),
        architecture: v.string(),
        runtime: v.optional(
            v.union(v.literal('intern'), v.literal('openclaw'), v.literal('hermes'))
        ),
        driver: v.optional(v.union(v.literal('intern'), v.literal('runs'))),
        base_path: v.optional(v.union(v.literal('/'), v.literal('/or3/'))),
        host_id: v.optional(v.string()),
        signing_public_key: v.optional(v.string()),
        noise_public_key: v.optional(v.string()),
        authorization_id: v.optional(v.id('connect_device_authorizations')),
        hostname: v.string(),
        tunnel_id: v.string(),
        dns_record_id: v.string(),
        relay_authenticator: v.optional(v.string()),
        control_token_hash: v.string(),
        access_credential_ciphertext: v.string(),
        tunnel_secret_ciphertext: v.optional(v.string()),
        status: v.union(
            v.literal('provisioning'),
            v.literal('active'),
            v.literal('revoking'),
            v.literal('revoked'),
            v.literal('error')
        ),
        lifecycle_attempts: v.optional(v.number()),
        lifecycle_next_attempt_at: v.optional(v.number()),
        lifecycle_claim_token: v.optional(v.string()),
        lifecycle_claimed_until: v.optional(v.number()),
        provisioning_deadline_at: v.optional(v.number()),
        activation_deadline_at: v.optional(v.number()),
        activation_claimed_at: v.optional(v.number()),
        lifecycle_error: v.optional(v.string()),
        last_seen_at: v.optional(v.number()),
        created_at: v.number(),
        updated_at: v.number(),
        revoked_at: v.optional(v.number()),
    })
        .index('by_environment_id', ['id'])
        .index('by_user_status', ['user_id', 'status'])
        .index('by_user_workspace_status', [
            'user_id',
            'workspace_id',
            'status',
        ])
        .index('by_user_workspace_control_token_hash', [
            'user_id',
            'workspace_id',
            'control_token_hash',
        ])
        .index('by_user_workspace_environment_id', [
            'user_id',
            'workspace_id',
            'id',
        ])
        .index('by_workspace_status', ['workspace_id', 'status'])
        .index('by_status_lifecycle_due', [
            'status',
            'lifecycle_next_attempt_at',
        ])
        .index('by_status_updated', ['status', 'updated_at'])
        .index('by_status_activation_due', [
            'status',
            'activation_claimed_at',
            'activation_deadline_at',
        ])
        .index('by_control_token_hash', ['control_token_hash']),
});
