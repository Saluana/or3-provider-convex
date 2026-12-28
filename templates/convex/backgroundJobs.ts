import { prepareSyncWrite, nextSyncClock } from './syncContract/shared/sync/prepare_sync_write';
/**
 * @module convex/backgroundJobs
 *
 * Purpose:
 * Persists background streaming job state so jobs can survive reloads and
 * be observed from multiple clients or server processes.
 *
 * Behavior:
 * - Jobs are created in `streaming` state and updated incrementally
 * - Completion and failure are terminal states
 * - Aborts are explicit and only apply to streaming jobs
 * - Cleanup removes stale or timed-out jobs in batches
 *
 * Constraints:
 * - Every function is internal and may only be called by trusted server code.
 * - User-scoped reads and aborts still require an exact stored-owner match.
 * - Admission and lease claims are atomic Convex mutations.
 *
 * Non-Goals:
 * - Rich audit logging for job changes
 */

import { getConvexSize, v, type Value } from 'convex/values';
import { internalMutation, internalQuery, type MutationCtx, type QueryCtx } from './_generated/server';
import type { Doc, Id } from './_generated/dataModel';
import { readRequestUsage } from './requestUsage';

// ============================================================
// CONSTANTS
// ============================================================

/** Batch size for job cleanup operations */
const CLEANUP_BATCH_SIZE = 100;

/** Keep four cleanup buckets below the transaction read limit, even with 1 MiB documents. */
async function readJobBatch<T extends Value>(query: AsyncIterable<T>, limit: number): Promise<T[]> {
    const jobs: T[] = [];
    let bytes = 0;
    for await (const job of query) {
        jobs.push(job);
        bytes += getConvexSize(job);
        // At most one document can exceed this per-bucket budget. Keep the
        // count cap for small rows and preserve throughput on ordinary jobs.
        if (jobs.length >= limit || bytes >= 2 * 1024 * 1024) break;
    }
    return jobs;
}

/**
 * Applies an atomic claim to a job row and returns the public projection.
 * Recovery resets text and reasoning to their durable checkpoints together.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
function claimJobRecord(
    job: any,
    leaseOwner: string,
    leaseExpiresAt: number,
    now: number
) {
    const execution = (job.execution ?? {}) as {
        delegationDispatch?: unknown;
        delegationRecoveryPolicy?: string;
        modelDispatch?: string;
        cancellationRequestedAt?: number;
        history?: unknown;
        contentBase?: unknown;
        reasoningBase?: unknown;
        normalizedToolState?: { requestUsage?: unknown };
    };
    const contentBase =
        typeof execution.contentBase === 'string' ? execution.contentBase : '';
    const reasoningBase =
        typeof execution.reasoningBase === 'string'
            ? execution.reasoningBase
            : '';
    const attempts = ((job.attempts as number | undefined) ?? 0) + 1;
    const reset = attempts > 1 && execution.delegationDispatch === undefined && execution.cancellationRequestedAt === undefined &&
        (execution.modelDispatch === 'ready' || ((!execution.history || execution.delegationRecoveryPolicy) && !execution.modelDispatch));
    const usage = readRequestUsage(reset
        ? execution.normalizedToolState?.requestUsage
        : job.usage);
    const patch: Record<string, unknown> = {
        lease_owner: leaseOwner,
        lease_expires_at: leaseExpiresAt,
        last_activity_at: now,
        attempts,
        ...(reset
            ? {
                  content: contentBase,
                  reasoning: reasoningBase,
                  chunks_received: 0,
                  usage,
              }
            : {}),
    };
    const result = {
        id: job._id,
        userId: job.user_id,
        threadId: job.thread_id,
        messageId: job.message_id,
        model: job.model,
        kind: job.kind,
        status: job.status,
        content: reset ? contentBase : job.content,
        usage,
        reasoning:
            reset
                ? reasoningBase
                : typeof job.reasoning === 'string'
                  ? job.reasoning
                  : '',
        generationId: job.generation_id,
        historyPhase: job.history_phase,
        syncProviderId: job.sync_provider_id,
        chunksReceived: reset ? 0 : job.chunks_received,
        startedAt: job.started_at,
        lastActivityAt: now,
        completedAt: job.completed_at,
        error: job.error,
        tool_calls: job.tool_calls,
        workflow_state: job.workflow_state,
        execution: job.execution,
        leaseOwner,
        leaseExpiresAt,
        attempts,
    };
    return { patch, result };
}

// ============================================================
// MUTATIONS
// ============================================================

/**
 * `backgroundJobs.create` (internal mutation)
 *
 * Purpose:
 * Creates a new streaming job record for a user and thread.
 *
 * Behavior:
 * - Initializes `status` to `streaming`
 * - Initializes content and chunk counters
 */
export const create = internalMutation({
    args: {
        user_id: v.string(),
        thread_id: v.string(),
        message_id: v.string(),
        model: v.string(),
        kind: v.optional(v.union(v.literal('chat'), v.literal('workflow'))),
        tool_calls: v.optional(v.any()),
        workflow_state: v.optional(v.any()),
        execution: v.optional(v.any()),
        idempotency_key: v.optional(v.string()),
        generation_id: v.optional(v.string()),
        sync_provider_id: v.optional(v.string()),
        history_phase: v.optional(v.string()),
        initial_content: v.optional(v.string()),
        initial_reasoning: v.optional(v.string()),
        max_concurrent_jobs: v.number(),
        max_concurrent_jobs_per_user: v.number(),
        max_concurrent_jobs_per_workspace: v.optional(v.number()),
    },
    handler: async (ctx, args) => {
        if (args.execution?.delegationWait !== undefined || args.execution?.delegationDispatch !== undefined)
            throw new Error('Delegation requires a fenced transition');
        if (args.idempotency_key) {
            const matching = await ctx.db
                .query('background_jobs')
                .withIndex('by_user_idempotency', (q) =>
                    q
                        .eq('user_id', args.user_id)
                        .eq('idempotency_key', args.idempotency_key)
                )
                .collect();
            const existing = matching[0];
            if (existing) {
                if (
                    existing.status === 'streaming' &&
                    existing.kind !== 'workflow' &&
                    existing.execution === undefined
                ) {
                    await patchJob(ctx, existing, {
                        status: 'error',
                        error:
                            'Background job predates durable recovery. Retry the message.',
                        completed_at: Date.now(),
                    });
                }
                return existing._id;
            }
            const cancelMatches = await ctx.db
                .query('background_admission_cancels')
                .withIndex('by_user_admission', (q) =>
                    q
                        .eq('user_id', args.user_id)
                        .eq('admission_id', args.idempotency_key!)
                )
                .collect();
            const cancel = cancelMatches[0];
            if (cancel && cancel.expires_at > Date.now()) {
                // A Stop was recorded before this admission committed.
                return { kind: 'cancelled' as const };
            }
        }

        // Validate only new envelopes. Replays above retain their original
        // admission identity; this view never rewrites persisted receipt input.
        const history = args.execution?.history;
        if (history !== undefined) {
            if (!history || typeof history.generationId !== 'string' || !history.generationId || !history.assistantMessage) throw new Error('Invalid background history record');
            for (const [tableName, row] of [['threads', history.thread], ['messages', history.userMessage],
                ['messages', history.assistantMessage]] as const) {
                if (row === undefined) continue;
                if (!row || typeof row !== 'object') throw new Error('Invalid background history record');
                nextSyncClock(row.clock);
                const hlc = row.hlc ?? 'background';
                const opId = '00000000-0000-4000-8000-000000000000';
                prepareSyncWrite({ tableName, pk: row.id, operation: 'put',
                    payload: { ...row, ...(tableName === 'messages' && !row.order_key ? { order_key: hlc } : {}), op_id: opId },
                    stamp: { deviceId: `background:${history.generationId}`, opId, hlc, clock: row.clock } });
            }
        }

        // Convex mutations are serialized transactions, so the count checks
        // and insert form one atomic admission decision across instances.
        const active = await ctx.db
            .query('background_jobs')
            .withIndex('by_status', (q) => q.eq('status', 'streaming'))
            .collect();
        // Jobs admitted before resumable execution payloads existed cannot be
        // safely claimed after a rolling upgrade. Terminalize them atomically
        // so they neither hang forever nor consume all admission capacity.
        const recoverable = active.filter(
            (job) => job.kind === 'workflow' || job.execution !== undefined
        );
        for (const job of active) {
            if (job.kind === 'workflow' || job.execution !== undefined)
                continue;
            await patchJob(ctx, job, {
                status: 'error',
                error:
                    'Background job predates durable recovery. Retry the message.',
                completed_at: Date.now(),
            });
        }
        const runnable = recoverable.filter(
            (job) => !isWait(job) && !job.execution?.clientToolCall
        );
        const parked = recoverable.filter(
            (job) => isWait(job) || Boolean(job.execution?.clientToolCall)
        );
        if (runnable.filter(job => job.execution?.workspaceId === args.execution?.workspaceId).length >=
            (args.max_concurrent_jobs_per_workspace ?? args.max_concurrent_jobs)) return { kind: 'capacity' as const };
        if (runnable.length >= args.max_concurrent_jobs) {
            return { kind: 'capacity' as const };
        }
        const activeForUser = runnable.filter(
            (job) => job.user_id === args.user_id
        ).length;
        if (activeForUser >= args.max_concurrent_jobs_per_user) {
            return { kind: 'capacity' as const };
        }
        if (
            parked.length >= args.max_concurrent_jobs ||
            parked.filter((job) => job.user_id === args.user_id).length >=
                args.max_concurrent_jobs_per_user
        ) {
            return { kind: 'capacity' as const };
        }

        const now = Date.now();
        const jobId = await ctx.db.insert('background_jobs', {
            user_id: args.user_id,
            thread_id: args.thread_id,
            message_id: args.message_id,
            model: args.model,
            kind: args.kind ?? 'chat',
            status: 'streaming',
            content: args.initial_content ?? '',
            reasoning: args.initial_reasoning ?? '',
            ...(args.generation_id !== undefined
                ? { generation_id: args.generation_id }
                : {}),
            ...(args.sync_provider_id !== undefined
                ? { sync_provider_id: args.sync_provider_id }
                : {}),
            history_phase: args.history_phase ?? 'ready',
            ...(args.history_phase === 'admission_pending' ? { history_retry_at: now } : {}),
            chunks_received: 0,
            ...(args.tool_calls !== undefined
                ? { tool_calls: args.tool_calls }
                : {}),
            ...(args.workflow_state !== undefined
                ? { workflow_state: args.workflow_state }
                : {}),
            ...(args.execution !== undefined
                ? { execution: args.execution }
                : {}),
            ...(args.idempotency_key !== undefined
                ? { idempotency_key: args.idempotency_key }
                : {}),
            attempts: 0,
            started_at: now,
            last_activity_at: now
        });

        await ctx.db.insert('background_job_controls', {
            job_id: jobId, user_id: args.user_id, status: 'streaming', attempts: 0, revision: 0,
            workspace_id: typeof args.execution?.workspaceId === 'string' ? args.execution.workspaceId : undefined,
        });
        return { kind: 'created' as const, jobId };
    },
});

/**
 * `backgroundJobs.requestAdmissionCancel` (internal mutation)
 *
 * Purpose:
 * Durably cancels an admission, aborting a committed streaming job when one
 * exists and otherwise leaving a marker that creation observes atomically.
 */
export const requestAdmissionCancel = internalMutation({
    args: {
        user_id: v.string(),
        admission_id: v.string(),
        ttl_ms: v.number(),
    },
    handler: async (ctx, args) => {
        const now = Date.now();
        const existingMarker = (
            await ctx.db
                .query('background_admission_cancels')
                .withIndex('by_user_admission', (q) =>
                    q
                        .eq('user_id', args.user_id)
                        .eq('admission_id', args.admission_id)
                )
                .collect()
        )[0];
        if (existingMarker) {
            await ctx.db.patch(existingMarker._id, {
                expires_at: now + args.ttl_ms,
            });
        } else {
            await ctx.db.insert('background_admission_cancels', {
                user_id: args.user_id,
                admission_id: args.admission_id,
                expires_at: now + args.ttl_ms,
            });
        }

        const matching = await ctx.db
            .query('background_jobs')
            .withIndex('by_user_idempotency', (q) =>
                q
                    .eq('user_id', args.user_id)
                    .eq('idempotency_key', args.admission_id)
            )
            .collect();
        const job = matching[0];
        if (!job) {
            return { aborted: false, pending: true };
        }
        if (job.status === 'streaming') {
            await stopStreamingJob(ctx, job);
            return { aborted: true, jobId: job._id, pending: false };
        }
        return { aborted: false, jobId: job._id, pending: false };
    },
});

/**
 * `backgroundJobs.get` (internal query)
 *
 * Purpose:
 * Retrieves a job by ID with an exact user ownership check.
 *
 * Authorization:
 * - The job must belong to the server-resolved `user_id`.
 */
/** Resolve an admission's durable job ID without crossing its owner boundary. */
export const findByIdempotencyKey = internalQuery({
    args: { user_id: v.string(), idempotency_key: v.string() },
    handler: async (ctx, args) => {
        const job = await ctx.db.query('background_jobs')
            .withIndex('by_user_idempotency', q => q.eq('user_id', args.user_id).eq('idempotency_key', args.idempotency_key))
            .first();
        return job?._id ?? null;
    },
});

/** Stop and admission can settle in either order. Decide eligibility from
 * the owned job and return that exact state in the same transaction. */
export const completeAdmissionHistoryPhase = internalMutation({
    args: { job_id: v.id('background_jobs'), user_id: v.string() },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job || job.user_id !== args.user_id) return null;
        if (job.history_phase !== 'admission_pending') return projectJob(job);
        const phase = job.status === 'streaming' ? 'ready' : 'finalization_pending';
        await patchJob(ctx, job, { history_phase: phase });
        return projectJob({ ...job, history_phase: phase });
    },
});

export const get = internalQuery({
    args: {
        job_id: v.id('background_jobs'),
        user_id: v.string(),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job) return null;

        if (job.user_id !== args.user_id) {
            return null;
        }

        return projectJob(job);
    },
});

export function projectJob(job: Doc<'background_jobs'>) {
    return {
        id: job._id,
        userId: job.user_id,
        threadId: job.thread_id,
        messageId: job.message_id,
        model: job.model,
        kind: job.kind,
        status: job.status,
        content: job.content,
        reasoning: job.reasoning ?? '',
        usage: readRequestUsage(job.usage),
        generation_id: job.generation_id,
        history_phase: job.history_phase,
        sync_provider_id: job.sync_provider_id,
        chunksReceived: job.chunks_received,
        startedAt: job.started_at,
        lastActivityAt: job.last_activity_at ?? job.started_at,
        completedAt: job.completed_at,
        error: job.error,
        tool_calls: job.tool_calls,
        workflow_state: job.workflow_state,
        execution: job.execution,
        leaseOwner: job.lease_owner,
        leaseExpiresAt: job.lease_expires_at,
        attempts: job.attempts ?? 0,
    };
}

/**
 * `backgroundJobs.update` (internal mutation)
 *
 * Purpose:
 * Appends streamed content and updates progress counters.
 *
 * Constraints:
 * - No-op if the job is not in `streaming` state.
 */
export const update = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        content_chunk: v.optional(v.string()),
        reasoning_chunk: v.optional(v.string()),
        usage: v.optional(v.any()),
        chunks_received: v.optional(v.number()),
        tool_calls: v.optional(v.any()),
        workflow_state: v.optional(v.any()),
        lease_owner: v.optional(v.string()),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job || isWait(job) || job.status !== 'streaming' || job.execution?.cancellationRequestedAt !== undefined) return false;
        if (
            (job.lease_owner !== undefined || args.lease_owner !== undefined) &&
            (job.lease_owner !== args.lease_owner ||
                (job.lease_expires_at ?? 0) <= Date.now())
        ) {
            return false;
        }

        const patch: Record<string, unknown> = {
            last_activity_at: Date.now()
        };

        if (args.content_chunk !== undefined) {
            patch.content = job.content + args.content_chunk;
        }
        if (args.reasoning_chunk !== undefined) {
            patch.reasoning = (job.reasoning ?? '') + args.reasoning_chunk;
        }
        const usage = readRequestUsage(args.usage);
        if (usage) patch.usage = usage;
        if (args.chunks_received !== undefined) {
            patch.chunks_received = args.chunks_received;
        }
        if (args.tool_calls !== undefined) {
            patch.tool_calls = args.tool_calls;
        }
        if (args.workflow_state !== undefined) {
            patch.workflow_state = args.workflow_state;
        }

        if (Object.keys(patch).length > 0) {
            await patchJob(ctx, job, patch);
        }
        return true;
    },
});

/**
 * `backgroundJobs.complete` (internal mutation)
 *
 * Purpose:
 * Marks a job as completed and stores final content.
 */
export const complete = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        content: v.string(),
        tool_calls: v.optional(v.any()),
        workflow_state: v.optional(v.any()),
        lease_owner: v.optional(v.string()),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job || isWait(job) || job.status !== 'streaming') return false;
        if (
            (job.lease_owner !== undefined || args.lease_owner !== undefined) &&
            (job.lease_owner !== args.lease_owner ||
                (job.lease_expires_at ?? 0) <= Date.now())
        ) {
            return false;
        }

        const patch: Record<string, unknown> = {
            status: 'complete',
            content: args.content,
            completed_at: Date.now(),
            last_activity_at: Date.now()
        };
        if (args.tool_calls !== undefined) {
            patch.tool_calls = args.tool_calls;
        }
        if (args.workflow_state !== undefined) {
            patch.workflow_state = args.workflow_state;
        }
        await patchJob(ctx, job, patch);
        return true;
    },
});

/**
 * `backgroundJobs.fail` (internal mutation)
 *
 * Purpose:
 * Marks a job as failed and stores an error string.
 */
export const fail = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        error: v.string(),
        lease_owner: v.optional(v.string()),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job || isWait(job) || job.status !== 'streaming') return false;
        if (
            (job.lease_owner !== undefined || args.lease_owner !== undefined) &&
            (job.lease_owner !== args.lease_owner ||
                (job.lease_expires_at ?? 0) <= Date.now())
        ) {
            return false;
        }

        await patchJob(ctx, job, {
            status: 'error',
            error: args.error,
            completed_at: Date.now(),
            last_activity_at: Date.now()
        });
        return true;
    },
});

/** Atomically claim a specific recoverable job. */
/**
 * `backgroundJobs.saveTerminalSnapshot` (internal mutation)
 *
 * Purpose:
 * Atomically persists the terminal generation snapshot and marks history
 * finalization pending. The canonical history worker consumes this snapshot.
 */
export const saveTerminalSnapshot = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        status: v.union(
            v.literal('complete'),
            v.literal('error'),
            v.literal('aborted')
        ),
        content: v.string(),
        reasoning: v.string(),
        tool_calls: v.optional(v.any()),
        error: v.optional(v.string()),
        completed_at: v.number(),
        usage: v.optional(v.any()),
        lease_owner: v.optional(v.string()),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job || isWait(job) || job.status !== 'streaming' || (job.execution?.cancellationRequestedAt !== undefined && args.status !== 'aborted')) return false;
        if (
            (job.lease_owner !== undefined || args.lease_owner !== undefined) &&
            (job.lease_owner !== args.lease_owner ||
                (job.lease_expires_at ?? 0) <= Date.now())
        ) {
            return false;
        }
        const patch: Record<string, unknown> = {
            status: args.status,
            content: args.content,
            reasoning: args.reasoning,
            error: args.error,
            completed_at: args.completed_at,
            history_phase: 'finalization_pending',
            lease_owner: undefined,
            lease_expires_at: undefined,
        };
        if (args.tool_calls !== undefined) {
            patch.tool_calls = args.tool_calls;
        }
        const usage = readRequestUsage(args.usage);
        if (usage) patch.usage = usage;
        await patchJob(ctx, job, patch);
        return true;
    },
});

/**
 * `backgroundJobs.setHistoryPhase` (internal mutation)
 *
 * Purpose:
 * Conditionally updates the durable history phase. Supplying `from` prevents a
 * late failure from moving `committed` back to `finalization_pending`.
 */
export const setHistoryPhase = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        phase: v.string(),
        from: v.optional(v.array(v.string())),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job) return false;
        const current = job.history_phase ?? 'ready';
        if (args.from && !args.from.includes(current)) return false;
        await patchJob(ctx, job, { history_phase: args.phase });
        return true;
    },
});

const claimLimits = v.optional(v.object({ total: v.number(), user: v.number(), workspace: v.number() }));
type SlotLimits = { total: number; user: number; workspace: number };

function hasLiveLease(job: Doc<'background_jobs'>, now: number) {
    return job.lease_owner !== undefined && (job.lease_expires_at ?? 0) > now;
}

export function isWait(job: Doc<'background_jobs'>) {
    return job.delegation_deadline !== undefined || job.execution?.delegationWait !== undefined;
}

function preservesDelegation(job: Doc<'background_jobs'>, next: any) {
    const current = job.execution;
    return !isWait(job) && next?.delegationWait === undefined &&
        (current?.delegationRecoveryPolicy === undefined ||
            (current.workspaceId === next?.workspaceId && current.apiKeyCiphertext === next.apiKeyCiphertext &&
             current.referer === next.referer && current.credentialSource === next.credentialSource &&
             JSON.stringify(current.history) === JSON.stringify(next.history))) &&
        current?.delegationRecoveryPolicy === next?.delegationRecoveryPolicy &&
        current?.delegationDispatchSequence === next?.delegationDispatchSequence &&
        JSON.stringify(current?.delegationDefaults) === JSON.stringify(next?.delegationDefaults) &&
        JSON.stringify(current?.delegationDispatch) === JSON.stringify(next?.delegationDispatch);
}

function canClaim(job: Doc<'background_jobs'>, now: number) {
    return !isWait(job) && job.status === 'streaming' && job.kind !== 'workflow' && job.execution !== undefined &&
        job.execution.clientToolCall === undefined && (job.history_phase ?? 'ready') === 'ready' &&
        !hasLiveLease(job, now);
}

async function readWorkerSlots(ctx: MutationCtx, now: number, candidates?: Doc<'background_jobs'>[]) {
    const jobs = ctx.db.query('background_jobs').withIndex('by_status', q => q.eq('status', 'streaming'));
    let total = 0;
    const byUser = new Map<string, number>();
    const byWorkspace = new Map<string | undefined, number>();
    for await (const job of jobs) {
        if (isWait(job) || job.execution?.clientToolCall !== undefined) continue;
        if (job.kind !== 'workflow' && !hasLiveLease(job, now)) {
            if (candidates && canClaim(job, now)) candidates.push(job);
            continue;
        }
        total++;
        const workspace = job.execution?.workspaceId;
        byUser.set(job.user_id, (byUser.get(job.user_id) ?? 0) + 1);
        byWorkspace.set(workspace, (byWorkspace.get(workspace) ?? 0) + 1);
    }
    return { total, byUser, byWorkspace };
}

function hasWorkerSlot(job: Doc<'background_jobs'>, slots: Awaited<ReturnType<typeof readWorkerSlots>>, limits?: SlotLimits) {
    return !limits || job.execution?.cancellationRequestedAt !== undefined || (
        slots.total < limits.total &&
        (slots.byUser.get(job.user_id) ?? 0) < limits.user &&
        (slots.byWorkspace.get(job.execution?.workspaceId) ?? 0) < limits.workspace
    );
}

export const claim = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        lease_owner: v.string(),
        lease_ms: v.number(), limits: claimLimits,
    },
    handler: async (ctx, args) => {
        const now = Date.now();
        const leaseExpiresAt = now + Math.max(1, args.lease_ms);
        const job = await ctx.db.get(args.job_id);
        if (!job || !canClaim(job, now)) return null;
        if (args.limits && job.execution?.cancellationRequestedAt === undefined &&
            !hasWorkerSlot(job, await readWorkerSlots(ctx, now), args.limits)) return null;
        const { patch, result } = claimJobRecord(
            job,
            args.lease_owner,
            leaseExpiresAt,
            now
        );
        await patchJob(ctx, job, patch);
        return result;
    },
});

/** Atomically claim the next unowned or expired recoverable job. */
export const claimNext = internalMutation({
    args: {
        lease_owner: v.string(),
        lease_ms: v.number(), limits: claimLimits,
    },
    handler: async (ctx, args) => {
        const now = Date.now();
        const leaseExpiresAt = now + Math.max(1, args.lease_ms);
        const candidates: Doc<'background_jobs'>[] = [];
        const slots = await readWorkerSlots(ctx, now, candidates);
        const job = candidates.find(candidate => hasWorkerSlot(candidate, slots, args.limits));
        if (!job) return null;
        const { patch, result } = claimJobRecord(job, args.lease_owner, leaseExpiresAt, now);
        await patchJob(ctx, job, patch);
        return result;
    },
});

/** Renew a claim only while the caller still owns a live lease. */
export const renewLease = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        lease_owner: v.string(),
        lease_ms: v.number(),
    },
    handler: async (ctx, args) => {
        const now = Date.now();
        const job = await ctx.db.get(args.job_id);
        if (
            !job ||
            (job.status !== 'streaming' && !isWait(job)) ||
            job.lease_owner !== args.lease_owner ||
            (job.lease_expires_at ?? 0) <= now
        ) {
            return false;
        }
        await patchJob(ctx, job, {
            ...(isWait(job) && { delegation_due: now + Math.max(1, args.lease_ms) }),
            lease_expires_at: now + Math.max(1, args.lease_ms),
            last_activity_at: now
        });
        return true;
    },
});

/** Persist a recovery checkpoint under the active lease. */
export const updateExecution = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        execution: v.any(),
        lease_owner: v.string(),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (
            !job || !preservesDelegation(job, args.execution) ||
            job.status !== 'streaming' || job.execution?.cancellationRequestedAt !== undefined ||
            job.lease_owner !== args.lease_owner ||
            (job.lease_expires_at ?? 0) <= Date.now()
        ) {
            return false;
        }
        await patchJob(ctx, job, {
            execution: args.execution,
            last_activity_at: Date.now()
        });
        return true;
    },
});

/** Claim a browser-only tool call so competing tabs cannot execute it twice. */
export const claimClientTool = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        user_id: v.string(),
        call_id: v.string(),
        claim_token: v.string(),
        claim_expires_at: v.number(),
    },
    handler: async (ctx, args) => {
        const now = Date.now();
        const job = await ctx.db.get(args.job_id);
        const execution = job?.execution as any;
        const pending = execution?.clientToolCall;
        if (
            !job ||
            job.user_id !== args.user_id ||
            job.status !== 'streaming' ||
            !pending ||
            pending.callId !== args.call_id ||
            (pending.claimToken && (pending.claimExpiresAt ?? 0) > now)
        ) return null;
        const nextExecution = {
            ...execution,
            clientToolCall: {
                ...pending,
                claimToken: args.claim_token,
                claimExpiresAt: args.claim_expires_at,
                // Bind this claim to the exact arguments the user is about to
                // review. If the parked call is re-parked with different
                // arguments, the fresh object carries no token; if arguments
                // are mutated in place, the fingerprint check in
                // settleClientTool rejects the stale claim.
                claimFingerprint: pending.argumentFingerprint,
            },
        };
        await patchJob(ctx, job, {
            execution: nextExecution,
            last_activity_at: now,
        });
        return {
            id: job._id,
            userId: job.user_id,
            threadId: job.thread_id,
            messageId: job.message_id,
            model: job.model,
            status: job.status,
            content: job.content,
            reasoning: job.reasoning ?? '',
            usage: readRequestUsage(job.usage),
            chunksReceived: job.chunks_received,
            startedAt: job.started_at,
            lastActivityAt: now,
            tool_calls: job.tool_calls,
            execution: nextExecution,
            attempts: job.attempts ?? 0,
        };
    },
});

/** Accept a claimed browser result and release the parked server lease. */
export const settleClientTool = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        user_id: v.string(),
        call_id: v.string(),
        claim_token: v.string(),
        execution: v.any(),
        tool_calls: v.any(),
    },
    handler: async (ctx, args) => {
        const now = Date.now();
        const job = await ctx.db.get(args.job_id);
        const pending = (job?.execution as any)?.clientToolCall;
        if (
            !job || !preservesDelegation(job, args.execution) ||
            job.user_id !== args.user_id ||
            job.status !== 'streaming' ||
            !pending ||
            pending.callId !== args.call_id ||
            pending.claimToken !== args.claim_token ||
            (pending.claimExpiresAt ?? 0) <= now ||
            // The claim was granted for a specific argument digest. If the
            // parked arguments changed since (replacement race or in-place
            // mutation), this approval must not authorize the new arguments.
            // Claims granted before the fingerprint existed skip this check.
            (pending.claimFingerprint !== undefined &&
                pending.argumentFingerprint !== pending.claimFingerprint)
        ) return false;
        await patchJob(ctx, job, {
            execution: args.execution,
            tool_calls: args.tool_calls,
            lease_owner: undefined,
            lease_expires_at: undefined,
            last_activity_at: now,
        });
        return true;
    },
});

/**
 * `backgroundJobs.abort` (internal mutation)
 *
 * Purpose:
 * Requests cancellation of an active streaming job.
 *
 * Behavior:
 * - Returns `false` when the job is missing, not owned, or not streaming.
 */
async function stopStreamingJob(ctx: MutationCtx, job: Doc<'background_jobs'>) {
    const now = Date.now();
    if (!isWait(job) && job.kind !== 'workflow' && job.execution && !job.execution.clientToolCall &&
        job.lease_owner && (job.lease_expires_at ?? 0) > now) {
        await patchJob(ctx, job, { execution: { ...job.execution,
            cancellationRequestedAt: job.execution.cancellationRequestedAt ?? now } });
        return;
    }
    await patchJob(ctx, job, {
        ...(isWait(job) ? { delegation_due: now,
            execution: { ...job.execution, delegationWait: { ...job.execution.delegationWait, nextCheckAt: now } } } : {}),
        status: 'aborted', completed_at: now, last_activity_at: now, lease_owner: undefined, lease_expires_at: undefined,
        history_phase: job.generation_id !== undefined && (job.history_phase ?? 'ready') === 'ready'
            ? 'finalization_pending' : job.history_phase,
    });
}

export const abort = internalMutation({
    args: {
        job_id: v.id('background_jobs'),
        user_id: v.string(),
    },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job) return false;

        if (job.user_id !== args.user_id) {
            return false;
        }

        // Can only abort streaming jobs
        if (job.status !== 'streaming') {
            return false;
        }

        await stopStreamingJob(ctx, job);
        return true;
    },
});

/**
 * `backgroundJobs.checkAborted` (internal query)
 *
 * Purpose:
 * Lightweight polling endpoint to determine whether a job has been aborted.
 *
 * Behavior:
 * - Returns `true` when the job does not exist to allow callers to stop work.
 */
export const checkAborted = internalQuery({
    args: {
        job_id: v.id('background_jobs'),
    },
    handler: async (ctx, args) => {
        const control = await readJobControl(ctx, args.job_id);
        return !control || control.status === 'aborted' || control.cancel_requested === true;
    },
});

/**
 * `backgroundJobs.cleanup` (internal mutation)
 *
 * Purpose:
 * Cleans up timed-out streaming jobs and removes stale completed jobs.
 *
 * Behavior:
 * - Times out streaming jobs older than `timeout_ms`
 * - Deletes completed, errored, or aborted jobs older than `retention_ms`
 */
export const cleanup = internalMutation({
    args: {
        timeout_ms: v.optional(v.number()),
        retention_ms: v.optional(v.number()),
    },
    handler: async (ctx, args) => {
        const timeoutMs = args.timeout_ms ?? 5 * 60 * 1000; // 5 minutes
        const retentionMs = args.retention_ms ?? 5 * 60 * 1000; // 5 minutes
        const now = Date.now();
        let cleaned = 0;

        // Get streaming jobs that have timed out (batched)
        const streamingJobs = await readJobBatch(ctx.db
            .query('background_jobs')
            .withIndex('by_status', (q) => q.eq('status', 'streaming')), CLEANUP_BATCH_SIZE);

        for (const job of streamingJobs) {
            if (isWait(job)) continue;
            const idleAge = now - (job.last_activity_at ?? job.started_at);
            if (job.kind !== 'workflow' && job.execution === undefined) {
                await patchJob(ctx, job, {
                    status: 'error',
                    error:
                        'Background job predates durable recovery. Retry the message.',
                    completed_at: now,
                    history_phase:
                        job.generation_id !== undefined &&
                        (job.history_phase ?? 'ready') === 'ready'
                            ? 'finalization_pending'
                            : job.history_phase,
                });
                cleaned++;
            } else if (idleAge > timeoutMs) {
                await patchJob(ctx, job, {
                    status: 'error',
                    lease_owner: undefined, lease_expires_at: undefined,
                    error: job.execution?.delegationDispatch === undefined ? 'Job timed out' : JSON.stringify({
                        error: { code: 'ERR_MODEL_OUTCOME_UNKNOWN', source: 'provider', retryable: false,
                            message: 'Model request outcome is unknown.' },
                    }),
                    completed_at: now,
                    history_phase:
                        job.generation_id !== undefined &&
                        (job.history_phase ?? 'ready') === 'ready'
                            ? 'finalization_pending'
                            : job.history_phase,
                });
                cleaned++;
            }
        }

        // Get completed jobs that are stale (batched)
        for (const status of ['complete', 'error', 'aborted'] as const) {
            const jobs = await readJobBatch(ctx.db
                .query('background_jobs')
                .withIndex('by_status', (q) => q.eq('status', status)), CLEANUP_BATCH_SIZE);

            for (const job of jobs) {
                const completedAge = now - (job.completed_at ?? job.started_at);
                const historyPhase = job.history_phase ?? 'ready';
                const historySettled =
                    historyPhase === 'ready' ||
                    historyPhase === 'committed' ||
                    historyPhase === 'superseded';
                if (completedAge > retentionMs && historySettled && !isWait(job)) {
                    if (job.delegation_parent) {
                        const parent = await ctx.db.get(job.delegation_parent);
                        if (parent && (parent.status === 'streaming' || isWait(parent) ||
                            ['admission_pending', 'finalization_pending'].includes(parent.history_phase ?? ''))) continue;
                    }
                    const control = await findJobControl(ctx, job._id);
                    if (control) await ctx.db.delete(control._id);
                    await ctx.db.delete(job._id);
                    cleaned++;
                }
            }
        }

        return cleaned;
    },
});

/**
 * `backgroundJobs.getActiveCount` (internal query)
 *
 * Purpose:
 * Returns the number of worker-active jobs; browser handoffs have no worker lease.
 */
export const getActiveCount = internalQuery({
    args: {},
    handler: async (ctx) => {
        const jobs = await ctx.db
            .query('background_jobs')
            .withIndex('by_status', (q) => q.eq('status', 'streaming'))
            .collect();

        return jobs.filter((job) => !isWait(job) && !job.execution?.clientToolCall).length;
    },
});

/**
 * Restart blockers across the durable store, including parked tools/workflows
 * and terminal jobs with unsettled admission/history. Return a lower-bound
 * count (0 or 1): loading pages of large snapshots can exceed Convex's byte
 * budget even with few records. Stop on the first blocker. A failed read
 * must block shutdown, including when the host permits persisted waits.
 */
export const getShutdownBlockerCount = internalQuery({
    args: { allow_persisted_delegation: v.optional(v.boolean()) },
    handler: async (ctx, args) => {
        const jobs = () => ctx.db.query('background_jobs');
        if (!args.allow_persisted_delegation) {
            if (await jobs().withIndex('by_status', q => q.eq('status', 'streaming')).first()) return 1;
            if (await jobs().withIndex('by_delegation_deadline', q => q.gt('delegation_deadline', undefined)).first()) return 1;
            for (const phase of ['admission_pending', 'finalization_pending']) {
                if (await jobs().withIndex('by_history_phase', q => q.eq('history_phase', phase)).first()) return 1;
            }
            return 0;
        }

        // Existing jobs without a restart marker stay conservative. A parked
        // lease can expire between queries without any write to the job.
        const now = Date.now();
        if (await jobs().withIndex('by_restart_status', q => q.gt('restart_after', now)).first()) return 1;
        if (await jobs().withIndex('by_restart_wait', q =>
            q.eq('restart_after', undefined).gt('delegation_deadline', undefined)).first()) return 1;
        if (await jobs().withIndex('by_restart_status', q =>
            q.eq('restart_after', undefined).eq('status', 'streaming')).first()) return 1;
        for (const phase of ['admission_pending', 'finalization_pending']) {
            if (await jobs().withIndex('by_restart_history', q =>
                q.eq('restart_after', undefined).eq('history_phase', phase)).first()) return 1;
        }
        return 0;
    },
});

/** Delay a failed delivery without allowing a later attempt to shorten its deadline. */
export const deferHistoryRetry = internalMutation({
    args: { job_id: v.id('background_jobs'), user_id: v.string(), min_delay_ms: v.optional(v.number()) },
    handler: async (ctx, args) => {
        const job = await ctx.db.get(args.job_id);
        if (!job || job.user_id !== args.user_id ||
            (job.history_phase !== 'admission_pending' && job.history_phase !== 'finalization_pending')) return;
        const delay = args.min_delay_ms ?? 0;
        const minimum = job.execution?.delegationRecoveryPolicy === 'v1' ? 30_000 : 15_000;
        const due = Date.now() + Math.max(minimum, Number.isFinite(delay) ? delay : 0);
        await ctx.db.patch(job._id, { history_retry_at: Math.max(job.history_retry_at ?? 0, due) });
    },
});

export const listPendingHistory = internalQuery({
    args: { limit: v.number() },
    handler: async (ctx, args) => {
        const limit = Math.max(1, Math.min(100, Math.floor(args.limit)));
        const now = Date.now();
        // Missing times on pre-upgrade jobs precede numeric values in this index.
        // Apply the deadline before the batch limit so a failed job frees its slot.
        const jobs = await Promise.all(['admission_pending', 'finalization_pending'].map(phase =>
            readJobBatch(ctx.db.query('background_jobs').withIndex('by_available_history', q =>
                q.eq('history_phase', phase).eq('history_waiting', undefined).lte('history_retry_at', now)), limit)
        ));
        return jobs.flat()
            .sort((left, right) => (left.history_retry_at ?? left.started_at) -
                (right.history_retry_at ?? right.started_at) || left.started_at - right.started_at)
            .slice(0, limit)
            .map(projectJob);
    },
});

async function findJobControl(ctx: QueryCtx | MutationCtx, jobId: Id<'background_jobs'>) {
    return ctx.db.query('background_job_controls').withIndex('by_job', q => q.eq('job_id', jobId)).first();
}

async function readJobControl(ctx: QueryCtx | MutationCtx, jobId: Id<'background_jobs'>) {
    const control = await findJobControl(ctx, jobId);
    if (control) return control;
    // Existing in-flight jobs finish normally across a scaffold upgrade.
    const job = await ctx.db.get(jobId);
    return job ? { user_id: job.user_id, status: job.status, attempts: job.attempts ?? 0,
        lease_owner: job.lease_owner, workspace_id: job.execution?.workspaceId, cancel_requested: job.execution?.cancellationRequestedAt !== undefined, revision: undefined } : null;
}

/** Small monotonic revision lets remote viewers skip unchanged large snapshots.
 * Lifecycle, output, tool state and usage changes advance it in the same mutation.
 */
export async function patchJob(ctx: MutationCtx, current: Doc<'background_jobs'>, patch: Record<string, any>) {
    const jobId = current._id;
    if (['status', 'history_phase', 'delegation_deadline', 'lease_owner', 'lease_expires_at', 'execution']
        .some(key => key in patch)) {
        const next = { ...current, ...patch };
        const delegated = next.kind !== 'workflow' && (next.delegation_deadline !== undefined ||
            (next.status !== 'streaming' && next.execution?.delegationRecoveryPolicy === 'v1' &&
                (next.history_phase === 'admission_pending' || next.history_phase === 'finalization_pending')));
        // An incomplete lease never grants permission to restart. A finished
        // delegation drops the marker when its last pending phase settles.
        patch.restart_after = !delegated ? undefined :
            next.lease_owner === undefined && next.lease_expires_at === undefined ? 0 :
            next.lease_owner && Number.isSafeInteger(next.lease_expires_at) && next.lease_expires_at! > 0
                ? next.lease_expires_at : Number.MAX_SAFE_INTEGER;
    }

    // Stopped parents must retain their child links until the coordinator
    // stages a terminal snapshot. Exclude them before the due queue's limit.
    if ('execution' in patch) {
        const execution = patch.execution;
        const projection = execution?.delegationTerminalProjection;
        const ready = projection?.version === 1 && typeof projection.workspaceRevision === 'string' &&
            /^(0|[1-9][0-9]{0,15})$/.test(projection.workspaceRevision) &&
            (projection.parentThreadUnavailable === undefined || projection.parentThreadUnavailable === true);
        patch.history_waiting = execution?.delegationQuarantinedAt !== undefined ||
            (execution?.delegationWait !== undefined && !ready) ? true : undefined;
    }
    if (patch.history_phase !== undefined && !('history_retry_at' in patch)) {
        if (current.history_phase !== patch.history_phase) {
            patch.history_retry_at = patch.history_phase === 'admission_pending' ||
                patch.history_phase === 'finalization_pending' ? Date.now() : undefined;
        }
    }
    await ctx.db.patch(jobId, patch);
    if (!['status', 'attempts', 'lease_owner', 'execution', 'content', 'reasoning', 'tool_calls',
        'workflow_state', 'usage', 'chunks_received'].some(key => key in patch)) return;
    const control = await findJobControl(ctx, jobId);
    if (!control) return; // Legacy jobs use the safe full-record read fallback.
    await ctx.db.patch(control._id, {
        revision: control.revision + 1,
        ...('status' in patch ? { status: patch.status } : {}),
        ...('attempts' in patch ? { attempts: patch.attempts } : {}),
        ...('lease_owner' in patch ? { lease_owner: patch.lease_owner } : {}),
        ...('execution' in patch ? { workspace_id: patch.execution?.workspaceId, cancel_requested: patch.execution?.cancellationRequestedAt !== undefined } : {}),
    });
}

export const getControl = internalQuery({
    args: { job_id: v.id('background_jobs'), user_id: v.string() },
    handler: async (ctx, args) => {
        const control = await readJobControl(ctx, args.job_id);
        if (!control || control.user_id !== args.user_id) return null;
        return { status: control.status, attempts: control.attempts,
            revision: control.revision,
            leaseOwner: control.lease_owner, workspaceId: control.workspace_id };
    },
});
