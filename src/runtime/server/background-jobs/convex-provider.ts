/**
 * @module server/utils/background-jobs/providers/convex
 *
 * Purpose:
 * Convex-backed background job provider for multi-instance deployments.
 * Jobs persist across restarts and can be shared between servers.
 *
 * Responsibilities:
 * - Persist job lifecycle state in Convex.
 * - Enforce concurrency limits using Convex queries.
 * - Provide poll-based abort checks for streaming loops.
 *
 * Non-Goals:
 * - In-process AbortController support.
 * - Client-facing streaming delivery.
 */

import type {
    BackgroundJobProvider,
    BackgroundJob,
    CreateJobParams,
    JobUpdate,
    AdmissionCancellationResult,
    GenerationHistoryPhase,
    TerminalGenerationSnapshot,
} from '~~/server/utils/background-jobs/types';
import { delegationProvider } from './delegation';
import { getJobConfig } from '~~/server/utils/background-jobs/store';
import { convexInternalApi as internalApi } from '../../utils/convex-api';
import type { GenericId as Id } from 'convex/values';
import { getConvexClient } from '../utils/convex-client';
import { CONVEX_PROVIDER_ID } from '~~/shared/cloud/provider-ids';
import { readRequestUsage } from '~~/shared/chat/compaction';

/**
 * Purpose:
 * Resolve a Convex HTTP client for server-side calls.
 */
function getClient() {
    return getConvexClient();
}

// Older hosts supply only the global and per-user limits.
function slotConfig(): ReturnType<typeof getJobConfig> & { maxConcurrentJobsPerWorkspace?: number } {
    return getJobConfig();
}

function workerSlotLimits() {
    const config = slotConfig();
    return { total: config.maxConcurrentJobs, user: config.maxConcurrentJobsPerUser,
        workspace: config.maxConcurrentJobsPerWorkspace ?? config.maxConcurrentJobs };
}

function toBackgroundJob(job: any): BackgroundJob {
    return {
        id: job.id as string,
        userId: job.userId,
        threadId: job.threadId,
        messageId: job.messageId,
        model: job.model,
        kind: job.kind ?? undefined,
        status: job.status,
        content: job.content,
        reasoning: typeof job.reasoning === 'string' ? job.reasoning : '',
        usage: readRequestUsage(job.usage),
        generationId: job.generation_id ?? job.generationId ?? undefined,
        historyPhase: job.history_phase ?? job.historyPhase ?? undefined,
        syncProviderId: job.sync_provider_id ?? job.syncProviderId ?? undefined,
        chunksReceived: job.chunksReceived,
        startedAt: job.startedAt,
        lastActivityAt: job.lastActivityAt ?? job.startedAt,
        completedAt: job.completedAt ?? undefined,
        error: job.error ?? undefined,
        tool_calls: job.tool_calls ?? undefined,
        workflow_state: job.workflow_state ?? undefined,
        execution: job.execution ?? undefined,
        leaseOwner: job.leaseOwner ?? undefined,
        leaseExpiresAt: job.leaseExpiresAt ?? undefined,
        attempts: job.attempts ?? 0,
    };
}

function assertLeaseWrite(result: unknown, leaseOwner?: string): void {
    if (leaseOwner && result === false) {
        const error = new Error('Background job lease was superseded');
        error.name = 'BackgroundJobLeaseLostError';
        throw error;
    }
}

/**
 * Purpose:
 * Convex provider implementation for background jobs.
 *
 * Constraints:
 * - Abort is detected via polling, not AbortController.
 */
export const convexJobProvider: BackgroundJobProvider = {
    name: CONVEX_PROVIDER_ID,
    ...delegationProvider(toBackgroundJob, workerSlotLimits),

    async createJob(params: CreateJobParams): Promise<string> {
        const client = getClient();
        const config = slotConfig();

        const result = await client.mutation(internalApi.backgroundJobs.create, {
            user_id: params.userId,
            thread_id: params.threadId,
            message_id: params.messageId,
            model: params.model,
            kind: params.kind,
            tool_calls: params.tool_calls,
            workflow_state: params.workflow_state,
            execution: params.execution,
            idempotency_key: params.idempotencyKey,
            generation_id: params.generationId,
            sync_provider_id: params.syncProviderId,
            history_phase: params.historyPhase,
            initial_content: params.initialContent,
            initial_reasoning: params.initialReasoning,
            max_concurrent_jobs: config.maxConcurrentJobs,
            max_concurrent_jobs_per_user: config.maxConcurrentJobsPerUser,
            max_concurrent_jobs_per_workspace: config.maxConcurrentJobsPerWorkspace,
        });

        if (result && typeof result === 'object' && (result as { kind?: string }).kind === 'capacity')
            throw Object.assign(new Error('Max concurrent background jobs reached'), { name: 'BackgroundCapacityError' });
        if (
            result &&
            typeof result === 'object' &&
            (result as { kind?: unknown }).kind === 'cancelled'
        ) {
            const error = new Error(
                `Background admission ${params.idempotencyKey ?? params.messageId} was cancelled`
            );
            error.name = 'AdmissionCancelledError';
            throw error;
        }

        return typeof result === 'string'
            ? result
            : String((result as { jobId: string }).jobId);
    },

    async getJob(jobId: string, userId: string, signal?: AbortSignal): Promise<BackgroundJob | null> {
        const client = getConvexClient(signal);
        const job = await client.query(internalApi.backgroundJobs.get, {
            job_id: jobId as Id<'background_jobs'>,
            user_id: userId,
        });

        if (!job) return null;

        return toBackgroundJob(job);
    },

    async findJobByIdempotencyKey(idempotencyKey, userId) {
        const client = getClient();
        const jobId = await client.query(internalApi.backgroundJobs.findByIdempotencyKey, {
            user_id: userId,
            idempotency_key: idempotencyKey,
        });
        if (!jobId) return null;
        const job = await client.query(internalApi.backgroundJobs.get, {
            job_id: jobId,
            user_id: userId,
        });
        return job ? toBackgroundJob(job) : null;
    },

    progressWritesCheckAbort: true,

    async getJobControl(jobId: string, userId: string, signal?: AbortSignal) {
        return getConvexClient(signal).query(internalApi.backgroundJobs.getControl, { job_id: jobId as Id<'background_jobs'>, user_id: userId });
    },

    async updateJob(jobId: string, update: JobUpdate): Promise<void> {
        const client = getClient();
        const usage = readRequestUsage(update.usage);
        const updatePayload: Record<string, unknown> = {
            job_id: jobId as Id<'background_jobs'>,
            ...(update.contentChunk !== undefined
                ? { content_chunk: update.contentChunk }
                : {}),
            ...(update.reasoningChunk !== undefined
                ? { reasoning_chunk: update.reasoningChunk }
                : {}),
            ...(update.chunksReceived !== undefined
                ? { chunks_received: update.chunksReceived }
                : {}),
            lease_owner: update.leaseOwner,
            ...(usage ? { usage } : {}),
        };

        const extendedUpdatePayload: Record<string, unknown> = {
            ...updatePayload,
            tool_calls: update.tool_calls,
            workflow_state: update.workflow_state,
        };

        const result = await client.mutation(
            internalApi.backgroundJobs.update,
            extendedUpdatePayload
        );
        // Deployed mutations return the same false for cancellation and lease loss.
        if (result === false && (!update.leaseOwner || await this.checkJobAborted!(jobId))) {
            throw Object.assign(new Error('Background job stopped'), { name: 'AbortError' });
        }
        assertLeaseWrite(result, update.leaseOwner);
    },

    async completeJob(
        jobId: string,
        finalContent: string,
        leaseOwner?: string
    ): Promise<void> {
        const client = getClient();
        const result = await client.mutation(internalApi.backgroundJobs.complete, {
            job_id: jobId as Id<'background_jobs'>,
            content: finalContent,
            lease_owner: leaseOwner,
        });
        assertLeaseWrite(result, leaseOwner);
    },

    async failJob(
        jobId: string,
        error: string,
        leaseOwner?: string
    ): Promise<void> {
        const client = getClient();
        const result = await client.mutation(internalApi.backgroundJobs.fail, {
            job_id: jobId as Id<'background_jobs'>,
            error,
            lease_owner: leaseOwner,
        });
        assertLeaseWrite(result, leaseOwner);
    },

    async saveTerminalSnapshot(
        jobId: string,
        snapshot: TerminalGenerationSnapshot,
        leaseOwner?: string
    ): Promise<boolean> {
        const client = getClient();
        const usage = readRequestUsage(snapshot.usage);
        return (
            (await client.mutation(
                internalApi.backgroundJobs.saveTerminalSnapshot,
                {
                    job_id: jobId as Id<'background_jobs'>,
                    status: snapshot.status,
                    content: snapshot.content,
                    reasoning: snapshot.reasoning,
                    tool_calls: snapshot.toolCalls,
                    error: snapshot.error,
                    completed_at: snapshot.completedAt,
                    ...(usage ? { usage } : {}),
                    lease_owner: leaseOwner,
                }
            )) === true
        );
    },

    async deferHistoryRetry(jobId: string, userId: string, options?: { minDelayMs?: number }): Promise<void> {
        const delay = options?.minDelayMs;
        await getClient().mutation(internalApi.backgroundJobs.deferHistoryRetry, {
            job_id: jobId, user_id: userId,
            ...(typeof delay === 'number' && Number.isFinite(delay) ? { min_delay_ms: Math.max(0, delay) } : {}),
        });
    },

    async completeAdmissionHistoryPhase(jobId: string, userId: string): Promise<BackgroundJob | null> {
        const job = await getClient().mutation(internalApi.backgroundJobs.completeAdmissionHistoryPhase, {
            job_id: jobId as Id<'background_jobs'>, user_id: userId,
        });
        return job ? toBackgroundJob(job) : null;
    },

    async setHistoryPhase(
        jobId: string,
        phase: GenerationHistoryPhase,
        options?: { from?: GenerationHistoryPhase[] }
    ): Promise<boolean> {
        const client = getClient();
        return (
            (await client.mutation(internalApi.backgroundJobs.setHistoryPhase, {
                job_id: jobId as Id<'background_jobs'>,
                phase,
                from: options?.from,
            })) === true
        );
    },

    async abortJob(jobId: string, userId: string): Promise<boolean> {
        const client = getClient();
        return await client.mutation(internalApi.backgroundJobs.abort, {
            job_id: jobId as Id<'background_jobs'>,
            user_id: userId,
        });
    },

    async cancelAdmission(
        userId: string,
        admissionId: string
    ): Promise<AdmissionCancellationResult> {
        const client = getClient();
        const result = await client.mutation(
            internalApi.backgroundJobs.requestAdmissionCancel,
            {
                user_id: userId,
                admission_id: admissionId,
                ttl_ms: 10 * 60 * 1000,
            }
        );
        return {
            aborted: result?.aborted === true,
            pending: result?.pending === true,
            jobId:
                typeof result?.jobId === 'string' ? result.jobId : undefined,
        };
    },

    // Convex provider does not expose AbortControllers.
    getAbortController(_jobId: string): AbortController | undefined {
        return undefined;
    },

    async checkJobAborted(jobId: string): Promise<boolean> {
        const client = getClient();
        return await client.query(internalApi.backgroundJobs.checkAborted, {
            job_id: jobId as Id<'background_jobs'>,
        });
    },

    async claimJob(jobId, leaseOwner, now, leaseExpiresAt) {
        const client = getClient();
        const job = await client.mutation(internalApi.backgroundJobs.claim, {
            job_id: jobId as Id<'background_jobs'>,
            lease_owner: leaseOwner,
            limits: workerSlotLimits(),
            lease_ms: Math.max(1, leaseExpiresAt - now),
        });
        return job ? toBackgroundJob(job) : null;
    },

    async claimNextJob(leaseOwner, now, leaseExpiresAt) {
        const client = getClient();
        const job = await client.mutation(internalApi.backgroundJobs.claimNext, {
            lease_owner: leaseOwner,
            limits: workerSlotLimits(),
            lease_ms: Math.max(1, leaseExpiresAt - now),
        });
        return job ? toBackgroundJob(job) : null;
    },

    async renewJobLease(jobId, leaseOwner, now, leaseExpiresAt) {
        const client = getClient();
        return await client.mutation(internalApi.backgroundJobs.renewLease, {
            job_id: jobId as Id<'background_jobs'>,
            lease_owner: leaseOwner,
            lease_ms: Math.max(1, leaseExpiresAt - now),
        });
    },

    async updateJobExecution(jobId, execution, leaseOwner) {
        const client = getClient();
        return await client.mutation(
            internalApi.backgroundJobs.updateExecution,
            {
                job_id: jobId as Id<'background_jobs'>,
                execution,
                lease_owner: leaseOwner,
            }
        );
    },

    async claimClientToolCall(
        jobId,
        userId,
        callId,
        claimToken,
        claimExpiresAt
    ) {
        const client = getClient();
        const job = await client.mutation(
            internalApi.backgroundJobs.claimClientTool,
            {
                job_id: jobId as Id<'background_jobs'>,
                user_id: userId,
                call_id: callId,
                claim_token: claimToken,
                claim_expires_at: claimExpiresAt,
            }
        );
        return job ? toBackgroundJob(job) : null;
    },

    async settleClientToolCall(
        jobId,
        userId,
        callId,
        claimToken,
        execution,
        toolCalls
    ) {
        const client = getClient();
        return await client.mutation(
            internalApi.backgroundJobs.settleClientTool,
            {
                job_id: jobId as Id<'background_jobs'>,
                user_id: userId,
                call_id: callId,
                claim_token: claimToken,
                execution,
                tool_calls: toolCalls ?? [],
            }
        );
    },

    async getPendingHistoryJobs(limit) {
        const client = getClient();
        const jobs = await client.query(
            internalApi.backgroundJobs.listPendingHistory,
            { limit }
        );
        return Array.isArray(jobs) ? jobs.map(toBackgroundJob) : [];
    },

    async cleanupExpired(): Promise<number> {
        const client = getClient();
        const config = getJobConfig();
        return await client.mutation(internalApi.backgroundJobs.cleanup, {
            timeout_ms: config.jobTimeoutMs,
            retention_ms: config.completedJobRetentionMs,
        });
    },

    async getActiveJobCount(): Promise<number> {
        const client = getClient();
        return await client.query(internalApi.backgroundJobs.getActiveCount, {});
    },

    async getShutdownBlockerCount(options?: { allowPersistedDelegation?: boolean }): Promise<number> {
        // Missing backend functions and transport failures must propagate. An
        // unavailable count never grants permission to replace the server.
        return await getClient().query(
            internalApi.backgroundJobs.getShutdownBlockerCount, options?.allowPersistedDelegation ? { allow_persisted_delegation: true } : {}
        );
    },
};
