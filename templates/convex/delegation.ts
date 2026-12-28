/** Private coordinator transitions. Every write checks the current lease in
 * the same transaction as the checkpoint, child link and control revisions. */
import { v } from 'convex/values';
import { internalMutation, internalQuery, type MutationCtx } from './_generated/server';
import type { Doc } from './_generated/dataModel';
import { stableJson } from './sync';
import { isWait, patchJob, projectJob } from './backgroundJobs';
import { parentValidity, stageTerminal, terminalSettled, workspaceRevision } from './delegationHistory';

type Job = Doc<'background_jobs'>;
const lease = { job: v.id('background_jobs'), owner: v.string() };
const fence = { ...lease, revision: v.number() };
const limits = v.object({ total: v.number(), user: v.number(), workspace: v.number() });
const release = { lease_owner: undefined, lease_expires_at: undefined };
const clear = { ...release, delegation_deadline: undefined, delegation_due: undefined };
const same = (a: unknown, b: unknown) => stableJson(a) === stableJson(b);
const owns = (job: Job | null, owner: string): job is Job =>
    !!job && !!owner && job.lease_owner === owner && (job.lease_expires_at ?? 0) > Date.now();
const ready = (job: Job) => job.status === 'streaming' && (job.history_phase ?? 'ready') === 'ready' &&
    job.execution?.delegationRecoveryPolicy === 'v1' && job.execution.cancellationRequestedAt === undefined &&
    job.execution.clientToolCall === undefined;
function matches(job: Job, execution: any) {
    return execution?.version === 1 && execution.workspaceId === job.execution.workspaceId &&
        execution.delegationRecoveryPolicy === 'v1' && execution.cancellationRequestedAt === undefined &&
        execution.credentialSource === job.execution.credentialSource && execution.referer === job.execution.referer &&
        execution.apiKeyCiphertext === job.execution.apiKeyCiphertext && same(execution.history, job.execution.history) &&
        execution.clientToolCall === undefined && execution.delegationDispatch === undefined &&
        same(execution.delegationDefaults, job.execution.delegationDefaults);
}
function validWait(job: Job) {
    const wait = job.execution?.delegationWait;
    return wait?.version === 1 && job.execution.delegationQuarantinedAt === undefined &&
        Number.isSafeInteger(wait.deadlineAt) && wait.deadlineAt === job.delegation_deadline &&
        Number.isSafeInteger(wait.revision) && wait.revision >= 0 && Number.isSafeInteger(wait.nextCheckAt) &&
        wait.nextCheckAt >= 0 && Array.isArray(wait.children) && wait.children.length > 0 && wait.children.length <= 4;
}
async function room(ctx: MutationCtx, parent: Job, cap: typeof limits.type, parked = false) {
    let total = 0, user = 0, workspace = 0;
    for await (const row of ctx.db.query('background_jobs').withIndex('by_status', q => q.eq('status', 'streaming'))) {
        if (parked !== (isWait(row) || row.execution?.clientToolCall !== undefined)) continue;
        total++;
        if (row.user_id === parent.user_id) user++;
        if (row.execution?.workspaceId === parent.execution.workspaceId) workspace++;
        if (total >= cap.total || user >= cap.user || (!parked && workspace >= cap.workspace)) return false;
    }
    return cap.total > 0 && cap.user > 0 && (parked || cap.workspace > 0);
}

// A linked child may be claimed by a different worker before a queued Stop
// reaches the coordinator. Re-read both actors and canonical generations in
// the dispatch transaction, including a parent that was edited or deleted.
async function mayDispatch(ctx: MutationCtx, row: Job) {
    if (await parentValidity(ctx, row) !== 'valid') return false;
    if (!row.delegation_parent) return true;
    const parent = await ctx.db.get(row.delegation_parent);
    if (!parent || !ready(parent) || !validWait(parent) || parent.user_id !== row.user_id ||
        parent.execution.workspaceId !== row.execution.workspaceId || parent.delegation_deadline! <= Date.now() ||
        await parentValidity(ctx, parent) !== 'valid') return false;
    return parent.execution.delegationWait.children.some((item: any) =>
        item.jobId === row._id && !item.settlement && item.admissionFingerprint === row.delegation_digest &&
        item.threadId === row.thread_id && item.assistantMessageId === row.message_id);
}

export const beginDispatch = internalMutation({
    args: lease,
    handler: async (ctx, { job, owner }) => {
        const row = await ctx.db.get(job);
        if (!owns(row, owner) || !ready(row) || isWait(row) || row.execution.delegationDispatch !== undefined ||
            !await mayDispatch(ctx, row)) return null;
        const sequence = (row.execution.delegationDispatchSequence ?? 0) + 1;
        if (!Number.isSafeInteger(sequence) || sequence < 1) return null;
        const dispatch = { version: 1, state: 'started', sequence };
        await patchJob(ctx, job, { execution: { ...row.execution, delegationDispatch: dispatch,
            delegationDispatchSequence: sequence }, last_activity_at: Date.now() });
        return dispatch;
    },
});

export const commitDispatch = internalMutation({
    args: { ...lease, sequence: v.number(), execution: v.any(), calls: v.any() },
    handler: async (ctx, { job, owner, sequence, execution, calls }) => {
        const row = await ctx.db.get(job);
        if (!owns(row, owner) || !ready(row) || isWait(row) || !matches(row, execution) ||
            !Number.isSafeInteger(sequence) || sequence < 1 || execution.delegationWait !== undefined ||
            execution.delegationDispatchSequence !== sequence || row.execution.delegationDispatchSequence !== sequence ||
            row.execution.delegationDispatch?.version !== 1 || row.execution.delegationDispatch.state !== 'started' ||
            row.execution.delegationDispatch.sequence !== sequence) return false;
        await patchJob(ctx, job, { execution, tool_calls: calls, last_activity_at: Date.now() });
        return true;
    },
});

export const park = internalMutation({
    args: { ...lease, execution: v.any(), calls: v.any(), limits },
    handler: async (ctx, { job, owner, execution, calls, limits }) => {
        const row = await ctx.db.get(job);
        const wait = execution.delegationWait;
        const sequence = execution.delegationDispatchSequence ?? 0;
        if (!owns(row, owner) || !ready(row) || isWait(row) || !matches(row, execution) ||
            row.execution.delegationDispatch !== undefined || row.delegation_parent ||
            !Number.isSafeInteger(sequence) || sequence < 0 || sequence !== (row.execution.delegationDispatchSequence ?? 0) ||
            wait?.expiredAt !== undefined || !validWait({ ...row, execution, delegation_deadline: wait?.deadlineAt }) ||
            wait.children.some((child: any) => child.jobId !== undefined) || wait.deadlineAt <= Date.now() ||
            await parentValidity(ctx, row) !== 'valid' || !await room(ctx, row, limits, true)) return false;
        await patchJob(ctx, job, { ...release, execution, tool_calls: calls, last_activity_at: Date.now(),
            delegation_deadline: wait.deadlineAt, delegation_due: Math.min(wait.nextCheckAt, wait.deadlineAt) });
        return true;
    },
});

export const claim = internalMutation({
    args: { owner: v.string(), duration: v.number() },
    handler: async (ctx, { owner, duration }) => {
        if (!owner || !Number.isSafeInteger(duration) || duration <= 0) throw Error('Invalid coordinator lease');
        const now = Date.now();
        const row = await ctx.db.query('background_jobs').withIndex('by_delegation_due',
            q => q.gt('delegation_due', undefined).lte('delegation_due', now)).first();
        if (!row) return null;
        if (row.execution?.delegationWait?.version !== undefined && row.execution.delegationWait.version !== 1) {
            // Leave a newer format intact for its owning runtime. Move it out
            // of the hot queue so it cannot block recovery of other parents.
            await ctx.db.patch(row._id, { delegation_due: now + 60_000 });
            return null;
        }
        if (!validWait(row)) {
            await quarantineJob(ctx, row);
            return null;
        }
        const expires = Math.max(now + duration, row.lease_expires_at ?? 0);
        if ((row.lease_expires_at ?? 0) > now) {
            await ctx.db.patch(row._id, { delegation_due: row.lease_expires_at });
            return null;
        }
        const patch = { lease_owner: owner, lease_expires_at: expires, delegation_due: expires, last_activity_at: now };
        await patchJob(ctx, row._id, patch);
        return projectJob({ ...row, ...patch });
    },
});

async function quarantineJob(ctx: MutationCtx, row: Job) {
    // Do not repeatedly claim a damaged wait or permit a normal worker to run it.
    const children = await ctx.db.query('background_jobs')
        .withIndex('by_delegation_parent', q => q.eq('delegation_parent', row._id)).take(4);
    for (const child of children) {
        if (child.status === 'streaming' && child.user_id === row.user_id &&
            child.execution?.workspaceId === row.execution?.workspaceId)
            await patchJob(ctx, child._id, { ...release, ...stopped(child) });
    }
    await patchJob(ctx, row._id, { ...release, delegation_due: undefined,
        execution: { ...row.execution, delegationQuarantinedAt: Date.now() } });
    console.warn('[background-jobs] Invalid delegation checkpoint', row._id);
}

export const quarantine = internalMutation({
    args: lease,
    handler: async (ctx, { job, owner }) => {
        const row = await ctx.db.get(job);
        if (owns(row, owner) && isWait(row)) await quarantineJob(ctx, row);
    },
});

// Host-only validation (schema, deterministic IDs, tool artifacts and the
// aggregate reducer) runs on a leased snapshot. The mutation checks its revision.
export const snapshot = internalQuery({
    args: { ...lease, children: v.boolean() },
    handler: async (ctx, { job, owner, children }) => {
        const row = await ctx.db.get(job);
        if (!owns(row, owner) || !validWait(row)) return null;
        const linked = children ? await ctx.db.query('background_jobs')
            .withIndex('by_delegation_parent', q => q.eq('delegation_parent', job)).take(5) : [];
        if (linked.some(child => child.user_id !== row.user_id || child.execution.workspaceId !== row.execution.workspaceId))
            throw Error('Invalid delegation child scope');
        return { parent: projectJob(row), children: linked.map(projectJob) };
    },
});

export const admit = internalMutation({
    args: { ...fence, child: v.any(), digest: v.string(), call: v.string(), fingerprint: v.string(), index: v.number(), limits },
    handler: async (ctx, args) => {
        const parent = await ctx.db.get(args.job);
        if (!owns(parent, args.owner) || !validWait(parent) || parent.status !== 'streaming') return { status: 'not-owned' };
        const execution = parent.execution;
        if (execution.cancellationRequestedAt !== undefined) return { status: 'cancelled' };
        if (!ready(parent) || await parentValidity(ctx, parent) !== 'valid') return { status: 'not-owned' };
        const wait = execution.delegationWait;
        const item = wait.children[args.index];
        const child = args.child;
        const next = child.execution;
        if (wait.callId !== args.call || wait.argumentFingerprint !== args.fingerprint ||
            item?.kind !== 'prepared' || item.index !== args.index || item.settlement ||
            item.admissionFingerprint !== args.digest || child.userId !== parent.user_id ||
            child.syncProviderId !== parent.sync_provider_id || child.threadId !== item.threadId ||
            child.messageId !== item.assistantMessageId || child.model !== item.request.model ||
            child.kind !== 'chat' || child.historyPhase !== 'admission_pending' ||
            child.idempotencyKey !== JSON.stringify(['or3-admission-v1', parent.user_id, execution.workspaceId, item.admissionId]) ||
            !next || next.version !== 1 || next.workspaceId !== execution.workspaceId || next.delegationRecoveryPolicy !== 'v1' ||
            next.credentialSource !== execution.credentialSource || next.apiKeyCiphertext !== execution.apiKeyCiphertext ||
            next.referer !== execution.referer || next.history?.generationId !== child.generationId ||
            !same(next.chatLimits, execution.chatLimits) || !same(next.workspaceModels, execution.workspaceModels) ||
            !same(next.history, item.admission.history) || !same(next.body, item.admission.body) ||
            next.delegationDispatch || next.delegationWait || next.clientToolCall || next.cancellationRequestedAt !== undefined)
            throw Error('Conflicting delegation admission');
        const existing = await ctx.db.query('background_jobs').withIndex('by_user_idempotency',
            q => q.eq('user_id', parent.user_id).eq('idempotency_key', child.idempotencyKey)).unique();
        if (item.jobId) {
            if (!existing || existing._id !== item.jobId || existing.delegation_parent !== parent._id ||
                existing.delegation_digest !== args.digest) throw Error('Conflicting delegation child');
            return { status: 'admitted', jobId: existing._id, replayed: true };
        }
        const now = Date.now();
        if (wait.deadlineAt <= now || wait.expiredAt !== undefined) return { status: 'expired' };
        if (wait.revision !== args.revision) return { status: 'not-owned' };
        if (existing) throw Error('Conflicting delegation admission');
        const cancel = await ctx.db.query('background_admission_cancels').withIndex('by_user_admission',
            q => q.eq('user_id', parent.user_id).eq('admission_id', child.idempotencyKey)).first();
        if (cancel && cancel.expires_at > now) return { status: 'cancelled' };
        if (!await room(ctx, parent, args.limits)) return { status: 'capacity' };
        const jobId = await ctx.db.insert('background_jobs', {
            user_id: parent.user_id, thread_id: child.threadId, message_id: child.messageId,
            model: child.model, kind: 'chat', status: 'streaming', content: '', reasoning: '', chunks_received: 0,
            execution: next, history_phase: 'admission_pending', history_retry_at: 0,
            generation_id: child.generationId, sync_provider_id: child.syncProviderId, idempotency_key: child.idempotencyKey,
            attempts: 0, started_at: now, last_activity_at: now, delegation_parent: parent._id, delegation_digest: args.digest,
        });
        await ctx.db.insert('background_job_controls', { job_id: jobId, user_id: parent.user_id, status: 'streaming',
            attempts: 0, revision: 0, workspace_id: execution.workspaceId });
        const children = [...wait.children];
        children[args.index] = { ...item, jobId };
        const delegationWait = { ...wait, children, revision: wait.revision + 1 };
        if (new TextEncoder().encode(JSON.stringify(delegationWait)).length > 256 * 1024) throw Error('Checkpoint too large');
        await patchJob(ctx, parent._id, { execution: { ...execution, delegationWait }, last_activity_at: now });
        return { status: 'admitted', jobId, replayed: false };
    },
});

export const commit = internalMutation({
    args: { ...fence, wait: v.any() },
    handler: async (ctx, args) => {
        const parent = await ctx.db.get(args.job);
        if (!owns(parent, args.owner) || !validWait(parent) || !ready(parent)) return false;
        const before = parent.execution.delegationWait;
        const wait = args.wait;
        if (before.revision !== args.revision) return false;
        if (wait.version !== 1 || wait.revision !== args.revision + 1 || wait.callId !== before.callId ||
            wait.argumentFingerprint !== before.argumentFingerprint || wait.deadlineAt !== before.deadlineAt ||
            wait.expiredAt !== before.expiredAt || wait.children.length !== before.children.length)
            throw Error('Invalid delegation wait transition');
        for (const [index, previous] of before.children.entries()) {
            const { settlement: old, ...identity } = previous;
            const { settlement, ...proposed } = wait.children[index];
            if (!same(identity, proposed) || old && !same(old, settlement)) throw Error('Invalid delegation child change');
            if (old || !settlement || !['complete', 'failed', 'stopped'].includes(settlement.kind)) continue;
            const child: Job | null = await ctx.db.get(identity.jobId as Job['_id']);
            const status = settlement.kind === 'complete' ? 'complete' : settlement.kind === 'failed' ? 'error' : 'aborted';
            if (!child || child.delegation_parent !== parent._id || child.user_id !== parent.user_id ||
                child.thread_id !== identity.threadId || child.message_id !== identity.assistantMessageId ||
                child.status !== status || (status === 'aborted' && child.execution?.delegationDispatch !== undefined) ||
                (status === 'complete' && (child.history_phase !== 'committed' ||
                    (settlement.result.kind === 'inline' && settlement.result.value !== child.content))))
                throw Error('Delegation outcome is not confirmed');
        }
        const due = wait.expiredAt === undefined ? Math.min(wait.nextCheckAt, wait.deadlineAt) : wait.nextCheckAt;
        await patchJob(ctx, parent._id, { ...release, delegation_due: due,
            execution: { ...parent.execution, delegationWait: wait }, last_activity_at: Date.now() });
        return true;
    },
});

export const stopInvalid = internalMutation({
    args: { ...fence, denied: v.boolean() },
    handler: async (ctx, args) => {
        const parent = await ctx.db.get(args.job);
        if (!owns(parent, args.owner) || !validWait(parent) || parent.status !== 'streaming' ||
            parent.execution.delegationWait.revision !== args.revision) return 'not-owned';
        const status = args.denied ? 'invalid' : await parentValidity(ctx, parent);
        if (status !== 'invalid') return status;
        // Keep this coordinator's lease so it can immediately stop linked children.
        await patchJob(ctx, args.job, stopped(parent));
        return 'stopped';
    },
});

function stopped(job: Job) {
    return { status: 'aborted', completed_at: Date.now(), last_activity_at: Date.now(),
        ...(job.generation_id && (job.history_phase ?? 'ready') === 'ready'
            ? { history_phase: 'finalization_pending', history_retry_at: 0 } : {}) };
}

export const stopChildren = internalMutation({
    args: { ...fence, expired: v.boolean(), project: v.optional(v.boolean()), receipt: v.optional(v.string()) },
    handler: async (ctx, args) => {
        const parent = await ctx.db.get(args.job);
        if (!owns(parent, args.owner) || !validWait(parent)) return 'not-owned';
        const execution = parent.execution;
        const wait = execution.delegationWait;
        const now = Date.now();
        if (wait.revision !== args.revision || (args.expired
            ? !ready(parent) || wait.expiredAt !== undefined || now < wait.deadlineAt
            : parent.status === 'streaming' && execution.cancellationRequestedAt === undefined)) return 'not-owned';
        const linked = await ctx.db.query('background_jobs')
            .withIndex('by_delegation_parent', q => q.eq('delegation_parent', parent._id)).take(5);
        const prepared = wait.children.filter((item: any) => item.kind === 'prepared' && item.jobId);
        if (prepared.length !== linked.length || linked.some(row => row.user_id !== parent.user_id ||
            row.execution?.workspaceId !== execution.workspaceId || !prepared.some((item: any) =>
                row._id === item.jobId && item.threadId === row.thread_id && item.assistantMessageId === row.message_id)))
            throw Error('Invalid delegation child links');
        for (const child of linked) {
            if (child.status === 'streaming') await patchJob(ctx, child._id, { ...release, ...stopped(child) });
        }
        if (!args.expired && args.receipt && await terminalSettled(ctx, parent, args.receipt)) {
            const { delegationWait, delegationTerminalProjection, ...finished } = execution;
            await patchJob(ctx, parent._id, { ...clear, execution: finished, last_activity_at: now });
            return 'settled';
        }
        const nextCheckAt = now + 5000;
        const children = args.expired ? wait.children.map((item: any) => item.kind === 'prepared' && !item.jobId &&
            !item.settlement ? { ...item, settlement: { kind: 'unavailable', code: 'deadline_expired' } } : item) : wait.children;
        const delegationWait = { ...wait, children, revision: wait.revision + 1, nextCheckAt,
            ...(args.expired ? { expiredAt: now } : {}) };
        const staged = !args.expired && args.project && await stageTerminal(ctx, parent, linked);
        await patchJob(ctx, args.job, { ...release, last_activity_at: now, delegation_due: nextCheckAt,
            ...(staged && { tool_calls: staged.calls }),
            execution: { ...execution, delegationWait, ...(staged && { delegationTerminalProjection: staged.projection }) } });
        return 'pending';
    },
});

export const resume = internalMutation({
    args: { ...fence, sync_revision: v.string(), execution: v.any(), calls: v.any(), limits },
    handler: async (ctx, args) => {
        const parent = await ctx.db.get(args.job);
        if (!owns(parent, args.owner) || !validWait(parent) || !ready(parent) || !matches(parent, args.execution) ||
            args.execution.delegationDispatchSequence !== parent.execution.delegationDispatchSequence ||
            args.execution.delegationWait !== undefined || parent.execution.delegationWait.revision !== args.revision)
            return 'not-owned';
        const wait = parent.execution.delegationWait;
        if ((wait.deadlineAt <= Date.now() && wait.expiredAt === undefined) ||
            !wait.children.every((item: any) => item.settlement) ||
            await workspaceRevision(ctx, parent) !== args.sync_revision ||
            await parentValidity(ctx, parent) !== 'valid') return 'not-owned';
        if (!await room(ctx, parent, args.limits)) return 'capacity';
        await patchJob(ctx, args.job, { ...clear, execution: args.execution, tool_calls: args.calls, last_activity_at: Date.now() });
        return 'resumed';
    },
});

export const deferHistory = internalMutation({
    args: { job: v.id('background_jobs'), user: v.string(), generation: v.string(),
        phase: v.union(v.literal('admission_pending'), v.literal('finalization_pending')) },
    handler: async (ctx, args) => {
        const row = await ctx.db.get(args.job);
        if (!row || row.user_id !== args.user || row.generation_id !== args.generation ||
            row.history_phase !== args.phase || row.execution?.delegationRecoveryPolicy !== 'v1') return false;
        await ctx.db.patch(args.job, { history_retry_at: Math.max(row.history_retry_at ?? 0, Date.now() + 30_000) });
        return true;
    },
});
