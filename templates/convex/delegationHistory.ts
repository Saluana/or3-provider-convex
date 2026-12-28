import type { MutationCtx } from './_generated/server';
import type { Doc, Id } from './_generated/dataModel';
import { currentWinner, stableJson } from './sync';

type Job = Doc<'background_jobs'>;
const workspace = (job: Job) => job.execution.workspaceId as Id<'workspaces'>;

export async function workspaceRevision(ctx: MutationCtx, job: Job) {
    const counter = await ctx.db.query('server_version_counter').withIndex('by_workspace',
        q => q.eq('workspace_id', workspace(job))).first();
    return String(counter?.value ?? 0);
}

async function canWrite(ctx: MutationCtx, job: Job) {
    const history = job.execution?.history;
    if (job.sync_provider_id !== 'convex' || !job.generation_id || !history ||
        history.workspaceId !== workspace(job) || history.threadId !== job.thread_id ||
        history.messageId !== job.message_id || history.generationId !== job.generation_id) return false;
    const scope = await ctx.db.get(workspace(job));
    if (!scope || scope.deleted) return false;
    const member = await ctx.db.query('workspace_members').withIndex('by_workspace_user',
        q => q.eq('workspace_id', scope._id).eq('user_id', job.user_id as Id<'users'>)).unique();
    return member?.role === 'owner' || member?.role === 'editor';
}

async function record(ctx: MutationCtx, job: Job, table: string, id: string) {
    const winner = await currentWinner(ctx, workspace(job), table, id);
    if (winner?.kind !== 'put') return;
    const payload = winner.payload as Record<string, any>;
    if (!payload || payload.id !== id) throw Error('Invalid canonical delegation record');
    if (!payload.deleted) return { ...payload, clock: winner.revision.clock } as Record<string, any>;
}

async function threadState(ctx: MutationCtx, job: Job, id: string) {
    const thread = await record(ctx, job, 'threads', id);
    if (!thread) return 'missing';
    if (thread.project_id) return await record(ctx, job, 'projects', thread.project_id) ? 'project' : 'available';
    // Older project records may be the only evidence of ownership.
    for await (const project of ctx.db.query('projects').withIndex('by_workspace',
        q => q.eq('workspace_id', workspace(job)))) {
        if (project.deleted) continue;
        const entries = typeof project.data === 'string' ? JSON.parse(project.data) : project.data ?? [];
        if (!Array.isArray(entries)) throw Error('Unresolved project membership');
        if (entries.some(item => typeof item === 'string' ? item.trim() === id :
            typeof item?.id === 'string' && item.id.trim() === id &&
            (item.kind === undefined || String(item.kind).trim().toLowerCase() === 'chat')) &&
            await record(ctx, job, 'projects', project.id)) return 'project';
    }
    return 'available';
}

export async function parentValidity(ctx: MutationCtx, job: Job) {
    if (!job.execution?.history?.assistantMessage || job.sync_provider_id !== 'convex') return 'unavailable';
    if (!await canWrite(ctx, job) || await threadState(ctx, job, job.thread_id) !== 'available') return 'invalid';
    const message = await record(ctx, job, 'messages', job.message_id);
    if (message && (typeof message.thread_id !== 'string' || typeof message.data?.generation_id !== 'string'))
        return 'unavailable';
    return message && message.thread_id === job.thread_id && message.data.generation_id === job.generation_id &&
        message.clock === job.execution.history.assistantMessage.clock ? 'valid' : 'invalid';
}

async function receipt(ctx: MutationCtx, job: Job) {
    return ctx.db.query('background_generation_receipts').withIndex('by_workspace_generation_stage',
        q => q.eq('workspace_id', workspace(job)).eq('generation_id', job.generation_id!).eq('stage', 'finalization')).unique();
}
function settled(job: Job, outcome: string) {
    return job.history_phase === 'committed' ? outcome === 'committed' :
        job.history_phase === 'superseded' && ['deleted', 'missing', 'newer_generation', 'edited'].includes(outcome);
}

export async function terminalSettled(ctx: MutationCtx, parent: Job, fingerprint: string) {
    if (parent.status === 'streaming' || parent.execution.delegationTerminalProjection?.version !== 1 ||
        !parent.generation_id || parent.completed_at === undefined) return false;
    const saved = await receipt(ctx, parent);
    return saved?.fingerprint === fingerprint && settled(parent, saved.outcome);
}

function uncertain(job: Job) {
    if (job.status === 'aborted') return job.execution.delegationDispatch !== undefined;
    if (job.status !== 'error' || !job.error?.startsWith('{')) return false;
    try { return JSON.parse(job.error)?.error?.code === 'ERR_MODEL_OUTCOME_UNKNOWN'; }
    catch { return false; }
}

// Project only confirmed, still-visible child outcomes. Retain all evidence
// until canonical history acknowledges this exact terminal snapshot.
export async function stageTerminal(ctx: MutationCtx, parent: Job, linked: Job[]) {
    const execution = parent.execution;
    const wait = execution.delegationWait;
    if (parent.status === 'streaming' || !['finalization_pending', 'admission_pending'].includes(parent.history_phase ?? '') ||
        !await canWrite(ctx, parent) || await receipt(ctx, parent)) return;
    const state = await threadState(ctx, parent, parent.thread_id);
    if (state === 'project') return;
    const children: Array<{ index: number; outcome: string; threadId?: string; modelName?: string; executionUncertain?: boolean }> = [];
    for (const item of wait.children) {
        const base = { index: item.index, ...(item.kind === 'prepared' ? { modelName: item.request.model } : {}) };
        if (!item.jobId) {
            children.push({ ...base, outcome: 'unavailable' });
            continue;
        }
        const row = linked.find(child => child._id === item.jobId);
        if (!row || row.status === 'streaming' || row.sync_provider_id !== parent.sync_provider_id ||
            !row.generation_id || row.generation_id !== row.execution?.history?.generationId ||
            stableJson(row.execution.history) !== stableJson(item.admission.history)) return;
        const saved = await receipt(ctx, row);
        if (!saved || !settled(row, saved.outcome)) return;
        const visible = await threadState(ctx, row, row.thread_id) === 'available';
        let outcome = 'unavailable';
        if (visible && row.history_phase === 'committed') {
            const msg = await record(ctx, row, 'messages', row.message_id);
            const status = row.status === 'complete' ? 'complete' : row.status === 'aborted' ? 'aborted' : 'failed';
            if (msg?.thread_id === row.thread_id && msg?.role === 'assistant' && msg.pending === false &&
                msg.clock === row.execution.history.assistantMessage.clock + 1 && msg.data?.generation_id === row.generation_id &&
                msg.data.generation_state === status && msg.data.content === row.content)
                outcome = uncertain(row) ? 'unknown' : row.status === 'aborted' ? 'stopped' : status;
        }
        children.push({ ...base, ...(visible ? { threadId: row.thread_id } : {}), outcome,
            ...(outcome === 'unavailable' && uncertain(row) ? { executionUncertain: true } : {}) });
    }
    const calls = parent.tool_calls.map((call: any) => call.id !== wait.callId ? call : {
        ...call, status: 'error', error: parent.status === 'aborted' ? 'Delegation stopped.' : 'Delegation could not finish.',
        delegation: { version: 1, callId: wait.callId, children },
    });
    return { calls, projection: { version: 1, workspaceRevision: await workspaceRevision(ctx, parent),
        ...(state === 'missing' ? { parentThreadUnavailable: true } : {}) } };
}
