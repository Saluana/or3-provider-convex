import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { getFunctionName } from 'convex/server';
import { createNormalizedStreamState } from '~~/shared/chat/normalized-stream-reducer';
import { toolCallFingerprint } from '~~/shared/chat/tool-ledger';
import { delegationAdmissionFingerprint, delegationChildIdentities } from '~~/shared/chat/delegation-identities';
import { supportsDelegationCoordination } from '~~/server/utils/background-jobs/capabilities';
import { normalizeError } from '~~/shared/errors';
import { convexJobProvider as provider } from '../convex-provider';
import { fingerprint } from '../../sync/history-fingerprint';
import * as backgroundJobs from '../../../../../templates/convex/backgroundJobs';
import * as delegation from '../../../../../templates/convex/delegation';

vi.mock('../../utils/convex-client', () => ({ getConvexClient: () => ({ query: run, mutation: run }) }));
vi.mock('~~/server/utils/background-jobs/store', () => ({ getJobConfig: () => ({
    maxConcurrentJobs: 2, maxConcurrentJobsPerUser: 1, maxConcurrentJobsPerWorkspace: 1,
    jobTimeoutMs: 1000, completedJobRetentionMs: 1000,
}) }));

// Run the real host adapter, shared checkpoint parser and internal handlers.
// Clone wire values to make a failed or stale transition observable.
type Row = Record<string, any>;
const rows = new Map<string, Row>();
const wire = (value: any) => value === undefined ? value : JSON.parse(JSON.stringify(value));
const db = {
    get: async (id: string) => wire(rows.get(id) ?? null),
    insert: async (table: string, record: Row) => {
        const id = table + rows.size;
        rows.set(id, { ...wire(record), _id: id, table });
        return id;
    },
    patch: async (id: string, patch: Row) => {
        if (!rows.has(id)) throw Error('missing row');
        rows.set(id, wire({ ...rows.get(id), ...patch }));
    },
    delete: async (id: string) => rows.delete(id),
    query(table: string) {
        let matching = Array.from(rows.values()).filter(row => row.table === table).map(wire);
        return {
            withIndex(index: string, build: (q: any) => unknown) {
                const q = {
                    eq(key: string, value: unknown) { matching = matching.filter(row => row[key] === value); return q; },
                    gt(key: string, value: unknown) { matching = matching.filter(row => value === undefined ? row[key] !== undefined : row[key] > (value as number)); return q; },
                    lte(key: string, value: number) { matching = matching.filter(row => row[key] <= value); return q; },
                };
                build(q);
                if (index === 'by_delegation_due') matching.sort((a, b) => a.delegation_due - b.delegation_due);
                return this;
            },
            async *[Symbol.asyncIterator]() { yield* matching; },
            first: async () => matching[0] ?? null,
            unique: async () => { if (matching.length > 1) throw Error('duplicate'); return matching[0] ?? null; },
            take: async (n: number) => matching.slice(0, n),
            collect: async () => matching,
        };
    },
};
async function run(ref: any, args: any) {
    const [module, name] = getFunctionName(ref).split(':');
    const handler = (({ backgroundJobs, delegation } as any)[module!][name!]);
    expect(handler.isInternal).toBe(true);
    return wire(await handler._handler({ db }, wire(args)));
}

const owner = 'alice', workspaceId = 'ws', generationId = 'gen', callId = 'call';
const ids = delegationChildIdentities({ userId: owner, workspaceId, parentGenerationId: generationId, callId, index: 0 });
const args = JSON.stringify({ tasks: [{ task: 'Research', model: 'model' }] });
const argumentFingerprint = toolCallFingerprint('delegate_chat', args);
const call = { id: callId, type: 'function', function: { name: 'delegate_chat', arguments: args } };
const calls = [{ id: callId, name: call.function.name, args, status: 'pending', argument_fingerprint: argumentFingerprint }];
function history(threadId: string, messageId: string, generationId: string, userId: string, admissionId: string) {
    const fields = { created_at: 1, updated_at: 1, clock: 1, deleted: false };
    const msg = { ...fields, thread_id: threadId, index: 0, order_key: 'a0' };
    return { version: 1, kind: 'new-turn', threadId, messageId, generationId, workspaceId, admissionId,
        thread: { ...fields, id: threadId, status: 'ready', pinned: false },
        userMessage: { ...msg, role: 'user', id: userId },
        assistantMessage: { ...msg, role: 'assistant', id: messageId, pending: true,
            data: { generation_id: generationId, generation_state: 'streaming', content: '' } } };
}
const scope = { version: 1, workspaceId, apiKeyCiphertext: 'opaque', referer: 'https://test.invalid', delegationRecoveryPolicy: 'v1' };
const execution = { ...scope, body: { model: 'model', messages: [{ role: 'assistant', content: [], tool_calls: [call] }] },
    history: history('thread', 'answer', generationId, 'question', 'admit'),
    pendingToolCalls: [call], normalizedToolState: { ...createNormalizedStreamState(), iterationToolCallIds: [callId],
        tools: { call: { id: callId, name: call.function.name, arguments: args, status: 'pending' } } } };
const child = { userId: owner, threadId: ids.threadId, messageId: ids.assistantMessageId, generationId: ids.generationId,
    syncProviderId: 'convex', model: 'model', kind: 'chat', historyPhase: 'admission_pending',
    idempotencyKey: JSON.stringify(['or3-admission-v1', owner, workspaceId, ids.admissionId]),
    execution: { ...scope, body: { model: 'model', messages: [{ role: 'user', content: 'Research' }] },
        history: history(ids.threadId, ids.assistantMessageId, ids.generationId, ids.userMessageId, ids.admissionId) } };
const fence = { parentJobId: 'parent', leaseOwner: 'coordinator', expectedRevision: 0 };
const input = { ...fence, child: child as any, revision: 0, callId, argumentFingerprint, childIndex: 0 };
const claim = (worker = fence.leaseOwner) => provider.claimNextDelegationWait!(worker, Date.now(), Date.now() + 30000);
const parent = () => rows.get('parent')!;
const wait = () => parent().execution.delegationWait;

beforeEach(async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    rows.clear();
    rows.set('parent', { table: 'background_jobs', _id: 'parent', user_id: owner, thread_id: 'thread', message_id: 'answer',
        sync_provider_id: 'convex', generation_id: generationId, history_phase: 'ready', model: 'model',
        status: 'streaming', execution, attempts: 1, content: 'partial', reasoning: '', started_at: Date.now(),
        last_activity_at: Date.now(), lease_owner: 'worker', lease_expires_at: Date.now() + 10000 });
    rows.set(workspaceId, { _id: workspaceId, table: 'workspaces' });
    await db.insert('workspace_members', { user_id: owner, workspace_id: workspaceId, role: 'owner' });
    await db.insert('threads', { ...execution.history.thread, workspace_id: workspaceId });
    await db.insert('messages', { ...execution.history.assistantMessage, workspace_id: workspaceId });
});
afterEach(() => vi.useRealTimers());

async function park() {
    const delegationWait = { version: 1, revision: 0, callId, argumentFingerprint,
        deadlineAt: Date.now() + 60000, nextCheckAt: Date.now(), children: [{
            kind: 'prepared', index: 0, admissionId: ids.admissionId, threadId: ids.threadId,
            userMessageId: ids.userMessageId, assistantMessageId: ids.assistantMessageId,
            admissionFingerprint: delegationAdmissionFingerprint(child),
            admission: { history: child.execution.history, body: child.execution.body }, request: { task: 'Research', model: 'model' },
        }] };
    expect(await provider.parkDelegationWait!('parent', 'worker', { ...execution, delegationWait } as any, calls as any)).toBe(true);
}
async function admit() {
    await park();
    expect(await claim()).toMatchObject({ id: 'parent', attempts: 1 });
    const result = await provider.admitDelegationChild!(input);
    if (result.status !== 'admitted') throw Error(result.status);
    return result.jobId;
}

it('fences dispatch evidence across lease loss, recovery and timeout', async () => {
    expect(supportsDelegationCoordination(provider)).toBe(true);
    expect(await provider.beginDelegationDispatch!('parent', 'worker')).toMatchObject({ sequence: 1 });
    expect(await provider.beginDelegationDispatch!('parent', 'worker')).toBeNull();
    const next = { ...execution, delegationDispatchSequence: 1 } as any;
    expect(await provider.commitDelegationDispatch!('parent', 'other', 1, next, [])).toBe(false);
    expect(await provider.commitDelegationDispatch!('parent', 'worker', 1, next, [])).toBe(true);
    expect(await provider.beginDelegationDispatch!('parent', 'worker')).toMatchObject({ sequence: 2 });
    vi.setSystemTime(Date.now() + 11000);
    const recovered = await provider.claimNextJob!('other', Date.now(), Date.now() + 60000);
    expect(recovered).toMatchObject({ content: 'partial', execution: { delegationDispatch: { sequence: 2 } } });
    expect(await provider.updateJobExecution!('parent', next, 'other')).toBe(false);
    vi.setSystemTime(Date.now() + 60001);
    await provider.cleanupExpired();
    expect(normalizeError(parent().error).code).toBe('ERR_MODEL_OUTCOME_UNKNOWN');
});

it('reclaims waits separately, rejects stale coordinators and defers only the fenced phase', async () => {
    await park();
    expect(await provider.getActiveJobCount!()).toBe(0);
    expect(await provider.claimNextJob!('worker', Date.now(), Date.now() + 30000)).toBeNull();
    expect(await provider.getShutdownBlockerCount!()).toBe(1);
    expect(await provider.getShutdownBlockerCount!({ allowPersistedDelegation: true })).toBe(0);
    await claim();
    expect(await claim('other')).toBeNull();
    expect(parent().restart_after).toBe(parent().lease_expires_at);
    expect(await provider.getShutdownBlockerCount!({ allowPersistedDelegation: true })).toBe(1);
    vi.setSystemTime(Date.now() + 31000);
    expect(await provider.getShutdownBlockerCount!({ allowPersistedDelegation: true })).toBe(0);
    expect((await claim('other'))?.id).toBe('parent');
    expect(await provider.admitDelegationChild!(input)).toEqual({ status: 'not-owned' });
    expect(await provider.stopInvalidDelegationWait!({ ...fence, leaseOwner: 'other' })).toBe('valid');
    expect(await provider.stopInvalidDelegationWait!({ ...fence, leaseOwner: 'other', authorizationDenied: true })).toBe('stopped');
    const defer = { jobId: 'parent', userId: owner, generationId, phase: 'finalization_pending' as const };
    expect(await provider.deferDelegationHistory!({ ...defer, generationId: 'other' })).toBe(false);
    expect(await provider.deferDelegationHistory!(defer)).toBe(true);
    expect(parent().history_retry_at).toBe(Date.now() + 30000);
});

it('links a child once and resumes a settled tool only at the checked workspace revision', async () => {
    const id = await admit();
    expect(await provider.admitDelegationChild!(input)).toEqual({ status: 'admitted', jobId: id, replayed: true });
    await expect(provider.admitDelegationChild!({ ...input, child: { ...child, userId: 'another' } as any })).rejects.toThrow();
    const childRow = rows.get(id)!;
    const completed = { kind: 'complete', assistantMessageId: ids.assistantMessageId, result: { kind: 'inline', value: 'done' } };
    const changed = { ...wait(), revision: 2, children: [{ ...wait().children[0], settlement: completed }] };
    const update = { ...fence, expectedRevision: 1, wait: changed };
    await expect(provider.commitDelegationWait!(update)).rejects.toThrow('not confirmed');
    Object.assign(childRow, { status: 'complete', content: 'done', history_phase: 'committed' });
    expect(await provider.commitDelegationWait!(update)).toBe(true);
    expect(await provider.commitDelegationWait!(update)).toBe(false);
    await claim();
    const resume = { ...fence, expectedRevision: 2, expectedSyncRevision: '0' };
    expect(await provider.resumeDelegationWait!({ ...resume, expectedSyncRevision: '5' })).toBe('not-owned');
    expect(await provider.resumeDelegationWait!(resume)).toBe('resumed');
    expect(await provider.resumeDelegationWait!(resume)).toBe('not-owned');
    expect(wait()).toBeUndefined();
    expect(parent().execution.body.messages.at(-1)).toMatchObject({ role: 'tool', tool_call_id: callId });
    expect(parent().tool_calls[0].status).toBe('complete');
});

it('expires linked work without allowing the normal timeout to discard the parent', async () => {
    const id = await admit();
    vi.setSystemTime(Date.now() + 61000);
    await provider.cleanupExpired();
    expect(parent().status).toBe('streaming');
    await claim();
    expect(await provider.expireDelegationWait!({ ...fence, expectedRevision: 1 })).toBe('pending');
    expect(wait().expiredAt).toBe(Date.now());
    expect(await provider.admitDelegationChild!(input)).toEqual({ status: 'not-owned' });
    expect(rows.get(id)?.status).not.toBe('streaming');
});

it('retains stopped waits until the exact terminal receipt settles', async () => {
    await park();
    expect(await provider.abortJob('parent', owner)).toBe(true);
    expect(await provider.getPendingHistoryJobs!(1)).toEqual([]);
    expect((await claim())?.status).toBe('aborted');
    expect(await provider.cleanupDelegationWait!(fence)).toBe('pending');
    expect(parent().execution.delegationTerminalProjection).toEqual({ version: 1, workspaceRevision: '0' });
    expect((await provider.getPendingHistoryJobs!(1)).map(job => job.id)).toEqual(['parent']);
    const saved = await db.insert('background_generation_receipts', { workspace_id: workspaceId,
        generation_id: generationId, stage: 'finalization', outcome: 'committed', fingerprint: 'stale' });
    parent().history_phase = 'committed';
    vi.setSystemTime(Date.now() + 5001);
    await provider.cleanupExpired();
    await claim();
    expect(await provider.cleanupDelegationWait!({ ...fence, expectedRevision: 1 })).toBe('pending');
    rows.get(saved)!.fingerprint = fingerprint({ admission: execution.history, snapshot: {
        status: 'aborted', content: 'partial', reasoning: '', toolCalls: parent().tool_calls,
        usage: undefined, error: undefined, completedAt: parent().completed_at,
    } });
    vi.setSystemTime(Date.now() + 5001);
    await claim();
    expect(await provider.cleanupDelegationWait!({ ...fence, expectedRevision: 2 })).toBe('settled');
    expect(wait()).toBeUndefined();
});

it('rechecks workspace write access at admission and parent state before a child dispatch', async () => {
    await park();
    await claim();
    const member = Array.from(rows.values()).find(row => row.table === 'workspace_members')!;
    member.role = 'viewer';
    expect(await provider.admitDelegationChild!(input)).toEqual({ status: 'not-owned' });
    expect(wait().children[0].jobId).toBeUndefined();
    member.role = 'owner';
    const admitted = await provider.admitDelegationChild!(input);
    if (admitted.status !== 'admitted') throw Error(admitted.status);
    const jobId = admitted.jobId;
    await db.insert('threads', { ...child.execution.history.thread, workspace_id: workspaceId });
    await db.insert('messages', { ...child.execution.history.assistantMessage, workspace_id: workspaceId });
    rows.get(jobId)!.history_phase = 'ready';
    expect((await provider.claimNextJob!('worker', Date.now(), Date.now() + 60000))?.id).toBe(jobId);
    expect(await provider.beginDelegationDispatch!(jobId, 'worker')).toMatchObject({ sequence: 1 });
    expect(await provider.commitDelegationDispatch!(jobId, 'worker', 1,
        { ...child.execution, delegationDispatchSequence: 1 } as any, [])).toBe(true);
    expect(await provider.abortJob('parent', owner)).toBe(true);
    expect(await provider.beginDelegationDispatch!(jobId, 'worker')).toBeNull();
    const stopped = await claim('stop');
    expect(stopped?.status).toBe('aborted');
    expect(await provider.cleanupDelegationWait!({ ...fence, leaseOwner: 'stop', expectedRevision: 1 })).toBe('pending');
    expect(rows.get(jobId)).toMatchObject({ status: 'aborted', history_phase: 'finalization_pending' });
    expect(await provider.renewJobLease!(jobId, 'worker', Date.now(), Date.now() + 60000)).toBe(false);
});

it('quarantines a damaged persisted wait and stops only its linked child', async () => {
    const id = await admit();
    wait().argumentFingerprint = 'invalid';
    vi.setSystemTime(Date.now() + 31000);
    await expect(claim('recovery')).rejects.toThrow('Invalid delegation checkpoint');
    expect(rows.get(id)?.status).toBe('aborted');
    expect(parent().execution.delegationQuarantinedAt).toBe(Date.now());
    expect((await provider.getPendingHistoryJobs!(1)).map(job => job.id)).toEqual([id]);
    expect(await claim('next')).toBeNull();
    expect(await provider.claimNextJob!('worker', Date.now(), Date.now() + 30000)).toBeNull();
});

it('does not treat an unmarked terminal wait as idle during upgrade', async () => {
    await park();
    Object.assign(parent(), { status: 'aborted', history_phase: 'committed' });
    delete parent().restart_after;
    expect(await provider.getShutdownBlockerCount!({ allowPersistedDelegation: true })).toBe(1);
});
