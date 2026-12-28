import type { BackgroundJob, BackgroundJobProvider } from '~~/server/utils/background-jobs/types';
import { getChatJobExecution } from '~~/server/utils/background-jobs/types';
import { buildDelegationResume } from '~~/server/utils/background-jobs/delegation-resume';
import { DelegationWaitSchema, DelegationActivitySchema } from '~~/shared/chat/delegation-checkpoint';
import { delegationAdmissionFingerprint, delegationChildIdentities } from '~~/shared/chat/delegation-identities';
import { parseChatGenerationAdmissionEnvelope } from '~~/shared/chat/background-history';
import { toolCallFingerprint } from '~~/shared/chat/tool-ledger';
import { matchesToolResultStorage } from '~~/shared/chat/tool-result-artifact';
import { readRequestUsage } from '~~/shared/chat/compaction';
import { normalizeError } from '~~/shared/errors';
import { convexInternalApi } from '../../utils/convex-api';
import { fingerprint } from '../sync/history-fingerprint';
import { getConvexClient } from '../utils/convex-client';

type Fence = { parentJobId: string; leaseOwner: string; expectedRevision: number };
const fence = (input: Fence) => ({ job: input.parentJobId, owner: input.leaseOwner, revision: input.expectedRevision });

function terminalReceipt(parent: BackgroundJob) {
    const execution = getChatJobExecution(parent);
    const wait = DelegationWaitSchema.parse(execution?.delegationWait);
    const calls = parent.tool_calls?.filter(call => call.id === wait.callId);
    const call = calls?.[0];
    if (!call || calls?.length !== 1 || call.name !== 'delegate_chat' || typeof call.args !== 'string' ||
        toolCallFingerprint(call.name, call.args) !== wait.argumentFingerprint)
        throw Error('Invalid delegation terminal checkpoint');
    if (!execution?.delegationTerminalProjection) {
        if (call.status !== 'pending' && call.status !== 'loading') throw Error('Invalid pending delegation');
        return;
    }
    const activity = DelegationActivitySchema.parse(call.delegation);
    if (call.status !== 'error' || activity.callId !== wait.callId) throw Error('Invalid terminal delegation');
    return fingerprint({ admission: execution.history, snapshot: {
        status: parent.status, content: parent.content, reasoning: parent.reasoning, toolCalls: parent.tool_calls,
        usage: readRequestUsage(parent.usage), error: parent.error, completedAt: parent.completedAt,
    } });
}

/** Node owns the shared parsers and reducer. Convex owns the lease, wait
 * revision and canonical workspace fence for every transition. */
export function delegationProvider(project: (row: unknown) => BackgroundJob,
    limits: () => { total: number; user: number; workspace: number }) {
    const api = convexInternalApi.delegation;
    async function snapshot(job: string, owner: string, children = false) {
        const result = await getConvexClient().query(api.snapshot, { job, owner, children });
        return result && { parent: project(result.parent), children: (result.children as unknown[]).map(project) };
    }
    return {
        delegationCoordinatorVersion: 1,
        beginDelegationDispatch(job, owner) {
            return getConvexClient().mutation(api.beginDispatch, { job, owner });
        },
        commitDelegationDispatch(job, owner, sequence, execution, calls) {
            return getConvexClient().mutation(api.commitDispatch, { job, owner, sequence, execution, calls: calls ?? [] });
        },
        async parkDelegationWait(job, owner, execution, calls) {
            const wait = DelegationWaitSchema.parse(execution.delegationWait);
            if (wait.expiredAt !== undefined || wait.deadlineAt <= Date.now()) throw Error('Invalid delegation checkpoint');
            return getConvexClient().mutation(api.park, { job, owner, execution, calls: calls ?? [], limits: limits() });
        },
        async claimNextDelegationWait(owner, now, expires) {
            const client = getConvexClient();
            const row = await client.mutation(api.claim, { owner, duration: expires - now });
            if (!row) return null;
            const job = project(row);
            if (!DelegationWaitSchema.safeParse(getChatJobExecution(job)?.delegationWait).success) {
                await client.mutation(api.quarantine, { job: job.id, owner });
                throw Error('Invalid delegation checkpoint');
            }
            return job;
        },
        async admitDelegationChild(input) {
            const { parentJobId: job, leaseOwner: owner, child, childIndex: index } = input;
            const loaded = await snapshot(job, owner);
            const parent = loaded?.parent;
            if (!parent || parent.status !== 'streaming') return { status: 'not-owned' };
            const execution = getChatJobExecution(parent);
            if (!execution || !parent.generationId) throw Error('Invalid delegation parent');
            const wait = DelegationWaitSchema.parse(execution.delegationWait);
            const prepared = wait.children[index];
            const ids = delegationChildIdentities({ userId: parent.userId, workspaceId: execution.workspaceId,
                parentGenerationId: parent.generationId, callId: wait.callId, index });
            const digest = delegationAdmissionFingerprint(child);
            if (prepared?.kind !== 'prepared' || prepared.admissionId !== ids.admissionId || prepared.threadId !== ids.threadId ||
                prepared.userMessageId !== ids.userMessageId || prepared.assistantMessageId !== ids.assistantMessageId ||
                child.generationId !== ids.generationId || child.initialContent || child.initialReasoning || child.tool_calls ||
                child.workflow_state || !child.execution || 'kind' in child.execution || digest !== prepared.admissionFingerprint)
                throw Error('Invalid delegation admission');
            const history = parseChatGenerationAdmissionEnvelope(child.execution.history);
            if (history.workspaceId !== execution.workspaceId || history.generationId !== ids.generationId ||
                history.thread?.id !== ids.threadId || history.assistantMessage.id !== ids.assistantMessageId ||
                history.userMessage?.id !== ids.userMessageId) throw Error('Invalid child history');
            return getConvexClient().mutation(api.admit, { job, owner, child, digest, index,
                call: input.callId, fingerprint: input.argumentFingerprint, revision: input.revision, limits: limits() });
        },
        async commitDelegationWait(input) {
            const wait = DelegationWaitSchema.parse(input.wait);
            const settled = wait.children.filter(item => item.kind === 'prepared' && item.jobId && item.settlement);
            if (settled.length) {
                const loaded = await snapshot(input.parentJobId, input.leaseOwner, true);
                if (!loaded) return false;
                const previous = DelegationWaitSchema.parse(getChatJobExecution(loaded.parent)?.delegationWait);
                if (previous.revision !== input.expectedRevision) return false;
                for (const item of settled) {
                    if (item.kind !== 'prepared' || previous.children[item.index]?.settlement) continue;
                    const child = loaded.children.find((row: BackgroundJob) => row.id === item.jobId);
                    if (item.settlement?.kind === 'failed' && normalizeError(child?.error).code === 'ERR_MODEL_OUTCOME_UNKNOWN')
                        throw Error('Delegation outcome is uncertain');
                    if (item.settlement?.kind === 'complete' && item.settlement.result.kind === 'artifact' &&
                        (!child || !matchesToolResultStorage(item.settlement.result.reference, child.content, {
                            threadId: loaded.parent.threadId, parentAssistantId: loaded.parent.messageId,
                            callId: wait.callId + ':child:' + item.index,
                        }))) throw Error('Invalid delegation result');
                }
            }
            return getConvexClient().mutation(api.commit, { ...fence(input), wait });
        },
        stopInvalidDelegationWait(input) {
            return getConvexClient().mutation(api.stopInvalid, { ...fence(input), denied: input.authorizationDenied === true });
        },
        async cleanupDelegationWait(input) {
            const loaded = await snapshot(input.parentJobId, input.leaseOwner);
            if (!loaded) return 'not-owned';
            // A damaged ledger cannot authorize a projection or release evidence.
            // Still stop linked work under the same lease.
            let receipt: string | undefined;
            let project = false;
            try {
                receipt = terminalReceipt(loaded.parent);
                project = true;
            } catch {
                console.warn('[background-jobs] Invalid terminal delegation ledger', input.parentJobId);
            }
            return getConvexClient().mutation(api.stopChildren,
                { ...fence(input), expired: false, project, receipt });
        },
        expireDelegationWait(input) {
            return getConvexClient().mutation(api.stopChildren, { ...fence(input), expired: true });
        },
        async resumeDelegationWait(input) {
            const loaded = await snapshot(input.parentJobId, input.leaseOwner);
            if (!loaded || loaded.parent.status !== 'streaming' ||
                getChatJobExecution(loaded.parent)?.delegationWait?.revision !== input.expectedRevision) return 'not-owned';
            const checkpoint = buildDelegationResume(loaded.parent, input);
            return getConvexClient().mutation(api.resume, { ...fence(input), sync_revision: input.expectedSyncRevision,
                execution: checkpoint.execution, calls: checkpoint.toolCalls, limits: limits() });
        },
        deferDelegationHistory({ jobId: job, userId: user, generationId: generation, phase }) {
            return getConvexClient().mutation(api.deferHistory, { job, user, generation, phase });
        },
    } satisfies Partial<BackgroundJobProvider>;
}
