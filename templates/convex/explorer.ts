import { ConvexError } from 'convex/values';
import {
    EXPLORER_CAPABILITY, explorerIdentityMatches, explorerMutationIdentity, hasExplorerSemantics,
} from './syncContract/shared/explorer/sync_contract';

type Entry = { tableName: string; pk: string; payload?: unknown };

function requireExplorer(capability?: string) {
    if (capability !== EXPLORER_CAPABILITY) {
        throw new ConvexError({ code: 'OR3_EXPLORER_UPDATE_REQUIRED', statusCode: 426,
            requiredCapability: EXPLORER_CAPABILITY });
    }
}

export function checkExplorerPage(capability: string | undefined, ...pages: ReadonlyArray<readonly Entry[]>) {
    if (capability === EXPLORER_CAPABILITY) return;
    if (pages.some(page => page.some(row => hasExplorerSemantics(row.tableName, row.pk, row.payload)))) {
        requireExplorer(capability);
    }
}

export async function checkExplorerWrite(capability: string | undefined, op: {
    table_name: string; pk: string; operation: 'put' | 'delete'; payload?: unknown;
}, stored: unknown, scopes: Map<string, string>): Promise<boolean> {
    if (!hasExplorerSemantics(op.table_name, op.pk, op.payload) &&
        !hasExplorerSemantics(op.table_name, op.pk, stored)) return true;
    requireExplorer(capability);
    const identity = explorerMutationIdentity(op.table_name, op.pk, op.operation, op.payload, stored);
    if (!identity.valid) return false;
    for (const item of [identity.existing, identity.incoming]) {
        if (!item) continue;
        if (item.hashInput) {
            const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(item.hashInput));
            const digest = Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, '0')).join('');
            if (!explorerIdentityMatches(op.pk, item, digest)) return false;
        }
        // Two puts in one batch see the same pre-batch row during admission.
        if (scopes.has(op.pk) && scopes.get(op.pk) !== item.title) return false;
        scopes.set(op.pk, item.title);
    }
    return true;
}
