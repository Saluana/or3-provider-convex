import { defineNitroPlugin } from 'nitropack/runtime/plugin';
import { useRuntimeConfig } from '#imports';
import * as inbox from '~~/server/mcp/store';
import { CONVEX_PROVIDER_ID } from '~~/shared/cloud/provider-ids';
import { createConvexInboxStore } from '../mcp/convex-inbox-store';

export default defineNitroPlugin(() => {
    const config = useRuntimeConfig();
    // Synchronous hosts also use v1 and would treat Promise<boolean> as true.
    if (Reflect.get(inbox, 'supportsAsyncInboxStore') !== true || !config.auth.enabled ||
        (config.sync.provider || config.public.sync.provider) !== CONVEX_PROVIDER_ID) return;
    inbox.registerInboxStore({ id: CONVEX_PROVIDER_ID, create: createConvexInboxStore });
});
