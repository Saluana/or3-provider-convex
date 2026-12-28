import { anyApi } from 'convex/server';

type NamespaceApi = Record<string, any>;
type AnyApiShape = Record<string, NamespaceApi | undefined>;

function createNamespaceProxy(namespace: string): NamespaceApi {
    return new Proxy(
        {},
        {
            get(_target, prop) {
                if (typeof prop !== 'string') return undefined;
                const namespaceApi = (anyApi as AnyApiShape)[namespace];
                return namespaceApi?.[prop];
            },
        }
    );
}

export const convexApi = {
    admin: createNamespaceProxy('admin'),
    storage: createNamespaceProxy('storage'),
    sync: createNamespaceProxy('sync'),
    users: createNamespaceProxy('users'),
    workspaces: createNamespaceProxy('workspaces'),
} as const;

export const workspaceTemplateApi = createNamespaceProxy('workspaceTemplates');

export const convexInternalApi = {
    admin: createNamespaceProxy('admin'),
    storage: createNamespaceProxy('storage'),
    backgroundJobs: createNamespaceProxy('backgroundJobs'),
    delegation: createNamespaceProxy('delegation'),
    connect: createNamespaceProxy('connect'),
    hostSettings: createNamespaceProxy('hostSettings'),
    inbox: createNamespaceProxy('inbox'),
    inboxIssuer: createNamespaceProxy('inboxIssuer'),
    inboxMaintenance: createNamespaceProxy('inboxMaintenance'),
    notifications: createNamespaceProxy('notifications'),
    pluginConnections: createNamespaceProxy('pluginConnections'),
    rateLimits: createNamespaceProxy('rateLimits'),
    sync: createNamespaceProxy('sync'),
    users: createNamespaceProxy('users'),
    webhooks: createNamespaceProxy('webhooks'),
    workspaces: createNamespaceProxy('workspaces'),
} as const;

export const convexApiContractNames = [
    'admin:ensureDeploymentAdmin',
    'storage:deletionCapability',
    'sync:pull',
    'sync:pullChecked',
    'sync:explorerCapability',
    'sync:getHistoryIncarnation',
    'sync:retainUnavailableRecord',
    'sync:queryCanonicalStorage',
    'sync:snapshot',
    'sync:push',
    'sync:updateDeviceCursor',
    'sync:watchChanges',
    'workspaces:create',
    'workspaces:createInvite',
    'workspaces:consumeInvite',
    'workspaces:ensure',
    'workspaces:listInvites',
    'workspaces:listMyWorkspaces',
    'workspaces:remove',
    'workspaces:revokeInvite',
    'workspaces:setActive',
    'workspaces:update',
] as const;

export const convexInternalApiContractNames = [
    'admin:compareAndSetWorkspaceSetting',
    'admin:createWorkspace',
    'admin:getWorkspace',
    'admin:getWorkspaceSetting',
    'admin:grantAdmin',
    'admin:isAdmin',
    'admin:listAdmins',
    'admin:listWorkspaceMembers',
    'admin:listWorkspaces',
    'admin:removeWorkspaceMember',
    'admin:restoreWorkspace',
    'admin:revokeAdmin',
    'admin:searchUsers',
    'admin:setWorkspaceMemberRole',
    'admin:setWorkspaceSetting',
    'admin:softDeleteWorkspace',
    'admin:upsertWorkspaceMember',
    'storage:generateUploadUrl',
    'storage:commitUpload',
    'storage:cancelUploadIntent',
    'storage:deleteObject',
    'storage:gcDeletedFiles',
    'storage:purgeWorkspaceUploads',
    'sync:watchVersion',
    'sync:inspectUnavailable',
    'sync:exportUnavailable',
    'sync:revalidateUnavailable',
    'sync:repairUnavailable',
    'storage:getFileUrl',
    'storage:getBackupFileUrl',
    'sync:backupSnapshot',
    'sync:readDocumentPreview',
    'sync:readChatHistory',
    'delegation:beginDispatch',
    'delegation:commitDispatch',
    'delegation:park',
    'delegation:claim',
    'delegation:quarantine',
    'delegation:snapshot',
    'delegation:admit',
    'delegation:commit',
    'delegation:stopInvalid',
    'delegation:stopChildren',
    'delegation:resume',
    'delegation:deferHistory',
    'backgroundJobs:abort',
    'backgroundJobs:getControl',
    'backgroundJobs:checkAborted',
    'backgroundJobs:claim',
    'backgroundJobs:claimNext',
    'backgroundJobs:claimClientTool',
    'backgroundJobs:cleanup',
    'backgroundJobs:complete',
    'backgroundJobs:create',
    'backgroundJobs:fail',
    'backgroundJobs:get',
    'backgroundJobs:findByIdempotencyKey',
    'backgroundJobs:getActiveCount',
    'backgroundJobs:getShutdownBlockerCount',
    'backgroundJobs:deferHistoryRetry',
    'backgroundJobs:listPendingHistory',
    'backgroundJobs:renewLease',
    'backgroundJobs:saveTerminalSnapshot',
    'backgroundJobs:completeAdmissionHistoryPhase',
    'backgroundJobs:setHistoryPhase',
    'backgroundJobs:update',
    'backgroundJobs:updateExecution',
    'backgroundJobs:settleClientTool',
    'connect:abandonEnvironmentProvisioning',
    'connect:approveDeviceAuthorization',
    'connect:beginEnvironmentRevocation',
    'connect:claimNextEnvironmentLifecycle',
    'connect:completeEnvironmentProvisioning',
    'connect:completeEnvironmentRevocation',
    'connect:createDeviceAuthorization',
    'connect:denyDeviceAuthorization',
    'connect:getDeviceAuthorizationByUserHash',
    'connect:getEnvironmentByControlTokenHash',
    'connect:listEnvironmentsForScope',
    'connect:pollDeviceAuthorization',
    'connect:purgeConnectRetention',
    'connect:purgeLegacyUserCodeDisplays',
    'connect:recordEnvironmentLifecycleFailure',
    'connect:reserveDeviceAuthorization',
    'connect:rotateAuthorizationCredential',
    'connect:rotateEnvironmentCredential',
    'connect:revokeEnvironment',
    'connect:saveEnvironmentRelayProgress',
    'hostSettings:compareAndSetHostSetting',
    'hostSettings:getHostSetting',
    'hostSettings:getLegacyWorkspaceSetting',
    'hostSettings:setHostSetting',
    'inbox:get',
    'inbox:bound',
    'inbox:list',
    'inbox:invite',
    'inbox:pair',
    'inbox:confirm',
    'inbox:reserveRoutine',
    'inbox:routine',
    'inbox:revoke',
    'inbox:cancelSetup',
    'inbox:erase',
    'inbox:send',
    'inbox:status',
    'inbox:queuedMuse',
    'inbox:museSignal',
    'inbox:museRecovery',
    'inbox:retryMuse',
    'inbox:read',
    'inbox:replyOnce',
    'inbox:stop',
    'inbox:page',
    'inbox:claim',
    'inbox:pending',
    'inbox:finish',
    'inbox:readTools',
    'inbox:writeTools',
    'inboxIssuer:findIssuer',
    'inboxIssuer:saveIssuer',
    'inboxIssuer:consumeIssuer',
    'inboxIssuer:removeIssuer',
    'inboxIssuer:invalidate',
    'inboxIssuer:purgeIssuer',
    'inboxIssuer:renewMuse',
    'inboxMaintenance:purgeHistory',
    'inboxMaintenance:maintain',
    'inboxMaintenance:cleaned',
    'inboxMaintenance:restore',
    'inboxMaintenance:checkGrant',
    'inboxMaintenance:sweep',
    'notifications:create',
    'notifications:getByUser',
    'notifications:markRead',
    'pluginConnections:list',
    'pluginConnections:get',
    'pluginConnections:insert',
    'pluginConnections:update',
    'pluginConnections:remove',
    'pluginConnections:getTestEvidence',
    'pluginConnections:setTestEvidence',
    'rateLimits:checkAndRecord',
    'rateLimits:cleanup',
    'rateLimits:getStats',
    'sync:gcChangeLog',
    'sync:gcTombstones',
    'sync:admitChatGeneration',
    'sync:finalizeChatGeneration',
    'sync:retainChatToolResult',
    'sync:readChatToolResult',
    'sync:runScheduledGc',
    'sync:runWorkspaceGc',
    'users:getAuthAccountByProvider',
    'users:getAuthAccountByUserId',
    'webhooks:cancelDeliveriesByWebhook',
    'webhooks:claimPendingDeliveries',
    'webhooks:createDeliveryLog',
    'webhooks:createWebhook',
    'webhooks:deleteDeliveryLogsByWebhook',
    'webhooks:deleteWebhook',
    'webhooks:disableAllWebhooks',
    'webhooks:getDeliveryLogs',
    'webhooks:getRecentTerminalDeliveries',
    'webhooks:getWebhook',
    'webhooks:listActiveCustomHookNames',
    'webhooks:listAdminWebhooks',
    'webhooks:listWebhooks',
    'webhooks:listWebhooksByCustomHook',
    'webhooks:listWebhooksByEvent',
    'webhooks:purgeExpiredLogs',
    'webhooks:resetStaleInFlightDeliveries',
    'webhooks:updateDeliveryLog',
    'webhooks:updateWebhook',
    'webhooks:updateWebhookHealth',
    'workspaces:acceptInviteAndProvisionUser',
    'workspaces:getUserWorkspace',
    'workspaces:listInvitesInternal',
    'workspaces:resolveSession',
    'workspaces:validateInviteInternal',
] as const;

export function getConvexApiReference(functionName: string): any {
    if ((convexInternalApiContractNames as readonly string[]).includes(functionName)) {
        throw new Error(`Internal Convex function is not public: ${functionName}`);
    }
    const [namespace, handler] = functionName.split(':');
    if (!namespace || !handler) {
        throw new Error(`Invalid Convex function name: ${functionName}`);
    }
    const namespaceApi = (anyApi as AnyApiShape)[namespace];
    const reference = namespaceApi?.[handler];
    if (!reference) {
        throw new Error(`Missing Convex function reference: ${functionName}`);
    }
    return reference;
}

export function getConvexInternalApiReference(functionName: string): any {
    const [namespace, handler] = functionName.split(':');
    if (!namespace || !handler) {
        throw new Error(`Invalid Convex internal function name: ${functionName}`);
    }
    const namespaceApi = (anyApi as AnyApiShape)[namespace];
    const reference = namespaceApi?.[handler];
    if (!reference) {
        throw new Error(`Missing Convex internal function reference: ${functionName}`);
    }
    return reference;
}
