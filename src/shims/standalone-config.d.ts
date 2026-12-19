/** Augment Nuxt RuntimeConfig so `config.sync/storage/auth` are typed for standalone tsc. */
declare module 'nuxt/schema' {
    interface RuntimeConfig {
        auth: { enabled: boolean; provider: string };
        sync: { enabled: boolean; provider: string; convexUrl: string; convexAdminKey: string };
        storage: { enabled: boolean; provider: string };
        admin: { auth: { jwtSecret: string } };
    }
    interface PublicRuntimeConfig {
        ssrAuthEnabled?: boolean;
        sync: { enabled: boolean; provider: string; convexUrl: string };
        storage: { enabled: boolean; provider: string };
        limits: { enabled: boolean; maxConversations: number };
        [key: string]: unknown;
    }
}

export {};
