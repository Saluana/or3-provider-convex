import { getAdminConvexClient } from '../../auth/convex-auth-workspace-store';
import { workspaceTemplateApi as api } from '../../../utils/convex-api';

type Changes = { checks?: Record<string, string | null>; set?: Record<string, string | null>; increment?: string[] };
// These internal functions may be invoked only by the host, including for anonymous landing page requests.
const client = () => getAdminConvexClient('templates', 'workspace-templates');

export function createWorkspaceTemplateStore() {
    return {
        read: (keys: string[]): Promise<(string | null)[]> => client().query(api.read, { keys }),
        commit: (changes: Changes): Promise<boolean> => client().mutation(api.commit, changes),
        workspaceIsLive: (workspaceId: string): Promise<boolean> => client().query(api.workspaceIsLive, { workspaceId }),
    };
}
export const templateMedia = {
    put: (bytes: Uint8Array, mimeType: string): Promise<string> =>
        client().action(api.putMedia, { bytes: new Uint8Array(bytes).buffer, mimeType }),
    read: async (id: string): Promise<Uint8Array> => new Uint8Array(await client().action(api.readMedia, { id })),
    remove: async (id: string): Promise<void> => { await client().mutation(api.removeMedia, { id }); },
};
