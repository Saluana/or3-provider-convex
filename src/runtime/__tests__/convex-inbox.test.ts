import { readFileSync } from 'node:fs';
import { ConvexHttpClient } from 'convex/browser';
import { anyApi, getFunctionName } from 'convex/server';
import { describe, expect, it, vi } from 'vitest';
import { createConvexInboxStore } from '../server/mcp/convex-inbox-store';

const transport = vi.hoisted(() => ({ get: vi.fn() }));
vi.mock('../server/utils/convex-client', () => ({ getConvexClient: () => transport.get() }));

describe('server-only cloud agent store', () => {
    it('reruns only a conflicted tool callback and returns the committed decision', async () => {
        const query = vi.fn().mockResolvedValueOnce({ sequence: 5, grants: '[]', calls: '[]' })
            .mockResolvedValueOnce({ sequence: 6, grants: '[]', calls: '[1]' });
        const mutation = vi.fn().mockResolvedValueOnce(false).mockResolvedValueOnce(true);
        transport.get.mockReturnValue({ query, mutation });
        const store = createConvexInboxStore();
        expect(await store.agentTools('agent','request', (_, calls) => ({ value: calls, calls: '[2]' }))).toBe('[1]');
        expect(mutation.mock.calls.map(([fn, data]) => [getFunctionName(fn), data.sequence]))
            .toEqual([['inbox:writeTools', 5], ['inbox:writeTools', 6]]);
    });
    it('never retries an ambiguous commit or exposes transport details', async () => {
        const mutation = vi.fn().mockRejectedValueOnce(Error('private request'))
            .mockRejectedValueOnce({ data: { inbox: 'waiting' } });
        transport.get.mockReturnValue({ mutation });
        const store = createConvexInboxStore();
        await expect(store.send('agent','client','text')).rejects.toThrow(/^unavailable$/);
        expect(mutation).toHaveBeenCalledTimes(1);
        await expect(store.send('agent','other','text')).rejects.toThrow(/^waiting$/);
    });
});

const fixture = process.env.OR3_CONVEX_INBOX_QUALIFICATION_FILE;
it.runIf(!!fixture)('qualifies cloud agents against an isolated deployment', async () => {
    const { url, adminKey, workspace, user: owner, other } = JSON.parse(readFileSync(fixture!, 'utf8'));
    expect(url).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/);
    const createClient = () => {
        const client = new ConvexHttpClient(url, { logger: false });
        client.setAdminAuth(adminKey);
        return client;
    };
    const client = createClient();
    // Separate clients bypass the SDK's per-client mutation queue.
    transport.get.mockImplementation(createClient);
    const store = createConvexInboxStore();
    const actor = { workspace, owner };
    const adjust = (id: string, change: string) => client.mutation(anyApi.inboxProbe.agentFixture, { id, change });
    const activate = async (binding: string) => {
        const { id } = await store.invite(actor, 'Agent', binding, 1);
        await expect(store.pair({ workspace, owner: other }, binding, binding, 'test', 1)).rejects.toThrow('invalid');
        await store.pair(actor, binding, binding, 'test', 1);
        await store.confirm(id, 'test');
        await store.reserveRoutine(id);
        if (!binding.startsWith('muse:')) {
            const record = { id, kind: 'DotEvent', binding, uid: null, owner, payload: 'old', expires: Date.now() + 60000 };
            expect(await store.compareIssuer(null, record)).toBe(true);
            expect(await store.compareIssuer('old', { ...record, payload: 'new' })).toBe(true);
            await store.removeIssuer('DotEvent', id, 'old');
            expect((await store.findIssuer('DotEvent', id))?.payload).toBe('new');
        }
        await store.routine(id);
        const turn = (await store.read(id))!;
        expect((await store.read(id))?.readAt).toBe(turn.readAt);
        await expect(store.reply(id, turn.requestId, 'wrong')).rejects.toThrow('denied');
        await store.reply(id, turn.requestId, 'test');
        expect((await store.bound(binding))?.status).toBe('active');
        return id;
    };
    const cancelled = await store.invite(actor, 'Cancelled', 'cancel', 1);
    await store.cancelSetup(cancelled.id);
    expect(await store.get(cancelled.id)).toBeUndefined();

    const dot = await activate('dot');
    expect((await store.list(actor)).map(row => row.id)).toEqual([dot]);
    await expect(new ConvexHttpClient(url, { logger: false }).query(anyApi.inbox.get, { id: dot })).rejects.toThrow();
    const initial = await store.page(dot);
    const huge = 'a'.repeat(192 * 1024 - 1) + '🙂' + 'b'.repeat(900 * 1024);
    const [a, b] = await Promise.all([store.send(dot, 'a', huge), store.send(dot, 'a', huge)]);
    expect(a.requestId).toBe(b.requestId);
    expect(a.text === huge).toBe(true);
    await expect(store.send(dot, 'a', 'changed')).rejects.toThrow('conflict');
    await expect(store.send(dot, 'b', 'new')).rejects.toThrow('waiting');
    const claims = (await Promise.all([store.claim(),store.claim()])).filter(Boolean);
    expect(claims).toHaveLength(1);
    const claim = claims[0]!;
    expect(await store.pending(claim)).toBe(true);
    await store.finish(claim, 'deferred');
    const next = (await store.claim())!;
    expect(next.attempt).toBe(2);
    await store.finish(claim, 'accepted');
    expect(await store.pending(next)).toBe(true);
    await store.finish(next, 'failed');
    expect(await store.claim()).toBeUndefined();
    await adjust(dot, 'age');
    await store.finish((await store.claim())!, 'failed');
    expect((await store.status(dot, 'a'))?.alert).toBe('failed');
    const reads = await Promise.all([store.read(dot,true),store.read(dot,true)]);
    expect(reads.filter(Boolean)).toHaveLength(1);
    const replies = await Promise.all([store.replyOnce(dot,a.requestId,'yes'),store.replyOnce(dot,a.requestId,'yes')]);
    expect(replies.filter(r => r.fresh)).toHaveLength(1);
    expect(replies[0].receipt).toBe(replies[1].receipt);
    const more = await store.page(dot, initial.cursor);
    expect(more.turns.map(row => row.reply?.text)).toEqual(['yes']);
    const withFiles = await store.send(dot, 'files', 'send a video');
    await store.read(dot);
    const payload = '\u001eOR3-reply-files-v1:' + JSON.stringify({ text: '', files: [
        { name: 'video.mp4', mimeType: 'video/mp4', dataBase64: 'YQAA'.repeat(690000) },
    ] });
    await expect(store.reply(dot, withFiles.requestId, huge)).rejects.toThrow('too_long');
    const receipt = await store.reply(dot, withFiles.requestId, payload);
    expect(await store.reply(dot, withFiles.requestId, payload)).toBe(receipt);
    await expect(store.reply(dot, withFiles.requestId, 'different')).rejects.toThrow('conflict');
    expect((await store.status(dot, 'files'))?.reply?.text === payload).toBe(true);
    const filePage = await store.page(dot, more.cursor);
    expect(filePage.turns[0]?.reply?.text === payload).toBe(true);
    expect((await store.page(dot, filePage.cursor)).turns).toEqual([]);
    expect((await store.page(dot)).older).toBeTruthy();
    const stopped = await store.send(dot,'b','stop');
    await store.stop(dot, stopped.requestId);
    await store.send(dot,'c','next');
    expect((await store.replyOnce(dot,stopped.requestId,'late')).fresh).toBe(false);
    expect((await store.status(dot,'b'))?.reply?.late).toBe(true);
    expect((await store.read(dot))?.clientId).toBe('c');
    await store.erase(dot);
    expect((await store.page(dot,more.cursor)).reset).toBe(true);
    await expect(store.send(dot,'a','again')).rejects.toThrow('conflict');
    await store.send(dot,'d','keep this');
    expect((await store.page(dot)).turns.map(t => t.text)).toEqual(['keep this']);
    await store.invalidate('dot');
    expect(await store.findIssuer('DotEvent',dot)).toBeUndefined();
    await expect(store.erase(dot)).rejects.toThrow('conflict');
    expect((await store.maintain(1)).some(g => g.id === dot)).toBe(true);
    await store.cleaned(dot);
    await store.erase(dot);
    expect(await store.get(dot)).toBeUndefined();

    const binding = 'muse:agent';
    const common = { owner, binding, uid: 'lookup', expires: Date.now() + 60000 };
    await store.saveIssuer({ ...common, id: 'token', kind: 'Grant', payload: 'sealed' });
    const id = await activate(binding);
    const signal = { ...common, kind: 'MuseSignal', id, payload: 'v1' };
    const races = await Promise.all(['v1','v2'].map(payload => store.compareIssuer(null,{ ...signal, payload })));
    expect(races.filter(Boolean)).toHaveLength(1);
    await store.renewMuse(binding, owner, Date.now()+120000, 'token', 'renewed');
    expect((await store.findIssuer('Grant','lookup',true))?.payload).toBe('renewed');
    const ticket = { ...common, kind: 'AttachmentDownload', id: 'ticket', payload: 'sealed' };
    await store.saveIssuer(ticket);
    const outcomes = await Promise.allSettled([store.consumeIssuer(ticket.kind, ticket.id),store.consumeIssuer(ticket.kind, ticket.id)]);
    expect(outcomes.filter(result => result.status === 'fulfilled')).toHaveLength(1);
    const { requestId } = await store.send(id,'message','hello');
    expect(await store.museSignal(id)).toBe(requestId);
    const picked = await Promise.all([store.claimMuse(id),store.claimMuse(id)]);
    const first = picked.find(Boolean)!;
    expect(picked.filter(Boolean)).toHaveLength(1);
    for (let i=0;i<2;i++) {
        await adjust(id,'age');
        expect(await store.museSignal(id)).toContain(':fetched:');
        expect((await store.claimMuse(id))?.readAt).toBe(first.readAt);
    }
    await adjust(id,'age');
    expect(await store.claimMuse(id)).toBeUndefined();
    expect(await store.museRecovery(id)).toEqual({ requestId, stalled: true });
    await store.retryMuse(id,requestId);
    expect((await store.claimMuse(id))?.readAt).toBe(first.readAt);
    const claimTool = () => store.agentTools(id, requestId, (_, calls) => calls === '[]' ?
        { value: true, calls: 'claimed', grants: 'approved' } : { value: false });
    expect((await Promise.all([claimTool(),claimTool()])).filter(Boolean)).toHaveLength(1);
    await adjust(id, 'age');
    expect(await store.museRecovery(id)).toBeUndefined();
    await expect(store.retryMuse(id, requestId)).rejects.toThrow('conflict');
    await store.agentTools(id,requestId, () => ({ value: null, calls: huge }));
    expect(await store.agentTools(id,requestId, (grants,calls) => ({ value: grants === 'approved' && calls === huge }))).toBe(true);
    await adjust(id, 'viewer');
    await expect(store.agentTools(id, requestId, () => ({ value: null }))).rejects.toThrow('denied');
    await adjust(id,'rejoin');
    expect((await store.get(id))?.status).toBe('revoked');
    expect(await store.findIssuer('Grant','token')).toBeUndefined();
    await expect(store.read(id)).rejects.toThrow('denied');
    const restored = await activate('dot-restored');
    const before = await store.page(restored);
    for (let i = 0; i < 26; i++) {
        const sent = await store.send(restored, String(i), 'saved');
        if (i === 0) await adjust(restored, 'age');
        await store.stop(restored, sent.requestId);
    }
    const changes = await store.page(restored, before.cursor);
    expect(changes.more).toBe(true);
    expect(changes.turns).toHaveLength(25);
    expect((await store.page(restored, changes.cursor)).turns.map(t => t.clientId)).toEqual(['25']);
    const recent = await store.page(restored);
    expect((await store.page(restored, undefined, recent.older)).turns).toHaveLength(2);
    await store.maintain(1, 2);
    expect(await store.status(restored,'0')).toBeUndefined();
    expect((await store.page(restored, recent.cursor)).reset).toBe(true);
    await store.send(restored,'saved','retained');
    await store.restore();
    expect((await store.get(restored))?.status).toBe('revoked');
    expect(await store.findIssuer('DotEvent',restored)).toBeUndefined();
    await expect(store.read(restored)).rejects.toThrow('denied');
    expect((await store.status(restored,'saved'))?.text).toBe('retained');
    await store.cleaned(restored);
    await store.erase(restored);
    const old = [await activate('one'), await activate('two')];
    await store.maintain(2);
    for (const id of old) {
        expect((await store.get(id))?.status).toBe('revoked');
        await expect(store.read(id)).rejects.toThrow('denied');
    }
    await expect(store.invite(actor, 'Old worker', 'old', 1)).rejects.toThrow('denied');
}, 60000);
