import { afterEach, describe, expect, it, vi } from "vitest";
import { getFunctionName } from "convex/server";
import { readFileSync, readdirSync } from "node:fs";
import { join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";
import { compareSyncTuple, ChangeStampSchema } from "~~/shared/sync/schemas";
import { readRequestUsage } from "~~/shared/chat/compaction";
import templateSchema from "../../../templates/convex/schema";
import { convexJobProvider } from "../server/background-jobs/convex-provider";
import { ConvexSyncGatewayAdapter } from "../server/sync/convex-sync-gateway-adapter";
import { reconcileBackgroundJobHistory } from "~~/server/utils/background-jobs/history";
import { registerSyncGatewayAdapter, getActiveSyncGatewayAdapter } from "~~/server/sync/gateway/registry";
import { registerAuthWorkspaceStore } from "~~/server/auth/store/registry";
import type { AuthWorkspaceStore } from "~~/server/auth/store/types";
import { canonicalHistoryContext } from "~~/server/utils/chat/canonical-history-context";
import { createHistoryRetrievalService } from "~~/shared/chat/history-retrieval";
import { prepareToolResultStorage, readToolResultStorage } from "~~/shared/chat/tool-result-artifact";

const localTransport = vi.hoisted(() => ({
  query: vi.fn(), mutation: vi.fn(), adapter: undefined as any,
}));
vi.mock("../server/utils/convex-client", () => ({ getConvexClient: () => localTransport }));
vi.mock("~~/server/utils/background-jobs/store", () => ({
  getJobConfig: () => ({ maxConcurrentJobs: 20, maxConcurrentJobsPerUser: 5 }),
}));
vi.mock("~~/server/auth/token-broker/resolve", () => ({ resolveProviderToken: async () => "fixture-token" }));
vi.mock("~~/server/auth/session", () => ({ resolveSessionContext: async () => ({ authenticated: false }) }));
vi.mock("~~/server/utils/webhooks/runtime", () => ({ emitWebhookSystemHook: async () => undefined }));
vi.mock("../server/utils/convex-gateway", () => ({
  getConvexGatewayClient: () => localTransport, getConvexAdminGatewayClient: () => localTransport,
  buildGatewayAdminIdentity: () => ({}),
}));

const importedSyncFunctions = await import(
  /* @vite-ignore */ new URL(
    "../../../templates/convex/sync.ts",
    import.meta.url,
  ).href
);
const syncFunctions = Object.fromEntries(Object.entries(importedSyncFunctions).map(([name, raw]) => {
  const fn = raw as RegisteredFunction;
  return [name, fn?._handler ? { ...fn, _handler: (ctx: any, args: any) => fn._handler(ctx, { history_incarnation: 'fixture-history', history_incarnation_capability: 'incarnation-v1', unavailable_record_capability: 'unavailable-v1', ...args }) } : raw];
}));
const notificationFunctions = await import(
  /* @vite-ignore */ new URL(
    "../../../templates/convex/notifications.ts",
    import.meta.url,
  ).href
);
const backgroundJobFunctions = await import(
  /* @vite-ignore */ new URL("../../../templates/convex/backgroundJobs.ts", import.meta.url).href
);

type RegisteredFunction = {
  _handler: (ctx: any, args: any) => Promise<any>;
  exportArgs: () => string;
  isInternal?: boolean;
};

type Row = Record<string, any> & { _id: string };
type FixtureTables = Record<string, Row[]> & Record<
  "auth_accounts" | "workspaces" | "workspace_members" | "server_version_counter" |
  "device_cursors" | "messages" | "projects" | "threads" | "tombstones" |
  "upload_intents" | "sync_record_versions" | "sync_snapshot_sessions" | "sync_snapshot_pages" |
  "change_log" | "file_meta" | "kv" | "notifications" | "posts", Row[]>;

afterEach(() => vi.unstubAllGlobals());

function uuidOp(label: string): string {
  let hex = "";
  for (const ch of label) hex += ch.charCodeAt(0).toString(16).padStart(2, "0");
  hex = hex.padEnd(32, "0").slice(0, 32);
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-a${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

const INDEX_FIELDS: Record<string, string[]> = {
  by_provider: ["provider", "provider_user_id"],
  by_workspace_user: ["workspace_id", "user_id"],
  by_workspace_user_device: ["workspace_id", "owner_user_id", "device_id"],
  by_workspace_updated: ["workspace_id", "updated_at"],
  by_workspace_expiry: ["workspace_id", "expires_at", "retain_until"],
  by_workspace: ["workspace_id"],
  by_workspace_id: ["workspace_id", "id"],
  by_workspace_hash: ["workspace_id", "hash"],
  by_workspace_status: ["workspace_id", "status", "_creationTime"],
  by_workspace_table_pk: ["workspace_id", "table_name", "pk"],
  by_workspace_table_pk_version: [
    "workspace_id",
    "table_name",
    "pk",
    "server_version",
  ],
  by_workspace_version: ["workspace_id", "server_version"],
  by_history_order: ["workspace_id", "thread_id", "index", "order_key", "id"],
  by_workspace_thread: ["workspace_id", "thread_id"],
  by_op_id: ["op_id"],
  by_available_history: ["history_phase", "history_waiting", "history_retry_at"],
  by_page: ["session_id", "table_index", "after_pk", "page_size", "chunk"],
};

class MemoryQuery {
  private conditions: Array<{
    op: "eq" | "gt" | "gte" | "lt" | "lte";
    field: string;
    value: unknown;
  }> = [];
  private indexName = "";
  private direction: "asc" | "desc" = "asc";

  constructor(
    private readonly rows: Row[],
    private readonly takeCounts: number[],
  ) {}

  withIndex(indexName: string, build: (q: any) => unknown): this {
    this.indexName = indexName;
    const chain = {
      eq: (field: string, value: unknown) => {
        this.conditions.push({ op: "eq", field, value });
        return chain;
      },
      gt: (field: string, value: unknown) => {
        this.conditions.push({ op: "gt", field, value });
        return chain;
      },
      gte: (field: string, value: unknown) => {
        this.conditions.push({ op: "gte", field, value });
        return chain;
      },
      lt: (field: string, value: unknown) => {
        this.conditions.push({ op: "lt", field, value });
        return chain;
      },
      lte: (field: string, value: unknown) => {
        this.conditions.push({ op: "lte", field, value });
        return chain;
      },
    };
    build(chain);
    return this;
  }

  order(direction: "asc" | "desc"): this {
    this.direction = direction;
    return this;
  }

  async unique(): Promise<Row | null> { return this.first(); }

  async first(): Promise<Row | null> {
    return this.materialize()[0] ?? null;
  }

  async collect(): Promise<Row[]> {
    return this.materialize();
  }

  async take(count: number): Promise<Row[]> {
    this.takeCounts.push(count);
    return this.materialize().slice(0, count);
  }

  async *[Symbol.asyncIterator]() {
    yield* this.materialize();
  }

  private materialize(): Row[] {
    const fields = INDEX_FIELDS[this.indexName] ?? ["_id"];
    const filtered = this.rows.filter((row) =>
      this.conditions.every(({ op, field, value }) => {
        if (op === "eq") return row[field] === value;
        if (typeof row[field] === "string" && typeof value === "string") {
          const order = compareSyncTuple([row[field]], [value]);
          return op === "gt" ? order > 0 : op === "gte" ? order >= 0 : op === "lt" ? order < 0 : order <= 0;
        }
        if (field === "history_retry_at" && row[field] === undefined) return op === "lte";
        if (op === "gt") return row[field] > (value as any);
        if (op === "gte") return row[field] >= (value as any);
        if (op === "lt") return row[field] < (value as any);
        return row[field] <= (value as any);
      }),
    );
    filtered.sort((left, right) => {
      for (const field of fields) {
        if (typeof left[field] === "string" && typeof right[field] === "string") {
          const order = compareSyncTuple([left[field]], [right[field]]);
          if (order) return this.direction === "asc" ? order : -order;
          continue;
        }
        if (left[field] < right[field])
          return this.direction === "asc" ? -1 : 1;
        if (left[field] > right[field])
          return this.direction === "asc" ? 1 : -1;
      }
      return 0;
    });
    return filtered;
  }
}

function createFixture(role: "viewer" | "editor" = "viewer") {
  const tables: FixtureTables = {
    sync_history: [{ _id: 'history', key: 'history', incarnation: 'fixture-history', phase: 'ready' }],
    sync_unavailable_records: [], sync_unavailable_sources: [],
    auth_accounts: [
      {
        _id: "account-1",
        provider: "clerk",
        provider_user_id: "subject-1",
        user_id: "user-1",
      },
    ],
    workspaces: [
      {
        _id: "ws-1",
        name: "Workspace",
        owner_user_id: "user-1",
        created_at: 1,
        deleted: false,
      },
    ],
    workspace_members: [
      {
        _id: "member-1",
        workspace_id: "ws-1",
        user_id: "user-1",
        role,
      },
    ],
    server_version_counter: [
      { _id: "counter-1", workspace_id: "ws-1", value: 5 },
    ],
    device_cursors: [],
    messages: [
      {
        _id: "message-doc-1",
        workspace_id: "ws-1",
        id: "message-1",
        thread_id: "thread-a", role: "assistant", index: 1, order_key: "a", created_at: 1, updated_at: 1,
        deleted: false,
        data: { text: "hello" },
        clock: 1,
        hlc: "1:0:dev",
        op_id: "op-1",
        server_version: 1,
      },
    ],
    projects: [
      {
        _id: "project-doc-1",
        workspace_id: "ws-1",
        id: "project-1",
        name: "deleted project",
        deleted: true,
        deleted_at: 1003,
        server_deleted_at: 1003,
        clock: 3,
        hlc: "3:0:dev",
        op_id: "op-3",
        server_version: 3,
      },
    ],
    threads: [
      {
        _id: "thread-doc-a",
        workspace_id: "ws-1",
        id: "thread-a",
        status: "active", pinned: false, forked: false, created_at: 1, updated_at: 1,
        title: "before",
        deleted: false,
        clock: 4,
        hlc: "4:0:dev",
        op_id: "op-4",
        server_version: 4,
      },
      {
        _id: "thread-doc-b",
        workspace_id: "ws-1",
        id: "thread-b",
        status: "active", pinned: false, forked: false, created_at: 1, updated_at: 1,
        title: "stable",
        deleted: false,
        clock: 5,
        hlc: "5:0:dev",
        op_id: "op-5",
        server_version: 5,
      },
    ],
    tombstones: [
      {
        _id: "tombstone-1",
        workspace_id: "ws-1",
        table_name: "projects",
        pk: "project-1",
        deleted_at: 1003,
        server_deleted_at: 1003,
        clock: 3,
        hlc: "3:0:dev",
        op_id: "op-3",
        server_version: 3,
      },
    ],
    upload_intents: [],
    sync_record_versions: [],
    sync_snapshot_sessions: [],
    sync_snapshot_pages: [],
    change_log: [],
    file_meta: [],
    kv: [],
    notifications: [],
    posts: [],
  };
  const takeCounts: number[] = [];
  let inserted = 0;
  const db = {
    normalizeId: (table: string, id: string) => id.startsWith(`${table}-`) ? id : null,
    query: (table: string) => new MemoryQuery(tables[table] ?? [], takeCounts),
    insert: async (table: string, value: Record<string, unknown>) => {
      inserted += 1;
      const id = `${table}-${inserted}`;
      (tables[table] ??= []).push({ _id: id, ...value });
      return id;
    },
    get: async (id: string) =>
      Object.values(tables)
        .flat()
        .find((row) => row._id === id) ?? null,
    patch: async (id: string, value: Record<string, unknown>) => {
      const row = Object.values(tables)
        .flat()
        .find((candidate) => candidate._id === id);
      if (!row) throw new Error(`Missing row: ${id}`);
      Object.assign(row, value);
    },
    replace: async (id: string, value: Record<string, unknown>) => {
      for (const rows of Object.values(tables)) {
        const index = rows.findIndex((candidate) => candidate._id === id);
        if (index >= 0) { rows[index] = { _id: id, ...value }; return; }
      }
      throw new Error(`Missing row: ${id}`);
    },
    delete: async (id: string) => {
      for (const rows of Object.values(tables)) {
        const index = rows.findIndex((candidate) => candidate._id === id);
        if (index >= 0) {
          rows.splice(index, 1);
          return;
        }
      }
    },
  };
  const ctx = {
    auth: {
      getUserIdentity: async () => ({
        subject: "subject-1",
        issuer: "https://clerk.example.test",
      }),
    },
    db,
  };
  return { ctx, tables, takeCounts };
}

// Failure modes: transport allowlists, template storage/projections, and finalizer
// field picking can each lose usage. Recovery must discard an uncheckpointed
// measurement; invalid optional metadata cannot fail text or weaken ownership.
// This executes production handlers with the existing in-memory DB fixture; it
// does not emulate Convex's deployed transaction/validator execution engine.
function measuredUsage(prompt_tokens = 400, iteration = 2) {
  return {
    prompt_tokens, completion_tokens: 12, model: "test-model",
    request_id: `request-${iteration}`, iteration, measured_at: 123,
    prefix_message_count: 4, prefix_hash: `prefix-${iteration}`,
    configuration_hash: "configuration", input_estimate_tokens: prompt_tokens - 10,
  };
}

async function createUsageJob(fixture: ReturnType<typeof createFixture>) {
  const created = await (backgroundJobFunctions.create as RegisteredFunction)._handler(fixture.ctx, {
    user_id: "user-1", thread_id: "thread-a", message_id: "message-1", model: "test-model",
    generation_id: "generation-1", sync_provider_id: "convex", history_phase: "ready",
    execution: { version: 1, workspaceId: "ws-1", body: {}, contentBase: "base", reasoningBase: "base reason" },
    max_concurrent_jobs: 20, max_concurrent_jobs_per_user: 5,
  });
  return created.jobId as string;
}

function finalizationInput(usage: unknown = measuredUsage()) {
  return {
    workspace_id: "ws-1", actor_user_id: "user-1", generation_id: "generation-1",
    message_id: "message-1", admission_clock: 1, fingerprint: "terminal-fingerprint",
    device_id: "background:generation-1", op_id: uuidOp("finalize-usage"),
    snapshot: { status: "complete", content: "final text", reasoning: "final reasoning", usage,
      toolCalls: [{ name: "lookup", status: "complete" }], completedAt: 2000 },
  };
}

describe("Convex background request usage persistence", () => {
  it("lets a current viewer recover only their own settled admission receipt", async () => {
    const fixture = createFixture("editor");
    fixture.tables.messages[0]!.data = { generation_id: "generation-1" };
    const route = async (reference: any, args: any) => {
      const [, name] = getFunctionName(reference).split(":");
      return await (syncFunctions[name!] as RegisteredFunction)._handler(fixture.ctx, structuredClone(args));
    };
    localTransport.query.mockImplementation(route);
    localTransport.mutation.mockImplementation(route);
    const adapter = new ConvexSyncGatewayAdapter();
    const actor = { userId: "user-1", workspaceId: "ws-1" };
    const admission = { version: 1 as const, kind: "continuation" as const,
      admissionId: "admission", generationId: "generation-1", expectedAssistant: { clock: 1 },
      workspaceId: "ws-1", threadId: "thread-a", messageId: "message-1",
      assistantMessage: { id: "message-1", index: 1, order_key: "b", deleted: false, created_at: 1, updated_at: 1,
        clock: 2, pending: true, thread_id: "thread-a", role: "assistant" as const, data: { generation_id: "generation-1" } } };
    await adapter.admitChatGeneration(actor, admission);
    const snapshot = { status: "complete" as const, content: "answer", reasoning: "", completedAt: 2000 };
    const finalize = (conditions: Record<string, unknown>) =>
      adapter.finalizeChatGeneration(actor, { admission, snapshot: { ...snapshot, ...conditions } });
    expect(adapter.capabilities.delegationTerminalHistory).toBe("v1");
    await expect(finalize({ expectedWorkspaceRevision: "05" })).rejects.toMatchObject({ code: "VALIDATION_ERROR" });
    await expect(finalize({ expectedWorkspaceRevision: "5" })).rejects.toMatchObject({
      code: "ERR_DELEGATION_HISTORY_REVISION", retryable: true,
    });
    await expect(finalize({ onlyIfThreadUnavailable: true })).rejects.toMatchObject({ retryable: true });
    const revision = String(fixture.tables.server_version_counter[0]!.value);
    expect(await finalize({ expectedWorkspaceRevision: revision })).toMatchObject({ status: "committed", replayed: false });
    expect(await finalize({ onlyIfThreadUnavailable: true, expectedWorkspaceRevision: "5" }))
      .toMatchObject({ status: "committed", replayed: true });
    await expect(finalize({ content: "different" })).rejects.toMatchObject({ code: "CONFLICT" });
    fixture.tables.workspace_members[0]!.role = "viewer";
    const other = { ...actor, userId: "user-2" };
    fixture.tables.workspace_members.push({ _id: "member-2", workspace_id: "ws-1", user_id: other.userId, role: "viewer" });
    await expect(adapter.hasSettledChatGeneration(actor, admission)).resolves.toBe(true);
    await expect(adapter.hasSettledChatGeneration(other, admission)).resolves.toBe(false);
    fixture.tables.workspace_members.shift();
    await expect(adapter.hasSettledChatGeneration(actor, admission)).rejects.toMatchObject({ code: "FORBIDDEN" });
  });

  // Retention must authorize the live generation, refuse deleted/corrupt chunks,
  // and replay without allocating versions; synced references must stay readable.
  it("retains ordinary tool results through the real adapter, template and second-client pull", async () => {
    const fixture = createFixture("editor");
    fixture.tables.messages[0]!.data = { generation_id: "generation-1" };
    const route = async (reference: any, args: any) => {
      const [, name] = getFunctionName(reference).split(":");
      return await (syncFunctions[name!] as RegisteredFunction)._handler(fixture.ctx, structuredClone(args));
    };
    localTransport.query.mockImplementation(route);
    localTransport.mutation.mockImplementation(route);
    const adapter = new ConvexSyncGatewayAdapter();
    const admission = { version: 1 as const, kind: "continuation" as const, admissionId: "admission", generationId: "generation-1", expectedAssistant: { clock: 1 },
      workspaceId: "ws-1", threadId: "thread-a", messageId: "message-1",
      assistantMessage: { id: "message-1", index: 1, order_key: "b", deleted: false, created_at: 1, updated_at: 1, clock: 2, pending: true, thread_id: "thread-a", role: "assistant" as const, data: { generation_id: "generation-1" } } };
    const actor = { userId: "user-1", workspaceId: "ws-1" };
    await adapter.admitChatGeneration(actor, admission);
    const content = "read content ".repeat(1800);
    const prepared = await prepareToolResultStorage(content, { threadId: admission.threadId, parentAssistantId: admission.messageId, callId: "read" });
    expect(prepared.rows).toHaveLength(1);
    const input = { admission, callId: "read", reference: prepared.result, rows: prepared.rows };
    await adapter.retainChatToolResult!(actor, input);
    const version = fixture.tables.server_version_counter[0]!.value;
    await adapter.retainChatToolResult!(actor, structuredClone(input));
    expect(fixture.tables.server_version_counter[0]!.value).toBe(version);
    expect(await adapter.readChatToolResult!(actor, { admission, callId: "read", reference: prepared.result })).toBe(content);
    const pulled = await (syncFunctions.pullChecked as RegisteredFunction)._handler(fixture.ctx, { workspace_id: "ws-1", cursor: 5, limit: 100 });
    const chunks = new Map(pulled.changes.filter((change: any) => change.tableName === "kv").map((change: any) => {
      expect(ChangeStampSchema.safeParse(change.stamp).success).toBe(true);
      return [change.pk, change.payload];
    }));
    expect(await readToolResultStorage(prepared.result, async id => chunks.get(id) as any)).toBe(content);
    fixture.tables.kv[0]!.deleted = true;
    await expect(adapter.retainChatToolResult!(actor, input)).rejects.toThrow();
    await expect(adapter.readChatToolResult!(actor, { admission, callId: "read", reference: prepared.result })).rejects.toMatchObject({ code: "TOOL_RESULT_UNAVAILABLE" });
    fixture.tables.kv[0]!.deleted = false;
    fixture.tables.messages[0]!.data.generation_id = "replacement";
    await expect(adapter.retainChatToolResult!(actor, input)).rejects.toThrow();
    fixture.tables.workspace_members.length = 0;
    await expect(adapter.readChatToolResult!(actor, { admission, callId: "read", reference: prepared.result })).rejects.toThrow();
  });

  it.each(["complete", "error", "aborted"] as const)("reconciles %s provider usage through the immutable host and actual gateway/finalizer/second-client pull", async (status) => {
    const fixture = createFixture("editor");
    fixture.tables.messages[0]!.data = { generation_id: "generation-1", custom: "keep", compaction: { marker: "keep" } };
    const route = async (reference: any, args: any) => {
      const [namespace, name] = getFunctionName(reference).split(":");
      const module = namespace === "backgroundJobs" ? backgroundJobFunctions : syncFunctions;
      // Model the JSON transport boundary, preserving no shared object identity.
      const result = await (module[name!] as RegisteredFunction)._handler(fixture.ctx, JSON.parse(JSON.stringify(args)));
      return result === undefined ? undefined : JSON.parse(JSON.stringify(result));
    };
    localTransport.query.mockImplementation(route);
    localTransport.mutation.mockImplementation(route);
    const adapter = new ConvexSyncGatewayAdapter();
    localTransport.adapter = adapter;
    registerSyncGatewayAdapter({ id: 'convex', create: () => adapter });
    const admission = {
      version: 1 as const, kind: "new-turn" as const, admissionId: "admission-1", generationId: "generation-1",
      workspaceId: "ws-1", threadId: "thread-a", messageId: "message-1",
      thread: { id: "thread-a", status: "active", pinned: false, forked: false, deleted: false, created_at: 1, updated_at: 1, clock: 1 },
      assistantMessage: { id: "message-1", thread_id: "thread-a", role: "assistant", index: 1, order_key: "b", deleted: false, created_at: 1, updated_at: 1, clock: 1,
        data: { generation_id: "generation-1" } },
      userMessage: { id: "user-message", thread_id: "thread-a", role: "user", index: 0, order_key: "a", deleted: false, created_at: 1, updated_at: 1, clock: 1 },
    };
    const jobId = await convexJobProvider.createJob({
      userId: "user-1", threadId: "thread-a", messageId: "message-1", model: "test-model",
      generationId: "generation-1", syncProviderId: "convex", historyPhase: "ready",
      execution: { version: 1, body: {}, workspaceId: "ws-1", referer: "", apiKeyCiphertext: "fixture-only", history: admission },
    });
    for (const usage of [measuredUsage(150, 1), measuredUsage(), measuredUsage()]) {
      await convexJobProvider.updateJob(jobId, { usage });
    }
    expect((await convexJobProvider.getJob(jobId, "user-1"))?.usage).toEqual(measuredUsage());
    await convexJobProvider.saveTerminalSnapshot!(jobId, {
      status, content: "final text", reasoning: "reason", usage: measuredUsage(), completedAt: 2000,
    });
    const pending = (await convexJobProvider.getPendingHistoryJobs!(10))[0]!;
    expect(await reconcileBackgroundJobHistory(convexJobProvider, pending)).toBe("committed");
    const job = (await convexJobProvider.getJob(jobId, "user-1"))!;
    expect(job).toMatchObject({ usage: measuredUsage(), historyPhase: "committed" });
    expect(await reconcileBackgroundJobHistory(convexJobProvider, job)).toBe("unchanged");
    fixture.tables.auth_accounts.push({ _id: "account-2", provider: "clerk", provider_user_id: "subject-2", user_id: "user-2" });
    fixture.tables.workspace_members.push({ _id: "member-2", workspace_id: "ws-1", user_id: "user-2", role: "viewer" });
    fixture.ctx.auth.getUserIdentity = async () => ({ subject: "subject-2", issuer: "https://clerk.example.test" });
    const pulled = await adapter.pull({ context: {}, node: { req: { headers: {} } } } as any,
      { scope: { workspaceId: "ws-1" }, cursor: 5, limit: 10 });
    expect(pulled.changes[0]?.payload).toMatchObject({ data: {
      usage: measuredUsage(), content: "final text", custom: "keep", compaction: { marker: "keep" }, generation_id: "generation-1",
    } });
    expect(fixture.tables.change_log).toHaveLength(1);
    expect(await convexJobProvider.getPendingHistoryJobs!(10)).toEqual([]);
    fixture.tables.workspace_members = fixture.tables.workspace_members.filter((row) => row.user_id !== "user-2");
    await expect(adapter.pull({ context: {}, node: { req: { headers: {} } } } as any,
      { scope: { workspaceId: "ws-1" }, cursor: 5, limit: 10 })).rejects.toThrow("Forbidden");
  });

  it("registers optional measurement arguments and a legacy-compatible structured stored field", () => {
    for (const name of ["update", "saveTerminalSnapshot"]) {
      const fn = backgroundJobFunctions[name] as RegisteredFunction;
      expect(fn.isInternal).toBe(true);
      // The input is deliberately permissive so malformed usage can be ignored.
      expect(JSON.parse(fn.exportArgs()).value.usage).toEqual({ fieldType: { type: "any" }, optional: true });
    }
    const field = (templateSchema.tables.background_jobs as any).export().documentType.value.usage;
    expect(field?.optional).toBe(true);
    expect(field?.fieldType.type).toBe("object");
    expect(Object.keys(field?.fieldType.value ?? {}).sort()).toEqual([...Object.keys(measuredUsage()), "cost", "cached_tokens", "reasoning_tokens", "totals"].sort());
    for (const [key, value] of Object.entries(measuredUsage())) {
      expect(field.fieldType.value[key]).toEqual({ fieldType: { type: typeof value === "number" ? "number" : "string" }, optional: false });
    }
  });

  it("matches the host normalizer for valid, missing, malformed and extra-field measurements", async () => {
    const helper = await import(/* @vite-ignore */ new URL("../../../templates/convex/requestUsage.ts", import.meta.url).href);
    for (const value of [undefined, null, {}, [], measuredUsage(), { ...measuredUsage(), extra: "discard" },
      { ...measuredUsage(), cost: 0.25, cached_tokens: 12, reasoning_tokens: 8,
        totals: { requests: 2, prompt_tokens: 400, completion_tokens: 50, cost: 0.5, cached_tokens: 20, reasoning_tokens: 10 } },
      { ...measuredUsage(), cost: -1, cached_tokens: 1.5, reasoning_tokens: Infinity, totals: { requests: -1 } },
      { ...measuredUsage(), totals: { requests: 2, prompt_tokens: 400, completion_tokens: 50, cost: -1, cached_tokens: -1, reasoning_tokens: NaN } },
      ...["prompt_tokens", "completion_tokens", "iteration", "measured_at", "prefix_message_count", "input_estimate_tokens"]
        .flatMap((key) => [-1, NaN, Infinity, 1.5, Number.MAX_SAFE_INTEGER + 1, "4", undefined]
          .map((invalid) => ({ ...measuredUsage(), [key]: invalid }))),
      ...["model", "request_id", "prefix_hash", "configuration_hash"]
        .flatMap((key) => ["", 4, undefined].map((invalid) => ({ ...measuredUsage(), [key]: invalid }))),
      { ...measuredUsage(), prompt_tokens: 0, completion_tokens: 0 },
    ]) expect(helper.readRequestUsage(value)).toEqual(readRequestUsage(value));
  });

  it.each(["complete", "error", "aborted"])("retains request 400 rather than 150 + 400 through %s and reconnect reads", async (status) => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    for (const usage of [measuredUsage(150, 1), measuredUsage(), measuredUsage()]) {
      await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, usage });
    }
    expect(fixture.tables.background_jobs![0]!.usage).toEqual(measuredUsage());
    await (backgroundJobFunctions.saveTerminalSnapshot as RegisteredFunction)._handler(fixture.ctx, {
      job_id: jobId, status, content: "final", reasoning: "reason", usage: measuredUsage(), completed_at: 2000,
      error: status === "error" ? "upstream failure" : undefined,
    });
    // Serialize the fixture's durable rows before a fresh production read.
    fixture.tables.background_jobs = JSON.parse(JSON.stringify(fixture.tables.background_jobs));
    const job = await (backgroundJobFunctions.get as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, user_id: "user-1" });
    expect(job).toMatchObject({ status, usage: measuredUsage(), reasoning: "reason" });
    expect(job.generation_id ?? job.generationId).toBe("generation-1");
    const pending = await (backgroundJobFunctions.listPendingHistory as RegisteredFunction)._handler(fixture.ctx, { limit: 10 });
    expect(pending[0].usage).toEqual(measuredUsage());
    expect(await (backgroundJobFunctions.get as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, user_id: "other-user" })).toBeNull();
    expect(await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, usage: measuredUsage(150, 1) })).toBe(false);
    expect(fixture.tables.background_jobs![0]!.usage).toEqual(measuredUsage());
  });

  it("ignores missing/malformed usage, preserves existing measurements, and never manufactures zero", async () => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    for (const usage of [undefined, { prompt_tokens: 0 }, { ...measuredUsage(), prompt_tokens: -1 }]) {
      expect(await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, usage, content_chunk: "ok" })).toBe(true);
    }
    expect(fixture.tables.background_jobs![0]!.usage).toBeUndefined();
    await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, usage: measuredUsage() });
    await (backgroundJobFunctions.saveTerminalSnapshot as RegisteredFunction)._handler(fixture.ctx, {
      job_id: jobId, status: "complete", content: "valid", reasoning: "", usage: { prompt_tokens: -1 }, completed_at: 2000,
    });
    expect(fixture.tables.background_jobs![0]!).toMatchObject({ content: "valid", usage: measuredUsage() });
  });

  it.each(["claim", "claimNext"])("%s restores checkpoint usage and fences stale workers", async (claimName) => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    const claim = (backgroundJobFunctions[claimName] as RegisteredFunction)._handler;
    const first = await claim(fixture.ctx, { job_id: jobId, lease_owner: "old", lease_ms: 60_000 });
    expect(first.attempts).toBe(1);
    const checkpoint = { ...fixture.tables.background_jobs![0]!.execution, normalizedToolState: { requestUsage: measuredUsage(150, 1) } };
    expect(await (backgroundJobFunctions.updateExecution as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, lease_owner: "old", execution: checkpoint })).toBe(true);
    await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, lease_owner: "old", content_chunk: "discard", usage: measuredUsage() });
    fixture.tables.background_jobs![0]!.lease_expires_at = 0;
    const recovered = await claim(fixture.ctx, { job_id: jobId, lease_owner: "new", lease_ms: 60_000 });
    expect(recovered).toMatchObject({ attempts: 2, content: "base", reasoning: "base reason", usage: measuredUsage(150, 1) });
    expect(fixture.tables.background_jobs![0]!.usage).toEqual(measuredUsage(150, 1));
    expect(await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, lease_owner: "old", usage: measuredUsage() })).toBe(false);
    expect(await (backgroundJobFunctions.saveTerminalSnapshot as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, lease_owner: "old", status: "complete", content: "stale", reasoning: "", usage: measuredUsage(), completed_at: 2000 })).toBe(false);
    // A later attempt without a measured checkpoint must remove obsolete usage.
    fixture.tables.background_jobs![0]!.execution.normalizedToolState = {};
    fixture.tables.background_jobs![0]!.lease_expires_at = 0;
    expect((await claim(fixture.ctx, { job_id: jobId, lease_owner: "third", lease_ms: 60_000 })).usage).toBeUndefined();
    expect(fixture.tables.background_jobs![0]!.usage).toBeUndefined();
  });

  it.each(["abort", "fail"])("%s preserves an already measured iteration", async (name) => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, usage: measuredUsage() });
    await (backgroundJobFunctions[name] as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, user_id: "user-1", error: "upstream" });
    expect((await (backgroundJobFunctions.get as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, user_id: "user-1" })).usage).toEqual(measuredUsage());
  });

  it.each(["update", "saveTerminalSnapshot", "updateExecution"])("%s rejects unowned, superseded and expired lease writes", async (name) => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    await (backgroundJobFunctions.claim as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, lease_owner: "owner", lease_ms: 60_000 });
    const write = (backgroundJobFunctions[name] as RegisteredFunction)._handler;
    const input = { job_id: jobId, usage: measuredUsage(), content_chunk: "stale", execution: { changed: true },
      status: "complete", content: "stale", reasoning: "", completed_at: 2000 };
    for (const lease_owner of [undefined, "other"]) {
      const before = JSON.stringify(fixture.tables.background_jobs);
      expect(await write(fixture.ctx, { ...input, lease_owner })).toBe(false);
      expect(JSON.stringify(fixture.tables.background_jobs)).toBe(before);
    }
    fixture.tables.background_jobs![0]!.lease_expires_at = 0;
    const before = JSON.stringify(fixture.tables.background_jobs);
    expect(await write(fixture.ctx, { ...input, lease_owner: "owner" })).toBe(false);
    expect(JSON.stringify(fixture.tables.background_jobs)).toBe(before);
  });

  it.each(["update", "saveTerminalSnapshot", "complete", "fail"])("%s rejects an old worker after a client-tool result releases its lease", async (name) => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    await (backgroundJobFunctions.claim as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, lease_owner: "old", lease_ms: 60_000 });
    const execution = fixture.tables.background_jobs![0]!.execution;
    await (backgroundJobFunctions.updateExecution as RegisteredFunction)._handler(fixture.ctx, {
      job_id: jobId, lease_owner: "old", execution: { ...execution, clientToolCall: { callId: "call-1" } },
    });
    await (backgroundJobFunctions.claimClientTool as RegisteredFunction)._handler(fixture.ctx, {
      job_id: jobId, user_id: "user-1", call_id: "call-1", claim_token: "claim", claim_expires_at: Date.now() + 60_000,
    });
    expect(await (backgroundJobFunctions.settleClientTool as RegisteredFunction)._handler(fixture.ctx, {
      job_id: jobId, user_id: "user-1", call_id: "call-1", claim_token: "claim", execution, tool_calls: [],
    })).toBe(true);
    expect(fixture.tables.background_jobs![0]!.lease_owner).toBeUndefined();
    const before = JSON.stringify(fixture.tables.background_jobs);
    expect(await (backgroundJobFunctions[name] as RegisteredFunction)._handler(fixture.ctx, {
      job_id: jobId, lease_owner: "old", content_chunk: "stale", usage: measuredUsage(),
      status: "complete", content: "stale", reasoning: "", completed_at: 2000, error: "stale",
    })).toBe(false);
    expect(JSON.stringify(fixture.tables.background_jobs)).toBe(before);
  });

  it("still permits legitimate unleased workflow progress and completion", async () => {
    const fixture = createFixture("editor");
    const { jobId } = await (backgroundJobFunctions.create as RegisteredFunction)._handler(fixture.ctx, {
      user_id: "user-1", thread_id: "thread-a", message_id: "workflow-1", model: "workflow", kind: "workflow",
      max_concurrent_jobs: 20, max_concurrent_jobs_per_user: 5,
    });
    expect(await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, content_chunk: "workflow output" })).toBe(true);
    expect(await (backgroundJobFunctions.complete as RegisteredFunction)._handler(fixture.ctx,
      { job_id: jobId, content: "workflow output" })).toBe(true);
    expect(fixture.tables.background_jobs![0]!).toMatchObject({ status: "complete", content: "workflow output" });
  });

  it("preserves usage in authorized client-tool claims without exposing it to another user", async () => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    await (backgroundJobFunctions.update as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, usage: measuredUsage() });
    fixture.tables.background_jobs![0]!.execution.clientToolCall = { callId: "call-1" };
    const claim = (backgroundJobFunctions.claimClientTool as RegisteredFunction)._handler;
    const input = { job_id: jobId, call_id: "call-1", claim_token: "claim-1", claim_expires_at: Date.now() + 60_000 };
    expect(await claim(fixture.ctx, { ...input, user_id: "other" })).toBeNull();
    expect(await claim(fixture.ctx, { ...input, user_id: "user-1" })).toMatchObject({ usage: measuredUsage() });
  });

  it("keeps a never-measured terminal job and canonical message unmeasured", async () => {
    const fixture = createFixture("editor");
    const jobId = await createUsageJob(fixture);
    await (backgroundJobFunctions.saveTerminalSnapshot as RegisteredFunction)._handler(fixture.ctx, {
      job_id: jobId, status: "complete", content: "valid", reasoning: "", usage: { prompt_tokens: -1 }, completed_at: 2000,
    });
    expect((await (backgroundJobFunctions.get as RegisteredFunction)._handler(fixture.ctx, { job_id: jobId, user_id: "user-1" })).usage).toBeUndefined();
    fixture.tables.messages[0]!.data = { generation_id: "generation-1", custom: "keep" };
    const input = finalizationInput({ prompt_tokens: -1 });
    expect(await (syncFunctions.finalizeChatGeneration as RegisteredFunction)._handler(fixture.ctx, input)).toMatchObject({ status: "committed" });
    expect(fixture.tables.messages[0]!.data.usage).toBeUndefined();
    expect(fixture.tables.messages[0]!.data.content).toBe("final text");
  });

  it.each(["complete", "error", "aborted"])("finalizes %s usage into canonical data and authorized pull without losing metadata", async (status) => {
    const fixture = createFixture("editor");
    fixture.tables.messages[0]!.data = { generation_id: "generation-1", compaction: { marker: "keep" }, custom: "keep", usage: measuredUsage(150, 1) };
    const input = finalizationInput();
    input.snapshot.status = status;
    const finalize = (syncFunctions.finalizeChatGeneration as RegisteredFunction)._handler;
    expect(await finalize(fixture.ctx, input)).toMatchObject({ status: "committed", replayed: false });
    expect(fixture.tables.messages[0]!.data).toMatchObject({ usage: measuredUsage(), compaction: { marker: "keep" }, custom: "keep", generation_id: "generation-1", content: "final text" });
    const pulled = await (syncFunctions.pullChecked as RegisteredFunction)._handler(fixture.ctx, { workspace_id: "ws-1", cursor: 5, limit: 10 });
    expect(pulled.changes[0].payload.data.usage).toEqual(measuredUsage());
    expect(await finalize(fixture.ctx, input)).toMatchObject({ status: "committed", replayed: true });
    expect(fixture.tables.change_log).toHaveLength(1);
    await expect(finalize(fixture.ctx, { ...input, fingerprint: "conflicting" })).rejects.toMatchObject({ data: { code: "CONFLICT" } });
  });

  it.each([undefined, { prompt_tokens: -1 }])("does not let absent or malformed terminal usage erase canonical metadata", async (usage) => {
    const fixture = createFixture("editor");
    fixture.tables.messages[0]!.data = { generation_id: "generation-1", usage: measuredUsage(150, 1), custom: "keep" };
    const input = finalizationInput(); input.snapshot.usage = usage;
    expect(await (syncFunctions.finalizeChatGeneration as RegisteredFunction)._handler(fixture.ctx, input)).toMatchObject({ status: "committed" });
    expect(fixture.tables.messages[0]!.data).toMatchObject({ usage: measuredUsage(150, 1), custom: "keep", content: "final text" });
  });

  it.each(["generation", "clock", "deleted", "workspace", "actor", "viewer"])("preserves the %s finalization fence", async (fence) => {
    const fixture = createFixture(fence === "viewer" ? "viewer" : "editor");
    fixture.tables.messages[0]!.data = { generation_id: fence === "generation" ? "newer" : "generation-1", usage: measuredUsage(150, 1) };
    if (fence === "clock") fixture.tables.messages[0]!.clock = 2;
    if (fence === "deleted") fixture.tables.messages[0]!.deleted = true;
    const input = finalizationInput();
    if (fence === "workspace") input.workspace_id = "other-workspace";
    if (fence === "actor") input.actor_user_id = "other-user";
    const result = (syncFunctions.finalizeChatGeneration as RegisteredFunction)._handler(fixture.ctx, input);
    if (["workspace", "actor", "viewer"].includes(fence)) await expect(result).rejects.toThrow("Forbidden");
    else expect(await result).toMatchObject({ status: "superseded" });
    expect(fixture.tables.messages[0]!.data.usage).toEqual(measuredUsage(150, 1));
    expect(fixture.tables.change_log).toHaveLength(0);
  });
});

describe("Convex canonical history scaffold contract", () => {
  // The deployed scaffold owns legacy membership resolution; transport tests alone
  // cannot detect guessing an owner or admitting another workspace's association.
  // Browser membership normalization trims IDs and normalizes chat kinds. Raw
  // comparisons could admit server execution while the browser sees a project.
  it.each(['thread-a', ' thread-a ', { id: ' thread-a ' }, { id: ' thread-a ', kind: ' CHAT ' }])(
    'resolves legacy project ownership and refuses ambiguous associations for %j', async (entry) => {
    const fixture = createFixture('editor');
    const read = (syncFunctions.readChatHistory as RegisteredFunction)._handler;
    const id = fixture.tables.threads[0].id;
    const args = {workspace_id:'ws-1',actor_user_id:'user-1',query:{kind:'thread',thread_id:id}};
    fixture.tables.projects = [
      {_id:'foreign',workspace_id:'ws-other',id:'foreign',data:[{kind:'chat',id}]},
      {_id:'extension',workspace_id:'ws-1',id:'extension',data:[null, {id,kind:'doc'}, {id,kind:'file'}, {id,kind:'vendor:chat'}, {id,kind:null}, {id:42}]},
    ];
    expect(await read(fixture.ctx,args)).toMatchObject({project_ownership:'resolved',thread:{project_id:null}});
    fixture.tables.projects.push({_id:'one',workspace_id:'ws-1',id:'one',data:[entry]});
    expect(await read(fixture.ctx,args)).toMatchObject({project_ownership:'resolved',thread:{project_id:'one'}});
    fixture.tables.projects.push({_id:'two',workspace_id:'ws-1',id:'two',data:JSON.stringify([{id}])});
    expect(await read(fixture.ctx,args)).toMatchObject({project_ownership:'conflict'});
    fixture.tables.threads[0].project_id = 'chosen';
    fixture.tables.projects.push({_id:'chosen',workspace_id:'ws-1',id:'chosen',data:[]});
    expect(await read(fixture.ctx,args)).toMatchObject({project_ownership:'resolved',thread:{project_id:'chosen'}});
    fixture.tables.workspace_members = [];
    await expect(read(fixture.ctx,args)).rejects.toThrow('Forbidden');
  });
  // An explicit owner may be deleted, missing after sync, or exist only in a
  // foreign workspace. Each releases the chat, without reviving a legacy folder.
  // The materialized read owns this contract; transport mocks cannot resolve it.
  it.each(['deleted', 'missing', 'foreign'] as const)('releases a %s explicit project owner in the authorized snapshot', async (state) => {
    const fixture = createFixture('editor');
    const thread = fixture.tables.threads[0]!;
    thread.project_id = 'stale-owner';
    fixture.tables.projects = [{ _id: 'legacy', workspace_id: 'ws-1', id: 'legacy-owner', data: [thread.id] }];
    if (state !== 'missing') fixture.tables.projects.push({ _id: 'stale', workspace_id: state === 'foreign' ? 'ws-other' : 'ws-1',
      id: 'stale-owner', deleted: state === 'deleted', data: [] });
    const result = await (syncFunctions.readChatHistory as RegisteredFunction)._handler(fixture.ctx,
      { workspace_id: 'ws-1', actor_user_id: 'user-1', query: { kind: 'thread', thread_id: thread.id } });
    expect(result).toMatchObject({ status: 'ok', project_ownership: 'resolved', thread: { id: thread.id, project_id: null } });
    expect(thread.project_id).toBe('stale-owner');
  });
  it("uses the selected built gateway and host scope service across partial delivery, missing capability and membership revocation", async () => {
    const fixture = createFixture('editor');
    const read = (syncFunctions.readChatHistory as RegisteredFunction)._handler;
    localTransport.query.mockImplementation(async (reference, args) => {
      expect(getFunctionName(reference)).toBe('sync:readChatHistory');
      const result = await read(fixture.ctx, JSON.parse(JSON.stringify(args)));
      return JSON.parse(JSON.stringify(result));
    });
    const parent = { ...fixture.tables.threads[0], _id: 'root-doc', id: 'root', clock: 1 };
    const child = { ...fixture.tables.threads[0]!, parent_thread_id: 'root', root_thread_id: 'root',
      branch_mode: 'compacted', anchor_message_id: 'root-message', summary_message_id: 'history-summary', fork_reason: 'compaction' };
    fixture.tables.threads = [parent, child];
    const original = { ...fixture.tables.messages[0]!, id: 'root-message', thread_id: 'root', role: 'user', index: 0,
      pending: false, data: { content: 'Authorized original decision' } };
    const summary = { ...original, _id: 'summary-doc', id: 'history-summary', thread_id: 'thread-a', role: 'system',
      data: { kind: 'compaction', content: 'Saved usable summary', compaction: { version: 1, compaction_id: 'operation',
        source_thread_id: 'root', anchor_message_id: 'root-message', anchor_index: 0, generated_at: 1, model: 'test-model',
        message_count: 1, prior_message_count: 0, summary_markdown: 'Saved usable summary', landmarks: [],
        history_scope: { version: 1, segments: [{ thread_id: 'root', messages: [{ message_id: 'root-message', clock: 1 }] }] } } } };
    fixture.tables.messages = [original];
    fixture.tables.chat_history_revisions = [];
    const adapter = new ConvexSyncGatewayAdapter(); registerSyncGatewayAdapter({ id: 'convex', create: () => adapter });
    const configuration = vi.fn(() => ({ public: { sync: { provider: 'not-installed' } } }));
    vi.stubGlobal('useRuntimeConfig', configuration);
    expect(getActiveSyncGatewayAdapter()).toBeNull();
    configuration.mockReturnValue({ public: { sync: { provider: 'convex' } } });
    expect(getActiveSyncGatewayAdapter()).toBe(adapter);
    registerAuthWorkspaceStore({ id: 'convex', create: () => ({ listUserWorkspaces: async (subject: string) =>
      fixture.tables.workspace_members.filter((row) => row.user_id === subject).map((row) => ({ id: row.workspace_id, name: 'Workspace', role: row.role })) }) as unknown as AuthWorkspaceStore });
    const context = () => canonicalHistoryContext({ subject: 'user-1', workspaceId: 'ws-1', threadId: 'thread-a',
      syncProviderId: 'convex', signal: new AbortController().signal });
    const service = createHistoryRetrievalService();
    expect(await service.inspect(context())).toMatchObject({ status: 'scope_incomplete' });
    fixture.tables.messages.push(summary);
    expect(await service.inspect(context())).toEqual({ status: 'ok' });
    expect(await service.getMessage(context(), { message_id: 'root-message' })).toMatchObject({ status: 'ok',
      message: { text: 'Authorized original decision', reference_only: true, index: 0 } });
    expect(await service.getMessage(context(), { message_id: 'sibling-private' })).toMatchObject({ status: 'out_of_scope' });
    const reads = localTransport.query.mock.calls.length;
    expect(() => canonicalHistoryContext({ ...context(), syncProviderId: 'not-installed' })).toThrow('unavailable');
    registerSyncGatewayAdapter({ id: 'legacy-host', create: () => ({ capabilities: {} }) as any });
    expect(() => canonicalHistoryContext({ ...context(), syncProviderId: 'legacy-host' })).toThrow('unavailable');
    expect(localTransport.query.mock.calls.length).toBe(reads);
    fixture.tables.workspace_members = [];
    expect(await service.getMessage(context(), { message_id: 'root-message' })).toMatchObject({ status: 'scope_incomplete' });
    expect(localTransport.query.mock.calls.length).toBe(reads);
    fixture.tables.workspace_members = [{ _id: 'member', workspace_id: 'ws-1', user_id: 'user-1', role: 'editor' }];
    fixture.tables.messages = [original];
    expect(await service.getMessage(context(), { message_id: 'root-message' })).toMatchObject({ status: 'scope_incomplete' });
  });
  // This owner executes generated handler policy with the existing storage
  // fixture. Deployed validators/transaction isolation remain separate gates.
  it("uses current membership and workspace-bound keysets without retained logs", async () => {
    const fixture = createFixture();
    const read = (syncFunctions.readChatHistory as RegisteredFunction)._handler;
    const { encodeChatSeek } = await import('../../../templates/convex/historySeek');
    fixture.tables.chat_history_revisions = [{ _id: 'revision', workspace_id: 'ws-1', thread_id: 'thread-1', value: 9 }];
    fixture.tables.messages = Array.from({ length: 140 }, (_, index) => ({ _id: `stored-${index}`, workspace_id: 'ws-1',
      id: `message-${String(index).padStart(3, '0')}`, thread_id: 'thread-1', index: Math.floor(index / 2),
      order_key: index % 2 ? 'ordered' : '', clock: 1, deleted: false, data: { content: `evidence ${index}` } }));
    fixture.tables.messages.push({ _id: 'foreign', workspace_id: 'ws-other', id: 'foreign-evidence', thread_id: 'thread-1', index: 0, order_key: '', data: { content: 'private' } });
    const args = { workspace_id: 'ws-1', actor_user_id: 'user-1' };
    const first = await read(fixture.ctx, { ...args, query: { kind: 'thread_page', thread_id: 'thread-1', limit: 100,
      cursor: encodeChatSeek({ thread_id: 'thread-1', backward: false }) } });
    const second = await read(fixture.ctx, { ...args, query: { kind: 'thread_page', thread_id: 'thread-1', limit: 100, cursor: first.next_cursor } });
    expect([...first.messages, ...second.messages].map((row: Row) => row.id)).toEqual(fixture.tables.messages.slice(0, 140).map((row) => row.id));
    const previous = await read(fixture.ctx, { ...args, query: { kind: 'thread_page', thread_id: 'thread-1', limit: 2,
      cursor: encodeChatSeek({ thread_id: 'thread-1', backward: true, key: [1, '', 'message-002'] }) } });
    expect(previous.messages.map((row: Row) => row.id)).toEqual(['message-001', 'message-000']);
    const foreign = await read(fixture.ctx, { ...args, query: { kind: 'messages', message_ids: ['foreign-evidence', 'unknown'] } });
    expect(foreign.messages).toEqual([]);
    const revision = await read(fixture.ctx, { ...args, query: { kind: 'thread', thread_id: 'thread-1' } });
    expect(revision.revision).toBe('9');
    await expect(read(fixture.ctx, { ...args, query: { kind: 'thread_page', thread_id: 'thread-1', limit: 101 } })).rejects.toThrow('bounded');
    await expect(read(fixture.ctx, { ...args, actor_user_id: 'forged', query: { kind: 'messages', message_ids: ['message-000'] } })).rejects.toThrow('Forbidden');
    fixture.tables.workspace_members = [];
    await expect(read(fixture.ctx, { ...args, query: { kind: 'messages', message_ids: ['message-000'] } })).rejects.toThrow('Forbidden');
    expect(fixture.takeCounts.every((count) => count <= 100)).toBe(true);
  });
});

describe("Convex materialized snapshot contract", () => {
  it.each([
    { table: 'posts', canonical: { post_type: 'doc', meta: { 'or3.workspace-item': { version: 1, trashed_at: 1 } } }, omitted: { post_type: 'doc', meta: {} } },
    { table: 'posts', canonical: { post_type: 'or3:file', file_hashes: '["shared-hash"]' }, omitted: { post_type: 'doc' } },
    { table: 'projects', canonical: { name: 'Project', data: [{ kind: 'file', id: 'catalog' }] }, omitted: { name: 'Project', data: [] } },
  ])('rejects canonical workspace-item omission in $table before mutation', async ({ table, canonical, omitted }) => {
    const fixture = createFixture('editor');
    fixture.tables[table] = [{ _id: 'item-row', workspace_id: 'ws-1', id: 'workspace-item', deleted: false,
      clock: 1, hlc: '1:0:dev', op_id: uuidOp('canonical'), server_version: 1, ...canonical }];
    const before = JSON.stringify(fixture.tables[table]);
    const push = (syncFunctions.push as RegisteredFunction)._handler;
    await expect(push(fixture.ctx, { workspace_id: 'ws-1', ops: [{ op_id: uuidOp('old-writer'),
      table_name: table, pk: 'workspace-item', operation: 'put', payload: { id: 'workspace-item', ...omitted },
      clock: 2, hlc: '2:0:dev', device_id: 'dev' }] })).rejects.toThrow('OR3_WORKSPACE_ITEM_UPDATE_REQUIRED');
    expect(JSON.stringify(fixture.tables[table])).toBe(before);
    expect(fixture.tables.change_log).toHaveLength(0);
  });

  it("fresh-device snapshot remains complete after verified retention deletes old history", async () => {
    const fixture = createFixture();
    fixture.tables.device_cursors.push({
      _id: "cursor-1", workspace_id: "ws-1", device_id: "device-1",
      last_seen_version: 5,
    });
    fixture.tables.change_log.push({
      _id: "log-1", workspace_id: "ws-1", server_version: 1,
      table_name: "messages", pk: "message-1", op: "put",
      clock: 1, hlc: "1:0:dev", device_id: "dev", op_id: "op-1",
      created_at: 1,
    });

    const gc = (syncFunctions.gcChangeLog as RegisteredFunction)._handler;
    await gc(fixture.ctx, {
      workspace_id: "ws-1", retention_seconds: 3600, batch_size: 10,
    });
    expect(fixture.tables.change_log).toEqual([]);

    const snapshot = (syncFunctions.snapshot as RegisteredFunction)._handler;
    const page = await snapshot(fixture.ctx, {
      workspace_id: "ws-1", page_size: 100,
    });
    expect(page.highWatermark).toBe(5);
    expect(page.items).toContainEqual(expect.objectContaining({
      kind: "row", tableName: "messages", pk: "message-1",
    }));
  });

  it("bootstraps unchanged materialized rows after their original change-log entries are pruned", async () => {
    const fixture = createFixture();
    expect(fixture.tables.change_log).toEqual([]);
    const snapshot = (syncFunctions.snapshot as RegisteredFunction)._handler;

    const page = await snapshot(fixture.ctx, {
      workspace_id: "ws-1",
      page_size: 100,
    });

    expect(page.highWatermark).toBe(5);
    expect(page.items).toContainEqual(
      expect.objectContaining({
        kind: "row",
        tableName: "messages",
        pk: "message-1",
        payload: expect.objectContaining({
          id: "message-1",
          data: { text: "hello" },
        }),
        revision: { clock: 1, hlc: "1:0:dev", opId: "op-1" },
      }),
    );
  });

  it("pages canonical live metadata and reference edges without consulting retained logs", async () => {
    const fixture = createFixture();
    const hashes = ["a", "b", "c"].map(
      (letter) => `sha256:${letter.repeat(64)}`,
    );
    fixture.tables.file_meta.push(
      {
        _id: "file-a",
        workspace_id: "ws-1",
        hash: hashes[0],
        deleted: false,
        name: "empty.bin",
        mime_type: "application/octet-stream",
        kind: "file",
        size_bytes: 10,
        storage_id: "storage-a",
        updated_at: 100,
      },
      {
        _id: "file-b",
        workspace_id: "ws-1",
        hash: hashes[1],
        deleted: false,
        size_bytes: 20,
        updated_at: 101,
      },
      {
        _id: "file-deleted",
        workspace_id: "ws-1",
        hash: hashes[2],
        deleted: true,
        size_bytes: 30,
        updated_at: 102,
      },
    );
    fixture.tables.messages[0]!.file_hashes = JSON.stringify(hashes);
    fixture.tables.posts.push({
      _id: "post-edge",
      workspace_id: "ws-1",
      id: "post-1",
      deleted: false,
      file_hashes: JSON.stringify([hashes[0]]),
    });
    // A contradictory retained delete must have no influence on canonical reads.
    fixture.tables.change_log.push({
      _id: "losing-delete",
      workspace_id: "ws-1",
      server_version: 99,
      table_name: "file_meta",
      pk: hashes[0],
      op: "delete",
    });
    const queryCanonicalStorage = (
      syncFunctions.queryCanonicalStorage as RegisteredFunction
    )._handler;

    const metadata: any[] = [];
    let cursor: string | undefined;
    do {
      const page = await queryCanonicalStorage(fixture.ctx, {
        workspace_id: "ws-1",
        kind: "live_metadata",
        page_size: 1,
        cursor,
      });
      expect(page.items.length).toBeLessThanOrEqual(1);
      metadata.push(...page.items);
      cursor = page.nextCursor;
    } while (cursor);
    expect(metadata).toEqual([
      expect.objectContaining({
        kind: "metadata",
        hash: "a".repeat(64),
        sizeBytes: 10,
        mimeType: "application/octet-stream",
        name: "empty.bin",
        fileKind: "file",
      }),
      expect.objectContaining({
        kind: "metadata",
        hash: "b".repeat(64),
        sizeBytes: 20,
      }),
    ]);

    const references: any[] = [];
    cursor = undefined;
    do {
      const page = await queryCanonicalStorage(fixture.ctx, {
        workspace_id: "ws-1",
        kind: "reference_edges",
        page_size: 1,
        cursor,
      });
      expect(page.items.length).toBeLessThanOrEqual(1);
      references.push(...page.items);
      cursor = page.nextCursor;
    } while (cursor);
    expect(
      references.map(
        (edge) => `${edge.sourceTable}:${edge.sourceId}:${edge.hash}`,
      ),
    ).toEqual([
      `messages:message-1:${"a".repeat(64)}`,
      `messages:message-1:${"b".repeat(64)}`,
      `messages:message-1:${"c".repeat(64)}`,
      `posts:post-1:${"a".repeat(64)}`,
    ]);
    expect(fixture.takeCounts.every((count) => count <= 2)).toBe(true);
  });

  it("binds canonical cursors to filters and caps pages", async () => {
    const fixture = createFixture();
    const hash = `sha256:${"a".repeat(64)}`;
    fixture.tables.file_meta.push(
      {
        _id: "file-a",
        workspace_id: "ws-1",
        hash,
        deleted: false,
        size_bytes: 10,
        updated_at: 100,
      },
      {
        _id: "file-b",
        workspace_id: "ws-1",
        hash: `sha256:${"b".repeat(64)}`,
        deleted: false,
        size_bytes: 20,
        updated_at: 101,
      },
    );
    const queryCanonicalStorage = (
      syncFunctions.queryCanonicalStorage as RegisteredFunction
    )._handler;
    const first = await queryCanonicalStorage(fixture.ctx, {
      workspace_id: "ws-1",
      kind: "live_metadata",
      page_size: 1,
      hash,
    });
    expect(first.items).toHaveLength(1);
    const unfilteredFirst = await queryCanonicalStorage(fixture.ctx, {
      workspace_id: "ws-1",
      kind: "live_metadata",
      page_size: 1,
    });
    await expect(
      queryCanonicalStorage(fixture.ctx, {
        workspace_id: "ws-1",
        kind: "live_metadata",
        page_size: 501,
      }),
    ).rejects.toThrow("between 1 and 500");
    await expect(
      queryCanonicalStorage(fixture.ctx, {
        workspace_id: "ws-1",
        kind: "reference_edges",
        page_size: 1,
        cursor: unfilteredFirst.nextCursor,
      }),
    ).rejects.toThrow("Invalid canonical storage cursor");
  });

  it("prevents stale missing-row resurrection and accepts a newer full revision", async () => {
    const fixture = createFixture("editor");
    fixture.tables.tombstones.push({
      _id: "tombstone-dead",
      workspace_id: "ws-1",
      table_name: "messages",
      pk: "message-dead",
      deleted_at: 1005,
      server_deleted_at: 1005,
      clock: 5,
      hlc: "5:0:dev",
      op_id: uuidOp("op-delete"),
      server_version: 5,
      created_at: 1005,
    });
    const push = (syncFunctions.push as RegisteredFunction)._handler;

    const stale = await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [
        {
          op_id: uuidOp("op-before-delete"),
          table_name: "messages",
          operation: "put",
          pk: "message-dead",
          payload: {
            id: "message-dead",
            thread_id: "thread-a",
            role: "user",
            index: 1,
            order_key: "1", created_at: 1, updated_at: 1,
            deleted: false,
          },
          clock: 5,
          hlc: "5:0:dev",
          device_id: "device-a",
        },
      ],
    });
    expect(stale.results[0]).toMatchObject({ success: true, applied: false });
    expect(
      fixture.tables.messages.some((row) => row.id === "message-dead"),
    ).toBe(false);

    const newer = await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [
        {
          op_id: uuidOp("op-z-newer"),
          table_name: "messages",
          operation: "put",
          pk: "message-dead",
          payload: {
            id: "message-dead",
            thread_id: "thread-a",
            role: "user",
            index: 1,
            order_key: "1", created_at: 1, updated_at: 1,
            deleted: false,
          },
          clock: 5,
          hlc: "5:0:dev",
          device_id: "device-a",
        },
      ],
    });
    expect(newer.results[0]).toMatchObject({ success: true, applied: true });
    expect(
      fixture.tables.messages.find((row) => row.id === "message-dead"),
    ).toMatchObject({
      clock: 5,
      hlc: "5:0:dev",
      op_id: uuidOp("op-z-newer"),
    });
  });

  it("does not import client ref_count authority into Convex materialized state", async () => {
    const fixture = createFixture("editor");
    const push = (syncFunctions.push as RegisteredFunction)._handler;
    const hash = `sha256:${"a".repeat(64)}`;

    await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [{
        op_id: uuidOp("op-file-create"),
        table_name: "file_meta",
        operation: "put",
        pk: hash,
        payload: {
          hash,
          name: "file.png",
          mime_type: "image/png",
          kind: "image",
          size_bytes: 10,
          ref_count: 999_999,
          deleted: false,
          created_at: 1, updated_at: 1,
        },
        clock: 1,
        hlc: "1:0:device-a",
        device_id: "device-a",
      }],
    });
    expect(fixture.tables.file_meta.find((row) => row.hash === hash)).toMatchObject({
      ref_count: 0,
    });

    await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [{
        op_id: uuidOp("op-file-update"),
        table_name: "file_meta",
        operation: "put",
        pk: hash,
        payload: { hash, name: "renamed.png", ref_count: -123, mime_type: "image/png", kind: "image", size_bytes: 10, deleted: false, created_at: 1, updated_at: 2 },
        clock: 2,
        hlc: "2:0:device-a",
        device_id: "device-a",
      }],
    });
    expect(fixture.tables.file_meta.find((row) => row.hash === hash)).toMatchObject({
      name: "renamed.png",
      ref_count: 0,
    });
  });

  it("rejects an older delete against newer materialized live state", async () => {
    const fixture = createFixture("editor");
    const push = (syncFunctions.push as RegisteredFunction)._handler;
    const before = { ...fixture.tables.threads.find((row) => row.id === "thread-b")! };

    const result = await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [
        {
          op_id: uuidOp("op-stale-delete"),
          table_name: "threads",
          operation: "delete",
          pk: "thread-b",
          payload: { id: "thread-b", deleted: true, deleted_at: 900 },
          clock: 4,
          hlc: "4:9:device-z",
          device_id: "device-z",
        },
      ],
    });

    expect(result.results[0]).toMatchObject({
      success: true,
      applied: false,
      wasExisting: true,
    });
    expect(fixture.tables.threads.find((row) => row.id === "thread-b")).toEqual(before);
    expect(fixture.tables.tombstones.some(row => row.pk === 'thread-b')).toBe(false);
  });

  it("deduplicates identical same-batch operation IDs before allocating a version", async () => {
    const fixture = createFixture("editor");
    const push = (syncFunctions.push as RegisteredFunction)._handler;
    const op = {
      op_id: uuidOp("op-identical"),
      table_name: "threads",
      operation: "put",
      pk: "thread-identical",
      payload: { id: "thread-identical", title: "one write", status: "active", deleted: false, pinned: false, forked: false, created_at: 1, updated_at: 1 },
      clock: 6,
      hlc: "6:0:device-a",
      device_id: "device-a",
    };

    const result = await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [
        op,
        { ...op, payload: { ...op.payload, title: "one write", id: "thread-identical" } },
      ],
    });

    expect(result.results).toHaveLength(2);
    expect(result.results[0]).toMatchObject({
      success: true,
      serverVersion: 6,
    });
    expect(result.results[1]).toMatchObject({
      success: true,
      serverVersion: 6,
    });
    expect(fixture.tables.server_version_counter[0]!.value).toBe(6);
    expect(
      fixture.tables.change_log.filter((row) => row.op_id === uuidOp("op-identical")),
    ).toHaveLength(1);
  });

  it("rejects conflicting same-batch operation IDs without consuming a version", async () => {
    const fixture = createFixture("editor");
    const push = (syncFunctions.push as RegisteredFunction)._handler;

    const result = await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [
        {
          op_id: uuidOp("op-conflict"),
          table_name: "threads",
          operation: "put",
          pk: "thread-a",
          payload: { id: "thread-a", title: "first" },
          clock: 6,
          hlc: "6:0:device-a",
          device_id: "device-a",
        },
        {
          op_id: uuidOp("op-conflict"),
          table_name: "threads",
          operation: "delete",
          pk: "thread-a",
          clock: 7,
          hlc: "7:0:device-a",
          device_id: "device-a",
        },
      ],
    });

    expect(result.results).toHaveLength(2);
    expect(
      result.results.every(
        (entry: any) => !entry.success && entry.errorCode === "CONFLICT",
      ),
    ).toBe(true);
    expect(fixture.tables.server_version_counter[0]!.value).toBe(5);
    expect(fixture.tables.change_log).toHaveLength(0);
  });

  it("isolates malformed operations and rejects logical key mutation while applying valid siblings", async () => {
    const fixture = createFixture("editor");
    const push = (syncFunctions.push as RegisteredFunction)._handler;

    const result = await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [
        {
          op_id: uuidOp("op-invalid-table"),
          table_name: "not_a_table",
          operation: "put",
          pk: "bad",
          payload: { id: "bad" },
          clock: 6,
          hlc: "6:0:device-a",
          device_id: "device-a",
        },
        {
          op_id: uuidOp("op-key-mutation"),
          table_name: "threads",
          operation: "put",
          pk: "thread-key",
          payload: { id: "different-key", title: "bad" },
          clock: 6,
          hlc: "6:0:device-a",
          device_id: "device-a",
        },
        {
          op_id: uuidOp("op-workspace-mutation"),
          table_name: "threads",
          operation: "put",
          pk: "thread-workspace",
          payload: {
            id: "thread-workspace",
            workspace_id: "ws-other",
            title: "bad",
          },
          clock: 6,
          hlc: "6:0:device-a",
          device_id: "device-a",
        },
        {
          op_id: uuidOp("op-valid-sibling"),
          table_name: "threads",
          operation: "put",
          pk: "thread-valid",
          payload: { id: "thread-valid", title: "valid", status: "active", deleted: false, pinned: false, forked: false, created_at: 1, updated_at: 1 },
          clock: 6,
          hlc: "6:0:device-a",
          device_id: "device-a",
        },
      ],
    });

    expect(result.results[0]).toMatchObject({
      success: false,
      errorCode: "VALIDATION_ERROR",
    });
    expect(result.results[1]).toMatchObject({
      success: false,
      errorCode: "VALIDATION_ERROR",
    });
    expect(result.results[1].error).toContain("'id' must match operation pk");
    expect(result.results[2]).toMatchObject({
      success: false,
      errorCode: "VALIDATION_ERROR",
    });
    expect(result.results[2].error).toContain("'workspace_id' is immutable");
    expect(result.results[3]).toMatchObject({
      success: true,
      serverVersion: 6,
      applied: true,
    });
    expect(fixture.tables.server_version_counter[0]!.value).toBe(6);
    expect(
      fixture.tables.threads.find((row) => row.id === "thread-valid"),
    ).toMatchObject({
      title: "valid",
    });
    expect(
      fixture.tables.threads.some((row) => row.id === "different-key"),
    ).toBe(false);
    expect(fixture.tables.change_log).toHaveLength(1);
  });

  it("repairs uniquely provable legacy tombstones idempotently and surfaces ambiguity", async () => {
    const fixture = createFixture();
    fixture.tables.tombstones.push(
      {
        _id: "legacy-unique",
        workspace_id: "ws-1",
        table_name: "messages",
        pk: "legacy-a",
        deleted_at: 1010,
        clock: 10,
        server_version: 10,
        created_at: 1010,
      },
      {
        _id: "legacy-ambiguous",
        workspace_id: "ws-1",
        table_name: "messages",
        pk: "legacy-b",
        deleted_at: 1011,
        clock: 11,
        server_version: 11,
        created_at: 1011,
      },
    );
    fixture.tables.change_log.push(
      {
        _id: "log-10",
        workspace_id: "ws-1",
        server_version: 10,
        table_name: "messages",
        pk: "legacy-a",
        op: "delete",
        clock: 10,
        hlc: "10:0:d",
        op_id: "delete-10",
        created_at: 2010,
      },
      {
        _id: "log-11a",
        workspace_id: "ws-1",
        server_version: 11,
        table_name: "messages",
        pk: "legacy-b",
        op: "delete",
        clock: 11,
        hlc: "11:0:a",
        op_id: "delete-11a",
        created_at: 2011,
      },
      {
        _id: "log-11b",
        workspace_id: "ws-1",
        server_version: 11,
        table_name: "messages",
        pk: "legacy-b",
        op: "delete",
        clock: 11,
        hlc: "11:0:b",
        op_id: "delete-11b",
        created_at: 2011,
      },
    );
    const repair = (syncFunctions.repairLegacyTombstones as RegisteredFunction)
      ._handler;

    const first = await repair(fixture.ctx, {
      workspace_id: "ws-1",
      limit: 100,
    });
    expect(first.repaired).toBe(1);
    expect(first.ambiguous).toContain("messages:legacy-b");
    expect(
      fixture.tables.tombstones.find((row) => row._id === "legacy-unique"),
    ).toMatchObject({
      hlc: "10:0:d",
      op_id: "delete-10",
      server_deleted_at: 2010,
    });
    expect(
      fixture.tables.tombstones.find((row) => row._id === "legacy-ambiguous")
        ?.hlc,
    ).toBeUndefined();

    const second = await repair(fixture.ctx, {
      workspace_id: "ws-1",
      limit: 100,
    });
    expect(second.repaired).toBe(0);
    expect(second.ambiguous).toContain("messages:legacy-b");
  });

  it("matches the shared SQLite logical fixture across frozen bounded pages", async () => {
    const fixture = createFixture();
    const snapshot = (syncFunctions.snapshot as RegisteredFunction)._handler;

    const first = await snapshot(fixture.ctx, {
      workspace_id: "ws-1",
      page_size: 2,
    });

    expect(first.highWatermark).toBe(5);
    expect(first.items).toHaveLength(2);
    expect(first.nextPageToken).toEqual(expect.any(String));

    // These writes occur after page one. The updated row receives a bounded
    // pre-image, while a newly-created key must not enter the frozen session.
    Object.assign(fixture.tables.threads[0]!, {
      title: "after",
      clock: 6,
      hlc: "6:0:dev",
      op_id: "op-6",
      server_version: 6,
    });
    fixture.tables.sync_record_versions.push({
      _id: "history-thread-a",
      workspace_id: "ws-1",
      table_name: "threads",
      pk: "thread-a",
      server_version: 4,
      kind: "row",
      payload: {
        status: "active", pinned: false, forked: false, created_at: 1, updated_at: 1,
        id: "thread-a",
        title: "before",
        deleted: false,
        clock: 4,
        hlc: "4:0:dev",
      },
      clock: 4,
      hlc: "4:0:dev",
      op_id: "op-4",
    });
    fixture.tables.notifications.push({
      _id: "notification-doc-1",
      workspace_id: "ws-1",
      id: "notification-new",
      deleted: false,
      clock: 7,
      hlc: "7:0:dev",
      op_id: "op-7",
      server_version: 7,
    });
    fixture.tables.server_version_counter[0]!.value = 7;

    const second = await snapshot(fixture.ctx, {
      workspace_id: "ws-1",
      page_size: 2,
      page_token: first.nextPageToken,
    });

    const allItems = [...first.items, ...second.items];
    expect(second).toMatchObject({
      workspaceId: "ws-1",
      snapshotId: first.snapshotId,
      highWatermark: 5,
      nextPageToken: null,
    });
    expect(allItems).toEqual([
      {
        kind: "row",
        tableName: "messages",
        pk: "message-1",
        payload: expect.objectContaining({
          id: "message-1",
          data: { text: "hello" },
        }),
        revision: { clock: 1, hlc: "1:0:dev", opId: "op-1" },
      },
      {
        kind: "tombstone",
        tableName: "projects",
        pk: "project-1",
        revision: { clock: 3, hlc: "3:0:dev", opId: "op-3" },
        serverDeletedAt: 1003,
      },
      {
        kind: "row",
        tableName: "threads",
        pk: "thread-a",
        payload: {
          id: "thread-a",
          status: "active", pinned: false, forked: false, created_at: 1, updated_at: 1,
          title: "before",
          deleted: false,
          clock: 4,
          hlc: "4:0:dev",
        },
        revision: { clock: 4, hlc: "4:0:dev", opId: "op-4" },
      },
      {
        kind: "row",
        tableName: "threads",
        pk: "thread-b",
        payload: expect.objectContaining({ id: "thread-b", title: "stable" }),
        revision: { clock: 5, hlc: "5:0:dev", opId: "op-5" },
      },
    ]);
    expect(
      new Set(allItems.map((item: any) => `${item.tableName}:${item.pk}`)).size,
    ).toBe(allItems.length);
    // Continuation replay reads at most four bounded response chunks.
    expect(fixture.takeCounts.every((count) => count <= 4)).toBe(true);
  });

  it("binds opaque continuation tokens to the original table filter", async () => {
    const fixture = createFixture();
    const snapshot = (syncFunctions.snapshot as RegisteredFunction)._handler;
    const first = await snapshot(fixture.ctx, {
      workspace_id: "ws-1",
      page_size: 1,
      tables: ["threads"],
    });

    await expect(
      snapshot(fixture.ctx, {
        workspace_id: "ws-1",
        page_size: 1,
        page_token: first.nextPageToken,
        tables: ["messages"],
      }),
    ).rejects.toThrow("does not match");
  });

  it("binds continuation tokens to the authenticated user", async () => {
    const fixture = createFixture();
    const snapshot = (syncFunctions.snapshot as RegisteredFunction)._handler;
    const first = await snapshot(fixture.ctx, {
      workspace_id: "ws-1",
      page_size: 1,
    });
    fixture.tables.auth_accounts.push({
      _id: "account-2",
      provider: "clerk",
      provider_user_id: "subject-2",
      user_id: "user-2",
    });
    fixture.tables.workspace_members.push({
      _id: "member-2",
      workspace_id: "ws-1",
      user_id: "user-2",
      role: "viewer",
    });
    fixture.ctx.auth.getUserIdentity = async () => ({
      subject: "subject-2",
      issuer: "https://clerk.example.test",
    });

    await expect(
      snapshot(fixture.ctx, {
        workspace_id: "ws-1",
        page_size: 1,
        page_token: first.nextPageToken,
      }),
    ).rejects.toMatchObject({ data: { code: "OR3_SYNC_SNAPSHOT_UNAVAILABLE", statusCode: 410 } });
  });

  it("resumes with a fresh request and reports expired or removed sessions the same way", async () => {
    const fixture = createFixture();
    const snapshot = (syncFunctions.snapshot as RegisteredFunction)._handler;
    const request = { workspace_id: "ws-1", page_size: 1, tables: ["threads"] };
    const first = await snapshot(fixture.ctx, request);
    expect(first.nextPageToken).toBeTruthy();
    const continuation = { ...request, page_token: first.nextPageToken };
    const resumed = await snapshot({ ...fixture.ctx, auth: { ...fixture.ctx.auth } }, continuation);
    expect(resumed).toMatchObject({
      snapshotId: first.snapshotId, highWatermark: first.highWatermark, items: [{ pk: "thread-b" }],
    });
    const unavailable = { data: { code: "OR3_SYNC_SNAPSHOT_UNAVAILABLE", statusCode: 410 } };
    // Reject even a cached page after expiry.
    await fixture.ctx.db.patch(first.snapshotId, { expires_at: 0 });
    await expect(snapshot(fixture.ctx, continuation)).rejects.toMatchObject(unavailable);
    await fixture.ctx.db.delete(first.snapshotId);
    await expect(snapshot(fixture.ctx, continuation)).rejects.toMatchObject(unavailable);
    // Authorization is still checked before the session can be queried.
    fixture.tables.workspace_members.length = 0;
    await expect(snapshot(fixture.ctx, continuation)).rejects.not.toMatchObject(unavailable);
  });

  it("does not classify an unexpected snapshot session read error as expiry", async () => {
    const fixture = createFixture();
    const snapshot = (syncFunctions.snapshot as RegisteredFunction)._handler;
    const request = { workspace_id: "ws-1", page_size: 1, tables: ["threads"] };
    const first = await snapshot(fixture.ctx, request);
    const get = fixture.ctx.db.get;
    const transient = new Error("database read failed");
    const ctx = { ...fixture.ctx, db: { ...fixture.ctx.db, get: (id: string) => {
      if (id === first.snapshotId) throw transient;
      return get(id);
    } } };
    await expect(snapshot(ctx, { ...request, page_token: first.nextPageToken })).rejects.toBe(transient);
  });

  it("mints UUID op_ids and durably contains legacy prefixed ids", async () => {
    const fixture = createFixture("editor");
    const create = (notificationFunctions.create as RegisteredFunction)._handler;
    const pull = (syncFunctions.pullChecked as RegisteredFunction)._handler;
    const id = await create(fixture.ctx, {
      workspace_id: "ws-1",
      user_id: "user-1",
      type: "info",
      title: "hello",
    });
    const created = fixture.tables.change_log.find(
      (row) => row.table_name === "notifications" && row.pk === id,
    );
    expect(created).toBeTruthy();
    expect(ChangeStampSchema.shape.opId.safeParse(created!.op_id).success).toBe(
      true,
    );
    expect(created!.op_id).not.toMatch(/^server:/);

    fixture.tables.change_log.push({
      _id: "legacy-notif",
      workspace_id: "ws-1",
      server_version: created!.server_version + 1,
      table_name: "notifications",
      pk: "legacy-note",
      op: "put",
      payload: { id: "legacy-note", user_id: "user-1" },
      clock: 9,
      hlc: "9:0:server",
      device_id: "server",
      op_id: `server:notif:${id}`,
      created_at: 9,
    });
    fixture.tables.server_version_counter[0]!.value = created!.server_version + 1;

    const page = await pull(fixture.ctx, {
      workspace_id: "ws-1", cursor: created!.server_version - 1, limit: 50,
    });
    expect(page.unavailable).toEqual([expect.objectContaining({ pk: 'legacy-note', originalKind: 'put' })]);
    expect(fixture.tables.sync_unavailable_records).toHaveLength(1);
  });

  it("rejects a non-UUID op_id before allocating a server version", async () => {
    const fixture = createFixture("editor");
    const before = fixture.tables.server_version_counter[0]!.value;
    const push = (syncFunctions.push as RegisteredFunction)._handler;
    const result = await push(fixture.ctx, {
      workspace_id: "ws-1",
      ops: [{
        op_id: "not-a-uuid",
        table_name: "threads",
        operation: "put",
        pk: "thread-uuid-check",
        payload: { id: "thread-uuid-check", title: "nope" },
        clock: 8,
        hlc: "8:0:dev",
        device_id: "dev",
      }],
    });
    expect(result.results[0]).toMatchObject({
      success: false,
      error: expect.stringContaining("UUID"),
    });
    expect(fixture.tables.server_version_counter[0]!.value).toBe(before);
  });

  // Backup failure inventory: ordinary sync changes, Trash becomes a bare
  // tombstone, concurrent restore loses the frozen original, or continuations
  // cross between normal/bootstrap and backup modes.
  it('preserves retained file metadata through backup paging and concurrent restore', async () => {
    const fixture = createFixture();
    const backup = (syncFunctions.backupSnapshot as RegisteredFunction)._handler;
    const normal = (syncFunctions.snapshot as RegisteredFunction)._handler;
    const trash = { _id: 'trash-file', workspace_id: 'ws-1', hash: 'sha256:' + 'a'.repeat(64),
      storage_id: 'old-blob', storage_provider_id: 'convex', size_bytes: 8, name: 'original.txt', mime_type: 'text/plain', kind: 'file',
      created_at: 1, updated_at: 2, ref_count: 0,
      deleted: true, deleted_at: 2, clock: 2, hlc: '2:0:dev', op_id: 'op-2', server_version: 2 };
    fixture.tables.file_meta.push(trash, { ...trash, _id: 'second-file', hash: 'sha256:' + 'b'.repeat(64) });
    const first = await backup(fixture.ctx, { workspace_id: 'ws-1', page_size: 1, tables: ['file_meta'] });
    expect(first.items).toMatchObject([{ kind: 'row', payload: { hash: trash.hash, deleted: true, storage_id: 'old-blob' } }]);
    await expect(normal(fixture.ctx, { workspace_id: 'ws-1', page_size: 1, tables: ['file_meta'], page_token: first.nextPageToken })).rejects.toThrow('mode');
    const bootstrap = await normal(fixture.ctx, { workspace_id: 'ws-1', page_size: 1, tables: ['file_meta'] });
    expect(bootstrap.items[0].kind).toBe('tombstone');
    await expect(backup(fixture.ctx, { workspace_id: 'ws-1', page_size: 1, tables: ['file_meta'], page_token: bootstrap.nextPageToken })).rejects.toThrow('mode');
    const second = fixture.tables.file_meta[1]!;
    fixture.tables.sync_record_versions.push({ _id: 'trash-preimage', workspace_id: 'ws-1', table_name: 'file_meta', pk: second.hash,
      server_version: 2, kind: 'tombstone', payload: { ...second }, clock: 2, hlc: '2:0:dev', op_id: 'op-2', server_deleted_at: 2 });
    Object.assign(second, { deleted: false, storage_id: 'replacement', clock: 6, hlc: '6:0:dev', op_id: 'op-6', server_version: 6 });
    const next = await backup(fixture.ctx, { workspace_id: 'ws-1', page_size: 1, tables: ['file_meta'], page_token: first.nextPageToken });
    expect(next.items).toMatchObject([{ kind: 'row', payload: { hash: second.hash, deleted: true, storage_id: 'old-blob' } }]);
  });

  it("ships every tested template source without omissions or stale bytes", () => {
    const templateRoot = new URL("../../../templates/convex/", import.meta.url);
    const packPath = new URL(
      "../../../templates/convex.pack.json.gz",
      import.meta.url,
    );
    const packed = JSON.parse(
      gunzipSync(readFileSync(packPath)).toString("utf8"),
    ) as { files: Record<string, string> };
    const root = fileURLToPath(templateRoot);
    const files = readdirSync(root, { recursive: true, withFileTypes: true })
      .filter(entry => entry.isFile() && entry.name !== '.DS_Store')
      .map(entry => relative(root, join(entry.parentPath, entry.name)).split(sep).join('/'))
      .sort();
    expect(files.length).toBeGreaterThan(0);
    expect(Object.keys(packed.files).sort()).toEqual(files);
    for (const name of files) {
      expect(packed.files[name], name).toBe(readFileSync(new URL(name, templateRoot), 'utf8'));
    }
  });
});

describe('physical history continuity', () => {
  const rows = () => [1, 2, 3, 4, 5].map(version => ({
    _id: 'log-' + version, workspace_id: 'ws-1', server_version: version,
    table_name: 'kv', pk: 'a', op: 'put', device_id: 'test', created_at: 1,
    payload: { id: 'a', name: 'a', clock: version, created_at: 1, updated_at: 1 },
    clock: version, hlc: version + ':0:dev', op_id: uuidOp('write' + version),
  }));
  const pull = (syncFunctions.pullChecked as RegisteredFunction)._handler;
  it.each([2, 3, 5])('requests a snapshot at the original cursor for missing physical version %i', async missing => {
    const {ctx,tables} = createFixture();
    tables.change_log = rows().filter(row => row.server_version !== missing);
    for (const limit of [5, missing - 1]) {
      expect(await pull(ctx, { workspace_id: 'ws-1', cursor: 1, tables: ['threads'], limit }))
        .toMatchObject({ changes: [], unavailable: [], requiresSnapshot: true, nextCursor: 1, hasMore: false });
    }
    expect(tables.sync_unavailable_records).toEqual([]);
  });
  it('advances filtered coverage and respects a bounded lookahead', async () => {
    const {ctx,tables} = createFixture();
    tables.change_log = rows();
    expect(await pull(ctx, {workspace_id:'ws-1', cursor:1, limit:1, tables:['threads']}))
      .toMatchObject({changes:[], requiresSnapshot:false, nextCursor:2, hasMore:true});
  });
  it('deletes only the eligible prefix even on resumed maintenance', async () => {
    const {ctx,tables} = createFixture();
    tables.change_log = rows();
    tables.change_log[1]!.created_at = Math.floor(Date.now()/1000);
    const gc = (syncFunctions.gcChangeLog as RegisteredFunction)._handler;
    const args = {workspace_id:'ws-1', retention_seconds:3600, batch_size:1};
    expect(await gc(ctx,args)).toMatchObject({purged:1, hasMore:true, nextCursor:1});
    expect(await gc(ctx,{...args,cursor:3})).toMatchObject({purged:0, hasMore:false});
    expect(tables.change_log.map(row=>row.server_version)).toEqual([2,3,4,5]);
  });
});

describe('delete ordering and retention', () => {
  it('retains the winning deletion date across replay, resurrection and stale deletes', async () => {
    const {ctx, tables} = createFixture('editor');
    const write = (clock: number, operation: 'put' | 'delete' = 'delete') =>
      (syncFunctions.push as RegisteredFunction)._handler(ctx, { workspace_id: 'ws-1', ops: [{
        op_id: uuidOp('delete-test-' + clock), table_name:'kv', pk:'key', clock,
        hlc: clock + ':0:dev', device_id:'dev', operation,
        payload: operation === 'put' ? {id:'key', name:'setting', deleted:false, created_at:1, updated_at:1, clock} : undefined
      }] });
    expect((await write(6)).results[0]).toMatchObject({applied:true, winner:{kind:'delete'}});
    const tomb = tables.tombstones.find(row=>row.pk==='key')!;
    Object.assign(tomb, {created_at:1, deleted_at:1, server_deleted_at:1});
    const before = {...tomb};
    expect((await write(6)).results[0]).toMatchObject({replayed:true});
    expect((await write(4)).results[0]).toMatchObject({applied:false, winner:{kind:'delete'}});
    expect((await write(9,'put')).results[0].applied).toBe(true);
    expect((await write(7)).results[0]).toMatchObject({applied:false, winner:{kind:'put', revision:{clock:9}}});
    expect(tomb).toEqual(before);
    expect((await write(10)).results[0].applied).toBe(true);
    expect(tomb.clock).toBe(10);
    expect(tomb.server_deleted_at).toBeGreaterThan(1);
    expect(tomb.created_at).toBe(tomb.server_deleted_at);
    tables.kv[0]!.clock = 2;
    expect((await write(8)).results[0]).toMatchObject({applied:false, winner:{kind:'delete', revision:{clock:10}}});
    expect(tables.kv[0]!.clock).toBe(2);
  });
});

describe('host clock limits', () => {
  it('rejects terminal increments and reserves the empty-log retention boundary for a batch', async () => {
    const {ctx,tables} = createFixture('editor');
    const push = (syncFunctions.push as RegisteredFunction)._handler;
    const op = (clock: number, pk: string) => ({
      op_id: uuidOp(pk), table_name: 'kv', operation:'put', pk, clock,
      device_id:'dev', hlc:'1:0:dev', payload:{id:pk,name:pk,deleted:false,clock,created_at:1,updated_at:1}
    });
    const result = await push(ctx,{workspace_id:'ws-1',ops:[op(Number.MAX_SAFE_INTEGER,'overflow')]});
    expect(result.results[0]).toMatchObject({success:false,errorCode:'VALIDATION_ERROR'});
    const counter = tables.server_version_counter[0]!;
    counter.value = Number.MAX_SAFE_INTEGER - 2;
    await expect(push(ctx,{workspace_id:'ws-1',ops:[op(1,'one'), op(1,'two')]})).rejects.toThrow('Sync version exhausted');
    expect(counter.value).toBe(Number.MAX_SAFE_INTEGER - 2);
    expect(tables.change_log).toHaveLength(0);
    expect((await push(ctx,{workspace_id:'ws-1',ops:[op(Number.MAX_SAFE_INTEGER - 1,'last')]})).results[0].success).toBe(true);
  });
});

describe('Explorer sync', () => {
  const id = 'explorer-folder-' + uuidOp('folder');
  const title = JSON.stringify(['files']);
  const folder = (clock: number, scope = {kind:'files'} as {kind:string; project_id?:string}) => ({
    op_id: uuidOp('folder-' + clock), pk:id, table_name:'posts', operation:'put',
    payload:{id, post_type:'or3:explorer-folder', title: scope.kind==='files' ? title : JSON.stringify(['project',scope.project_id]),
      content:JSON.stringify({version:1, name:'Folder', parent_id:null, scope}),
      created_at:1,updated_at:1,deleted:false,clock}, device_id:'dev', hlc:clock+':0:dev', clock,
  });
  const invoke = (name: string, ctx: unknown, args: object) =>
    (syncFunctions[name] as RegisteredFunction)._handler(ctx, {workspace_id:'ws-1',...args});
  it('requires a capable reader and writer even when deleting or changing a folder to a document', async () => {
    const {ctx,tables} = createFixture('editor');
    expect(await invoke('explorerCapability',ctx,{})).toBe('v1');
    const ops=[folder(1)];
    await expect(invoke('push',ctx,{ops})).rejects.toMatchObject({data:{statusCode:426}});
    const upgraded = {explorer_capability:'v1'};
    const pushed=await invoke('push',ctx,{ops,...upgraded});
    expect(pushed.results[0]).toMatchObject({applied:true});
    const pull={cursor:5,limit:5};
    await expect(invoke('pullChecked',ctx,pull)).rejects.toMatchObject({data:{statusCode:426}});
    expect((await invoke('pullChecked',ctx,{...pull,...upgraded})).changes[0].pk).toBe(id);
    await expect(invoke('snapshot',ctx,{page_size:1,tables:['posts']})).rejects.toMatchObject({data:{statusCode:426}});
    const renamed=folder(2);
    renamed.payload.post_type='doc';
    expect((await invoke('push',ctx,{...upgraded,ops:[renamed]})).results[0].success).toBe(false);
    const deletion={...folder(3),operation:'delete',payload:undefined};
    await expect(invoke('push',ctx,{ops:[deletion]})).rejects.toMatchObject({data:{statusCode:426}});
    expect(tables.change_log).toHaveLength(1);
    expect((await invoke('push',ctx,{...upgraded,ops:[deletion]})).results[0].applied).toBe(true);
    await expect(invoke('snapshot',ctx,{page_size:10,tables:['posts']})).rejects.toMatchObject({data:{statusCode:426}});
  });
  it('rejects same-batch scope replacement and validates the placement digest', async () => {
    const {ctx}=createFixture('editor');
    const push = (...ops: unknown[]) => invoke('push',ctx,{ops,explorer_capability:'v1'});
    const response=await push(folder(1),folder(2,{kind:'project',project_id:'other'}));
    expect(response.results.map((r:any)=>r.success)).toEqual([true,false]);
    const {createHash}=await import('node:crypto');
    const pk='explorer-placement-'+createHash('sha256').update(JSON.stringify([title,'file','f'])).digest('hex');
    const item = (key:string,clock:number) => ({...folder(clock),pk:key,payload:{...folder(clock).payload,
      id:key,post_type:'or3:explorer-placement',
      content:JSON.stringify({version:1,scope:{kind:'files'},parent_id:id,item:{kind:'file',item_id:'f'}})}});
    expect((await push(item('explorer-placement-'+'0'.repeat(64),3))).results[0].success).toBe(false);
    expect((await push(item(pk,4))).results[0].success).toBe(true);
  });
});

it.each(['streaming', 'aborted', 'error', 'complete'])('atomically settles pending admission for %s jobs', async status => {
  const fixture = createFixture();
  const job_id = await createUsageJob(fixture);
  const row = fixture.tables.background_jobs![0]!;
  Object.assign(row, {history_phase:'admission_pending', status});
  const complete = (user_id: string) => (backgroundJobFunctions.completeAdmissionHistoryPhase as RegisteredFunction)
    ._handler(fixture.ctx, {job_id,user_id});
  expect(await complete('other')).toBeNull();
  expect(row.history_phase).toBe('admission_pending');
  const phase = status === 'streaming' ? 'ready' : 'finalization_pending';
  expect(await complete('user-1')).toMatchObject({history_phase:phase,status});
  expect(row.history_phase).toBe(phase);
  row.history_phase='committed';
  expect(await complete('user-1')).toMatchObject({history_phase:'committed'});
});

it("defers owned failures before limiting the pending queue and resets on a phase change", async () => {
  const fixture = createFixture();
  const job_id = await createUsageJob(fixture);
  const row = fixture.tables.background_jobs![0]!;
  const defer = (user_id: string, min_delay_ms?: number) =>
    (backgroundJobFunctions.deferHistoryRetry as RegisteredFunction)._handler(fixture.ctx, {job_id, user_id, min_delay_ms});
  const list = () => (backgroundJobFunctions.listPendingHistory as RegisteredFunction)._handler(fixture.ctx, {limit:1});
  await defer("user-1");
  expect(row.history_retry_at).toBeUndefined();
  row.history_phase = "admission_pending";
  fixture.tables.background_jobs!.push({...row, _id:"next", started_at:row.started_at+1});
  await defer("stranger");
  expect((await list())[0].id).toBe(job_id);
  const now = Date.now();
  await defer("user-1", 60_000);
  const deadline = row.history_retry_at;
  expect(deadline).toBeGreaterThanOrEqual(now + 60_000);
  await defer("user-1", -1);
  expect(row.history_retry_at).toBe(deadline);
  expect((await list())[0].id).toBe("next");
  row.status = "aborted";
  await (backgroundJobFunctions.completeAdmissionHistoryPhase as RegisteredFunction)._handler(fixture.ctx, {job_id, user_id:"user-1"});
  expect(row.history_retry_at).toBeLessThanOrEqual(Date.now());
  row.execution.delegationRecoveryPolicy = "v1";
  await defer("user-1");
  expect(row.history_retry_at).toBeGreaterThanOrEqual(now + 30_000);
  fixture.tables.background_jobs!.pop();
  expect(await list()).toEqual([]);
  row.history_retry_at = now;
  expect((await list())[0].id).toBe(job_id);
});

it("previews bounded visible document prose without attachments, stale rows or synchronization", async () => {
  const fixture = createFixture();
  const read = () => (syncFunctions.readDocumentPreview as RegisteredFunction)._handler(fixture.ctx, {
    workspace_id: "ws-1", actor_user_id: "user-1", document_id: "doc",
  });
  const text = (text: string) => ({type:"text", text});
  const post: Row = { ...fixture.tables.threads[0]!, id:"doc", title:"a".repeat(240), post_type:"doc",
    content: JSON.stringify({type:"doc", content:[
      {type:"heading", content:[text("title")]},
      {type:"image", attrs:{src:"secret"}, content:[text("secret")]},
      {type:"paragraph", content:[{type:"embed", content:[text("secret")]}, text("b".repeat(1200))]},
    ]}) };
  fixture.tables.posts.push(post);
  expect(await read()).toEqual({workspaceId:"ws-1", documentId:"doc", title:"a".repeat(200), excerpt:"title\n"+"b".repeat(894)});
  expect(fixture.tables.sync_snapshot_sessions).toHaveLength(0);
  for (const patch of [{deleted:true}, {post_type:"other"}, {meta:"broken"}, {content:"{"},
    {workspace_id:"ws-2"}, {meta:JSON.stringify({"or3.workspace-item":{version:1, trashed_at:42}})}]) {
    fixture.tables.posts[0] = {...post, ...patch};
    expect(await read()).toBeNull();
  }
  fixture.tables.posts[0] = post;
  fixture.tables.tombstones.push({_id:"t", workspace_id:"ws-1", table_name:"posts", pk:"doc",
    clock:9, hlc:"9:0:d", op_id:uuidOp("t"), server_version:9, server_deleted_at:5});
  expect(await read()).toBeNull();
  fixture.tables.workspace_members.length = 0;
  await expect(read()).rejects.toThrow(/Forbidden/);
});

it("settles a deleted delegation thread as superseded without recreating history", async () => {
  const fixture = createFixture("editor");
  fixture.tables.messages[0]!.data = { generation_id: "generation-1" };
  fixture.tables.threads[0]!.deleted = true;
  const finalize = (syncFunctions.finalizeChatGeneration as RegisteredFunction)._handler;
  const original = finalizationInput();
  const input = { ...original, thread_id: "thread-a",
    snapshot: { ...original.snapshot, expectedWorkspaceRevision: "5", onlyIfThreadUnavailable: true } };
  expect(await finalize(fixture.ctx, input)).toEqual({status:"superseded",reason:"deleted"});
  fixture.tables.threads[0]!.deleted = false;
  expect(await finalize(fixture.ctx, input)).toEqual({status:"superseded",reason:"deleted"});
  expect(fixture.tables.server_version_counter[0]!.value).toBe(5);
});
