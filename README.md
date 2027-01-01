# or3-provider-convex

## 0.0.34 release notes

Update the provider and its bundled backend together. This version adds agent inbox and delegation support and uses indexed checks when resuming delegated work.

## Current source compatibility

The backend bundles the host write validator recorded in `templates/convex/syncContract/source.json`. The matching validator handles older background records and reserves the last safe integer for the empty-log boundary. An exhausted clock or batch cannot allocate a partial receipt range. Update the provider and backend together. Verify the selected host checkout with `node scripts/build-template-pack.mjs --check-host ../or3-chat`.

## 0.0.27 release notes

Requires OR3 host commit `3ae32d0b943d538934cfdbd8df92a51fd903f41d` or
later on `or3-cloud`. Update the provider runtime and **redeploy all updated
Convex templates** together, then complete one-time history initialization
before enabling the matching host/browser. Updating the npm package alone does
not upgrade a deployed backend.

- Pull, snapshot, preimage cleanup and GC use byte budgets within Convex
  transaction limits. Snapshot order uses component-wise UTF-8 comparison and
  continuation tokens support the shared 65,536-character bound.
- The bundled host validator and dependency graph are pinned to the qualified
  host and checked for source parity. New writes reject `fork_reason: null`;
  legacy null values are omitted on wire reads without rewriting stored rows.
- Checked reads retain unavailable-record evidence before advancing coverage.
  Privileged inspect/export/revalidate/repair actions preserve originals and
  publish repairs as fresh winning revisions and server versions.
- `stored-record-v1` push negotiation holds affected operations with durable
  evidence while healthy siblings proceed. Preserve the original UUID and
  intent for manual recovery.
- History incarnation `v1` fences old-history push, ACK and snapshot work.
  For a deployment/database replacement, isolate the restored candidate and
  stop/drain all writers, prepare a fresh external journal with
  `scripts/history.mjs prepare`, import the complete verified backup, then run
  `scripts/history.mjs complete` before reopening access. Use a new journal for
  every replacement, rollback or safety recovery; ordinary template deploys
  and restarts preserve the incarnation. See the operator procedure below.
- Convex client release runs in `finally`, including when unsubscribe throws.

## Sync recovery and retention

Version 0.0.27 supports the matched host's direct and gateway sync contracts
after deploying all updated templates and completing one-time history
initialization. Verify the deployed backend digest matches the built package
before enabling clients.
A runtime capability or auth token alone cannot qualify an older backend.
Local backend/lifecycle/HTTP qualification does not certify live Clerk browser
sign-in/reconnect, Convex browser mixed holds, or hosted/full-storage restores.
See the matching host's public Convex guide for the activation boundary.

Deploy the rebuilt runtime and all matching Convex templates together. Public
`sync.push` validates complete canonical put records and revision stamps before
allocating versions. A put replaces the record, including clearing omitted
optional fields. Invalid operations receive validation results; unexpected write
failures abort the whole Convex transaction so retries cannot observe partial
canonical writes or version gaps. Exact retries return `replayed: true`,
`applied: false`, and the current canonical `winner`; losing writes also return
the live or deleted winner. Server-authored events preserve canonical creation
timestamps and emit complete payloads.

The template pack includes the host's canonical `prepareSyncWrite` source and
its dependency graph, identified by host commit in
`templates/convex/syncContract/source.json`. Public push, background admission
(including new durable jobs), finalization, tool retention, notifications and
storage authoring validate through that source before persistence. Finalizers
reject exhausted safe-integer clocks. New thread writes reject `fork_reason:
null`; historical null values are omitted only from wire read payloads because
null means no fork reason. Stored rows, revisions and replay fingerprints remain
unchanged. Other historical corruption is contained by durable unavailable
markers and explicit operator repair; see the matching-contract setup below.

Pull/watch, snapshot windows, preimage cleanup and combined GC reserve space for
the next maximum-size Convex document before reading it. Pages can be shorter
than requested; follow their cursors/tokens through completion. Snapshot merges
use component-wise UTF-8 order; inclusive indexed seeks preserve NUL extensions
of the preceding key. Snapshot tokens support the shared 65,536-character
ceiling. Deploy this backend with a host/client supporting that ordering and
limit; existing backend deployments and open legacy clients need separate
qualification with the matching unavailable-record and history contracts.

To refresh or verify generated-source parity against an explicitly selected
committed host (no host runtime imports in the generated backend):

```sh
node scripts/build-template-pack.mjs --sync-host /absolute/path/to/or3-chat
node scripts/build-template-pack.mjs --check-host /absolute/path/to/or3-chat
```

Ordinary `build:templates` verifies generated hashes without a sibling checkout.
Only relative import path spellings change to satisfy Convex module naming;
the validator implementation and dependencies are generated from host source.

Snapshots admit versionless legacy rows at baseline version zero and preserve
that baseline in pre-images. No destructive backfill is required. Snapshot
sessions expire after one hour. Pre-images carry a lease lasting at least as long
as every session which can need them; bounded GC removes expired sessions and
history and conservatively leases pre-upgrade history. Cursor ownership uses
workspace, authenticated user, and device. Devices inactive longer than the
configured history retention window retire; a returning device whose history
was collected must bootstrap from a snapshot. Scheduled GC yields between
bounded workspace transactions and paginates all workspaces.

Native upload completion can replace verified bytes while retaining deleted
file metadata and publishing that deleted state to peers. Restore the canonical
file explicitly afterward to make it live. An already consumed
upload receipt remains an acknowledgment and cannot rewrite a later deletion.
Byte completion preserves the base semantic clock (zero for new metadata) and
advances its bounded HLC, so a queued delete or restore from that base wins even
when the storage commit arrives first.
Direct sync methods enforce a 30-second deadline and accept optional cancellation signals; cancellation fences
the caller's wait, while a transmitted mutation may still commit and must be
retried using the same operation ID. Reactive delivery waits for the host's page
acknowledgment before advancing; failed application leaves the cursor available
for redelivery.

Real backend recovery qualification (official cached binary; loopback only):

```sh
bun run test:sync-hardening /absolute/path/to/.cache/convex/binaries/<build>/convex-local-backend /tmp/or3-sync-evidence
```

The command creates an isolated backend, checks real Convex schema validation,
native storage, rollback, snapshot retention, concurrent writes, outage recovery,
and process crash/restart. It also exercises 70 distinct 240 KiB KV records
with full request fingerprints, invalid writer rollback and Unicode/token paging.
Set `OR3_CANONICAL_HOST_ROOT` to select the matched host checkout. It writes
`large-record-budgets.json` and `ordering-tuples.json` alongside `sync-hardening.json` in the evidence folder
and stops the backend; no deployed URL or operator environment file is accepted.
The provider qualification workflow runs this lane with its checksum-verified
local backend binary after the packaged lifecycle checks.

Convex sync, storage, and backend provider for OR3 Chat. Provides real-time sync, cloud file storage, rate limiting, background jobs, and workspace management via Convex.

Session startup reads the saved active workspace and its membership directly. A stale selection falls back to the first live membership in index order. Background workers claim the first eligible streaming job in the existing queue order.

Requires **Node.js 24.22.1 or newer on the 24.x line**, matching OR3 Chat. Development and CI pin **24.22.1** in `.node-version`.

As of **0.0.23**, chat and document sync preserves the optional `title_source` field, including
manual names and generated-title states. Deploy the matching backend templates
when updating the provider so naming a chat or document does not block sync.

As of **0.0.24**, background admission derives a missing message `order_key`
from its HLC, preserving existing keys. Deploy the matching backend templates
to let pending replies enter canonical history and complete.

Background chat admissions emit the existing thread and user-message create hooks after commit when those rows are newly created. Replayed admissions do not emit them again; hook delivery failures do not fail admission. Deploy the matching backend template to enable these hooks.

## Sync gateway webhooks

Ordinary gateway pushes emit create, update or soft-delete hooks once per newly applied operation ID. Repeated IDs, retries of committed operations and losing writes do not emit again. Chat generation admission emits creates only. This describes gateway hook dispatch, not the delivery retry policy.

The provider bundles its mapping so an existing host does not need a new runtime import. Edit `server/utils/webhooks/sync-hook.ts` in OR3 Chat and run `bun run provider-host-contracts` there to refresh the provider copies. Check parity with `bun run provider-host-contracts:check`.

## Atomic webhook registration quotas

The webhook store advertises `registrationLimit: 'atomic-v1'` and passes the optional `createWebhook(input, limit)` argument to its backend mutation. The indexed scope check and insertion run in one Convex mutation; exhaustion throws `WEBHOOK_LIMIT_EXCEEDED` at the store boundary. Deploy the matching backend templates as well as updating the provider package before integrating the coordinated OR3 Chat registration change. Old backends reject the new argument rather than bypassing the quota.

## Installation

```bash
bun add or3-provider-convex
```

Or for local development (sibling repo):

```bash
# From the or3-chat root:
bun add or3-provider-convex@link:../or3-provider-convex
```

## Setup

### 1. Add to `or3.providers.generated.ts`

```typescript
export const or3ProviderModules = [
    'or3-provider-convex/nuxt',
    // ... other providers
] as const;
```

### 2. Initialize Convex backend

Scaffold the Convex backend templates into your host project:

```bash
bunx or3-provider-convex init
```

Flags: `--update` updates untouched provider-owned files and stops before any
change if a file was customized. `--force` replaces provider-owned files after
preserving a source backup; unrelated custom functions are retained.

For a manual development scaffold, run codegen:

```bash
bunx convex dev --once
```

This generates `convex/_generated/` in your host repo. The `_generated/` directory should be gitignored. The scaffold includes `convex/tsconfig.json`, so `convex dev --typecheck enable` checks the generated functions instead of skipping them. `convex dev --once` fails when `convex/` is absent, so `init` must run first.

## Automatic updates from an OR3 source checkout

With the matching OR3 source launcher, `bun run dev` / `bun run dev:ssr` and
`bun run preview` check the deployed backend before starting the app. If the
provider's backend changed, they update the scaffold, deploy it, then verify
its actual code digest. Subsequent starts skip deployment. Builds, typechecks
and static generation never deploy. A bare Nitro server only verifies; it
cannot push backend code.

Configure a server-only deployment credential once: `CONVEX_DEPLOY_KEY` for
the exact Convex Cloud deployment, or `CONVEX_SELF_HOSTED_ADMIN_KEY` for a
self-hosted deployment. The app's `VITE_CONVEX_URL` is the explicit target;
`CONVEX_SELF_HOSTED_URL`, when supplied, must match it. Local CLI login state
cannot select another project. Existing deployment environment variables are
preserved, including Clerk issuer settings. No credential enters browser
config, command-line arguments, or the source hash metadata. A deployment key
takes precedence over a separate runtime admin credential for this operation.

The standalone installed command is `bunx or3-provider-convex deploy`. It uses
environment variables supplied by the source launcher; for direct invocation,
load the deployment environment in your shell first. The built-in Convex CLI
is taken from this installed provider, without downloading a latest CLI.

Untouched 0.0.12 scaffolds are adopted automatically. After that,
`.or3/convex-templates.json` tracks provider-owned file hashes, so later
versions can replace untouched files and refuse local edits or deletions.
Generated declarations and custom functions are not overwritten. Earlier or
customized scaffolds need one deliberate merge; a conflict applies no files.
Before a changed scaffold is installed, the old source is saved under
`.or3/convex-backups/`. Keep these backups until the update is accepted.
These are source backups, not backups of the remote Convex database.

A checkout lease rejects concurrent updates and recovers a dead owner.
Deployment failure stops app startup and leaves source backups available for
inspection/retry. A remote backend newer than the local package (or a different
digest at the same immutable version) is never downgraded automatically.
Shared backends should have one designated updater. App rollback does not
automatically roll back the remote backend or its data; use a compatible source
version and review any intentional backend rollback separately.

The public `or3Backend:version` query returns only `{ providerVersion, digest }`.
The provider's Nitro startup guard refuses a missing or mismatched digest before
registering persistence providers. Custom process managers should invoke the
installed provider's `deploy` command before starting Nitro.
Prerendering skips the remote compatibility probe, so a source production build
can finish before its backend update. Runtime startup still requires a matching
backend before persistence services register.

### 3. Required environment variables

| Variable | Required | Description |
|---|---|---|
| `VITE_CONVEX_URL` | yes | Convex deployment URL |
| `CONVEX_SELF_HOSTED_ADMIN_KEY` | yes (server persistence) | Server-only admin credential required for native storage, dashboard operations, internal auth/session, background-job, notification, webhook, and rate-limit functions. Keep it out of public runtime config and browser bundles |
| `SSR_AUTH_ENABLED` | yes | Set to `true` to enable SSR auth |
| `OR3_SYNC_PROVIDER` | when sync enabled | Set to `convex` (the default when sync is enabled) |
| `NUXT_PUBLIC_STORAGE_PROVIDER` | when storage enabled | Set to `convex` (the default when storage is enabled) |

Optional:

| Variable | Description |
|---|---|
| `OR3_CONVEX_ALLOW_INSECURE_HTTP` | Set to `true` only for a local/self-hosted `http://` Convex endpoint; the provider refuses plain-HTTP URLs without it |
| `OR3_CONNECT_PROVIDER` | Set to `convex` to back OR3 Connect device enrollment and connected-computer persistence with Convex |

Deployment-side variables (set in the Convex deployment, e.g. `bunx convex env set`):

- `CLERK_ISSUER_URL` — consumed by `convex/auth.config.ts` for Clerk JWT validation; must be HTTPS. Backend-only values like this and the shared `OR3_ADMIN_JWT_SECRET` never appear in `.env` or browser bundles.
- The signed Clerk enrollment bridge lets a super admin grant dashboard access to the linked Clerk account. Its `OR3_ADMIN_JWT_SECRET` must match the host. Administrative data operations require the server-side Convex deployment key.

### 4. Host integration

The provider registers itself via the OR3 hook/registry system at startup (Nitro server plugin `src/runtime/server/plugins/register.ts`):

- **Auth workspace store**: `ConvexAuthWorkspaceStore` — workspace/user management and session resolution
- **Sync gateway adapter**: `ConvexSyncGatewayAdapter` — server-side gateway sync (pull/push/snapshot/canonical storage)
- **Storage gateway adapter**: `ConvexStorageGatewayAdapter` — server-side gateway storage (presign/commit/delete/GC)
- **Cloud agent inbox** for Dot and Muse on hosts with asynchronous inbox support
- **Connect store**: encrypted device enrollment and connected-computer persistence when `OR3_CONNECT_PROVIDER=convex`
- **Admin sync + storage adapters**: deployment health status and maintenance actions for the admin panel
- **Admin store provider**: Convex workspace access, workspace settings, and admin user stores
- **Background jobs**: Convex-backed background AI streaming with atomic
  per-user/global admission, duplicate suppression, renewable worker leases,
  fenced writes, and process-restart recovery (abort is poll-based). Admission
  cancellation is durable via `background_admission_cancels`: creation and
  `cancelAdmission` read the same table inside their mutations, so a Stop
  recorded before the job row commits cannot launch work.
  Canonical chat history uses version-1 internal admission/finalization
  mutations and `background_generation_receipts`; each Convex mutation
  atomically allocates sync versions, applies LWW materialized rows, appends the
  change log, and records replay outcome before returning.
- **Durable chat delegation** requires Convex for both sync and background jobs,
  the matching server host and deployed Convex schema, job and delegation functions.
  Parked parent chats leave worker slots free. A separate coordinator admits each
  child once and resumes the parent against the checked workspace revision.
  A lost model response stays uncertain across worker restarts. Stopping a parent
  retains child evidence until the terminal history receipt matches.
  Keep background processing enabled during recovery.
- **Rate limiter**: Convex-backed request rate limiting that fails closed when durable enforcement is unavailable
- **Webhook store**: `ConvexWebhookStore` — webhook definitions, signing secrets, and delivery logs
- **Notifications**: Convex-backed notification emitter for background-job completion/error
- **Deployment admin checker**: verifies `admin_users` grants in Convex

`ConvexAuthWorkspaceStore` keeps provider subjects and internal user IDs as
separate identifiers. Provisioning and existing-user lookup both return the
canonical Convex `users` document ID; provider subjects (including Basic Auth
UUIDs) are used only to authenticate and resolve the corresponding account.
File access and webhook delivery check membership in the named workspace.
Switching the active workspace preserves that membership. Revocation and
workspace deletion take effect on the next check. The matching backend resolves
the named membership in one server request.

#### Cloud agents

Use an authenticated host with Convex selected for sync, a configured secret
store, and an inbox registry exporting `supportsAsyncInboxStore`. The provider
skips registration on older synchronous hosts. Deploy the complete matching
templates and initialize sync history before enabling the host's cloud agent
trial. The host controls OAuth configuration, Dot dispatch, Muse polling and
the instance agent switch. No additional public Convex endpoints are required.

Private `mcp_*` tables hold grants, messages, read receipts, tool approvals,
and issuer records outside workspace sync. Treat database backups as sensitive.
The server commits pickup, one-time ticket consumption and reply receipts in
mutations. Concurrent tool decisions compare the grant revision and retry
only the decision callback. A transport failure leaves the outcome uncertain.

Agent replies can include up to four files totaling 2 MiB on compatible hosts.
The matching inbox templates store answers over 16 KiB in ordered `answer`
payloads with `mcp_turns.answer_size`. The reply receipt commits with the files.
Deploy the matching templates before enabling larger replies. Older templates
reject them. Existing text replies need no migration.

A policy change, membership removal, workspace deletion or history replacement
invalidates existing connections. Follow the history replacement procedure for
every restore. Owners can read retained conversations after disconnecting.
Erasing hides the selected history immediately, then removes payloads in
bounded batches. An hourly sweep handles deleted users and workspaces.

Run the isolated two-client regression with
`OR3_SYNC_TEST_FILTER='agent inbox' bun run test:sync-hardening <cached-convex-local-backend>`.
It exercises the provider against a disposable loopback backend without
contacting a live OAuth provider or webhook destination.

Auxiliary persistence is not part of the public Convex API. Background-job,
notification, webhook, and rate-limit functions are registered as internal and
are called only by admin-authenticated server adapters. Background-job owner
checks require an exact user ID and do not support wildcard access.

Sync `change_log` and tombstone retention is available through internal,
admin-authenticated mutations. Collection is bounded, requires the explicit
`snapshot-v1` capability, and deletes only old revisions acknowledged by every
registered device; fresh devices bootstrap from canonical snapshots.

When available, **Operations → Maintenance** labels these tools **Clear old sync
history** (`sync.gc-change-log`) and **Clear old deletion history**
(`sync.gc-tombstones`), with plain-language retention and device requirements.
Neither empties Trash or removes stored files. **Remove unused files**
(`storage.gc`) describes the separate permanent file cleanup action. Card
descriptions wrap fully on narrow screens.

Server-authored notification and storage writes mint a fresh UUID `op_id`
(never a `server:*` prefix), allocate `server_version`, and append
`change_log`. Host enforcement settings do not: they live in the private
`host_settings` table and never enter sync, snapshots, or `change_log`.
Checked pull retains historical non-UUID `op_id` evidence before
returning unavailable coverage. Version watches return no record content. Pull
responses include `oldestRetainedVersion` and `requiresSnapshot`. Direct
subscribe advances only after the host's page receipt resolves.

The provider exposes the shared materialized snapshot contract in both direct
and gateway modes. The first page records one Convex server-version
high-watermark and an expiring session. Every continuation page is bound to
that workspace and normalized table filter, examines at most the requested
page size, and orders canonical rows/tombstones by `(tableName, pk, kind)`.
Applied pre-images keep later pages stable when writes occur after page one;
incremental replay then starts strictly after the returned watermark.

Gateway storage lifecycle also uses bounded canonical pages over materialized
`file_meta` and live message/post file-reference edges. Lifecycle queries never reconstruct state from retained sync logs. Cursor filters are immutable
across pages and each request is capped at 500 records. Active reservations read
persisted native upload intents and expose one current charge per content hash.
The expiry index excludes historical expired intents from bounded group reads;
deploy the updated schema and `sync.ts` together when upgrading.

## What `init` scaffolds

The Convex scaffold explicitly includes Node declarations for environment
variables on TypeScript 6. Keep `@types/node` available when typechecking the
backend, including in a clean CI checkout.

The `init` command installs the Convex backend into `convex/`:

- `schema.ts` — full Convex schema (auth, sync, storage, admin, webhooks, rate limits, background jobs, connect, agent inbox)
- `auth.config.ts` — Clerk JWT issuer configuration (`CLERK_ISSUER_URL`)
- `authz.ts` — subject-bound identity, invite, and workspace authorization guards
- `users.ts`, `workspaces.ts` — identity/account lookups and workspace lifecycle/membership functions
- `sync.ts` — push/pull/watch, device cursors, snapshot pages, canonical storage pages, atomic background-generation history, internal bounded GC
- `snapshot.ts` — snapshot cursor/winner helpers shared with the contract fixtures
- `storage.ts` — upload intents, `file_meta` commits, blob and deleted-file GC
- `backgroundJobs.ts`, `rateLimits.ts`, `notifications.ts`, `webhooks.ts`, `connect.ts` — internal auxiliary persistence
- `hostSettings.ts` — private, workspace-scoped host enforcement settings (plugin enablement, consent, access policy, setup revisions, AI spend ledger) with atomic compare-and-set
- `admin.ts` — admin queries/mutations with audit logging (workspace settings bridge on private storage)
- `crons.ts` — daily rate-limit cleanup cron
- `syncHistoryGcPolicy.ts` — fail-closed retention gate (snapshot-v1)
- `_generated/` — placeholder type stubs refreshed by `convex dev --once`; gitignore the generated files

## How it works

- **Sync** — Direct mode: the client sync plugin binds the token-broker JWT to the Convex client and pushes/pulls via Convex functions with reactive subscriptions (`watchChanges`). Gateway mode (SSR auth enabled): the sync gateway adapter resolves the SSR session, mints an identity-bound client, and calls the same functions through the Nuxt server; the browser never talks to Convex directly. Both paths enforce the shared 256 KB serialized payload ceiling per operation.
- **Storage** — The client uses the host's shared storage gateway (`mode: 'gateway'`) for `/api/storage/*`, including scoped `deleteObject`. It sends the current generic-file capability and mutation-intent headers for upload, download, and commit. Upload quota counts the maximum size of each unexpired active content hash once, promotes remaining intents after cancellation/expiry, and reserves only the increase above a hash’s retained size. Reservation pages expose that same current per-hash charge and fail closed when a group exceeds 500 rows; download URLs use a provider-owned, authenticated streaming route with live canonical `file_meta` and storage identity revalidation (soft-deleted/pending/replaced rows return no bytes); GC reads canonical `file_meta` + message/post `file_hashes` pages; quota uses transactional retained usage and active reservations.
- **Native storage controls** — `storage:generateUploadUrl`, `storage:commitUpload`, `storage:cancelUploadIntent`, `storage:deleteObject`, and `storage:gcDeletedFiles` are internal mutations. The SSR gateway uses `CONVEX_SELF_HOSTED_ADMIN_KEY` with the verified session's provider identity; browser JWTs cannot invoke these mutations or choose a quota, generic-file policy, or GC retention outside the host's checks. The read-only `storage:deletionCapability` query remains public and requires workspace membership. Deploy the updated `storage.ts` and rebuild the provider together; a host-only update leaves the old public mutation entry points available.
- **Generic files** — The host admits them only with its explicit `allowAnyFileType` setting and applies the canonical attachment/octet-stream download policy. Gateway clients advertise the typed file-kind `v1` capability; older readers and writers receive an explicit HTTP 426 update boundary before generic metadata or bytes cross the gateway. The Convex download route enforces canonical MIME, sanitized filenames, disposition, `nosniff`, and private/no-store caching. Native Convex URLs stay inside the server-only `storage:getFileUrl` query; redeploy the updated backend to remove its former public entry point. Downloads require the server-only `CONVEX_SELF_HOSTED_ADMIN_KEY` (`runtimeConfig.sync.convexAdminKey`), use user-bound signed URLs (5-minute default, requested TTL capped at 15 minutes), and recheck the current session and workspace membership on retrieval. Bytes stream through the host server; native URL headers and redirects are never forwarded.

Native download URLs issued by earlier provider versions remain permanent
bearer links until the corresponding blob is deleted or rotated. Redeploying
the backend secures newly issued downloads; it cannot revoke historical native
URLs. On hard workspace deletion, bounded background transactions remove native originals with verified upload receipts, including replaced originals. For a workspace deleted before this upgrade, an operator with its confirmed ID can invoke the internal `storage:purgeWorkspaceUploads` mutation with that ID as `workspace_id`. The worker checks that the workspace is gone and preserves other workspaces’ bindings and external objects. Pre-receipt originals need operator ownership verification before removal. See [Convex file storage](https://docs.convex.dev/file-storage/overview).

- **Internal persistence** (background jobs, notifications, webhooks, rate limits, connect) is invoked only by admin-authenticated server adapters; the underlying Convex functions are internal-only.
- **Mixed-runtime tools** — Internal atomic claim/settle mutations assign each
  browser-only call to one tab while Convex keeps the server job parked.
  Settling the result releases the lease and resumes the same model turn.
  Parked handoffs have separate global and per-user admission caps.

## Development

```bash
bun install
bun run test             # vitest unit tests
bun run type-check       # tsc --noEmit
bun run build            # nuxt-module-build (dist/)
bun run build:templates  # rebuild templates/convex.pack.json.gz
bun run init             # run the scaffolder against the current directory
```

`bun run type-check` checks the provider and every bundled Convex template with
strict schema-derived document, context and function-reference types. Development
checks use the sibling `or3-chat` checkout for host contracts, including relative
shared imports used after installation. The declarations under
`templates/convex/_generated/` support these checks; Convex codegen replaces them
in an installed project. Rebuild the template pack after changing templates or
their declarations.

## Troubleshooting

- `convex dev --once` fails when `convex/` is missing or empty: run `bunx or3-provider-convex init` first.
- Startup error `Convex URL must use HTTPS`: set `OR3_CONVEX_ALLOW_INSECURE_HTTP=true` only for intentionally `http://` local endpoints.
- Startup error `Missing Convex URL`: `VITE_CONVEX_URL` must be present when the Nuxt module evaluates (or `convex.url` in nuxt.config).
- Background jobs, notifications, and webhook storage fail closed without `CONVEX_SELF_HOSTED_ADMIN_KEY`; the rate-limit provider also fails closed.
- After upgrading the provider, run the provider init/update flow and deploy the
  generated Convex schema/functions before enabling background streaming; the
  lease and atomic-admission mutations must match the server adapter version.
- Background-job abort is poll-based (`checkJobAborted`); there is no in-process AbortController.
- Never hand-edit `convex/_generated/`; codegen regenerates it.
- `init --update` stops before changing files when a provider-owned file was customized.

## Runtime entrypoints

| File | Purpose |
|---|---|
| `src/module.ts` | Nuxt module entry — installs convex-nuxt, registers plugins |
| `src/runtime/plugins/convex-auth.client.ts` | Client plugin — Convex auth bridge (direct mode only) |
| `src/runtime/plugins/convex-sync.client.ts` | Client plugin — real-time sync (direct mode only) |
| `src/runtime/plugins/convex-storage.client.ts` | Client plugin — file upload/download via SSR endpoints |
| `src/runtime/server/plugins/register.ts` | Registers all Convex adapters into core registries |
| `src/runtime/server/sync/convex-sync-gateway-adapter.ts` | Server sync gateway adapter |
| `src/runtime/server/storage/convex-storage-gateway-adapter.ts` | Server storage gateway adapter |
| `src/runtime/server/auth/convex-auth-workspace-store.ts` | Workspace/user store |
| `src/runtime/server/admin/stores/convex-store.ts` | Admin workspace access/settings/user stores |
| `src/runtime/server/admin/adapters/sync-convex.ts` | Admin sync adapter (status + GC gating) |
| `src/runtime/server/admin/adapters/storage-convex.ts` | Admin storage adapter (blob GC) |
| `src/runtime/server/admin/deployment-admin-checker.ts` | Deployment health checker |
| `src/runtime/server/background-jobs/convex-provider.ts` | Background job provider |
| `src/runtime/server/rate-limit/convex-provider.ts` | Rate limit provider |
| `src/runtime/server/notifications/emit.ts` | Notification emitter |
| `src/runtime/server/mcp/convex-inbox-store.ts` | Cloud agent inbox adapter |
| `src/runtime/server/connect/convex-connect-store.ts` | OR3 Connect persistence adapter |
| `src/runtime/server/webhooks/convex-webhook-store.ts` | Webhook definition/delivery store |
| `src/runtime/server/utils/convex-client.ts` | Convex HTTP client factory (admin-authenticated) |
| `src/runtime/server/utils/convex-gateway.ts` | Gateway identity/client helpers (LRU-cached) |
| `src/runtime/server/utils/convex-transport.ts` | Transport retry + service-unavailable mapping |
| `src/runtime/server/utils/provider-compat.ts` | Legacy Clerk-only backend compatibility |
| `src/runtime/utils/convex-api.ts` | `anyApi` proxies and public/internal function contract names |
| `src/runtime/utils/sync-history-gc-policy.ts` | Fail-closed history GC policy gate (snapshot-v1) |
| `src/runtime/app/sync/convex-sync-provider.ts` | Client-side sync provider (direct mode) |
| `src/runtime/app/storage/convex-storage-provider.ts` | Client-side storage provider (SSR-endpoint based) |

### Private host settings

Security-sensitive workspace settings do not use the client-syncable `kv`
table. They live in `host_settings`, a workspace-scoped private table that is
excluded from sync push/pull, snapshots, and `change_log`. `sync.push` also
rejects reserved key families (`plugins.*`, `admin.guest_access.enabled`, and
`plugin:<id>:setup-values*`) so a workspace editor cannot even plant a copy in
`kv` for later code or migration to trust.

The workspace settings store implements
`compareAndSet(workspaceId, key, expectedValue, nextValue)` atomically. Bulk plugin rollout requires this operation for workspace enablement and reviewed permissions so a concurrent workspace choice is not overwritten. A `null`
expected value means the key must be absent; a conflict returns `false` without
overwriting it. The host uses this for concurrent plugin setup saves and
persistent AI spend reservations. A slow plugin write may outlive the HTTP
response: the host reports pending after eight seconds and keeps the plugin
lock until the atomic mutation settles.

Access model:

- The `hostSettings.*` functions are Convex-internal and accept only a trusted
  host-server identity (Convex admin key plus the `or3_server` marker), not
  ordinary client tokens. The OR3 host route stays the business authorization
  boundary, and workspace owners/editors never need deployment-admin
  membership to use plugins.
- The adapter fails closed when `CONVEX_SELF_HOSTED_ADMIN_KEY` is missing.
- The `admin` data functions and deployment grant lookup are internal. The host checks dashboard access, then Convex rechecks the grant and owner membership for workspace management. Deployment-wide operations require the super-admin identity. The signed Clerk enrollment mutation remains public and can grant only the authenticated subject.
- Deploy the matching administrator, storage and workspace templates together with the provider runtime. On a customized backend, review `init --update` conflicts. The deployed backend digest must match the rebuilt provider.

Legacy migration: `getLegacyWorkspaceSetting` lets the host inspect old `kv`
values, and the host policy decides what may be copied. User setup values and
the AI spend ledger (byte-for-byte, so an active window cannot reset) migrate;
plugin enablement, consent reviews, access policy, migration state, and guest
access are **not** copied — they must be re-established through trusted host
paths, with fresh approval where required.

For older or customized backends that cannot be adopted automatically, review
the provider templates and merge the following host-settings changes before
deploying. `init --update` refuses conflicting files before applying any update:

1. `schema.ts` — the `host_settings` table definition.
2. `sync.ts` — the reserved-key guard that blocks editor sync writes to
   `plugins.*`, `admin.guest_access.enabled`, and the `plugin:<id>:setup-values*`
   namespace. Without this merge, reserved KV writes stay enabled.
3. `admin.ts` — the deployment-admin settings bridge on private storage.
   Without this merge, admin settings still read/write the old client-writable
   `kv` table.
4. `workspaces.ts` — the `host_settings` cleanup in `deleteWorkspaceData`.
   Without this merge, hard-deleting a workspace retains its plugin
   configuration, consent reviews, and budget records.

Review each reported conflict against the bundled template and merge it
deliberately. Then use the automatic source launcher or the installed provider
`deploy` command before using the updated server adapter.


### Testing local changes in OR3 Chat

With this repository beside `or3-chat`, run `bun install` here once, then
`bun run dev:ssr` from Chat. Chat's dev wrapper rebuilds the local provider and
prints its selected path; restart it after provider edits. Missing repositories
or failed builds fall back to installed packages with a warning.
`OR3_LOCAL_PROVIDERS=false` disables local selection. Production builds use the
installed package, so local development does not publish these changes.

Manual runs of **Publish npm package** qualify the selected revision. To
publish the qualified tarball, push a `v<version>` tag matching `package.json`.

### Canonical compaction history reader (unreleased)

`canonicalChatHistory: 'v1'` calls the internal `sync.readChatHistory` service with the trusted execution actor and workspace. The service rechecks active membership, reads materialized rows, and pages the workspace/thread/canonical-order index. `chat_history_revisions` advances in applied chat writes so ancestor search continuation survives current-thread result writes and invalidates on source edits. The scaffold adds compacted/root/summary/provenance fields without rewriting legacy rows. No retained change log supplies history content. Workspace deletion also removes its canonical history revisions.

`bunx vitest run --config vitest.canonical-history.config.ts` runs the scaffold owner against committed current host history contracts. Its 54 cases pass locally and exercise materialized forward/backward keysets, bounds, foreign IDs, forged actors and revoked membership through the actual internal handler. Its existing storage fixture does not emulate deployed Convex validator/transaction isolation. Source types, module build and generated pack have separate evidence; deployed authorization/transactions, second-client reconciliation and released pins remain rollout gates. This compaction capability is not yet included in a published package.

The canonical-history qualification lane defaults to a sibling `../or3-chat` checkout. For an isolated host worktree, set `OR3_CANONICAL_HOST_ROOT=/absolute/path/to/or3-chat` before the command. Its contract-byte checks fail closed on uncommitted changes; this does not replace the pinned host fixture or certify deployed/released provider behavior.

## Workspace Files and Trash admission

Persistent Projects preserves opaque `or3:project-settings`, `or3:project-memory`, and `or3:project-source` posts, including complete JSON, metadata, and all original/extraction hash references. The project-aware `readChatHistory` scaffold resolves explicit and legacy project ownership within the authorized transaction and returns `project_ownership: resolved | conflict`. Ambiguous/malformed memberships refuse server admission. Rebuild the template pack and deploy the updated scaffold when upgrading; a host-only update cannot add this ownership check.

Canonical ownership reads verify explicit project pointers against live projects
in the same workspace. A missing, deleted, or foreign owner releases the chat
without falling back to old folder memberships, matching browser ownership
resolution when project deletion and chat detachment sync out of order. Legacy
membership reads also trim entry IDs and normalize chat-kind case/whitespace
like the browser, so these projects cannot bypass server execution policy.
Deploy the updated `sync.ts` scaffold to apply these corrections to an existing backend.

Current hosts refuse server tools and workflows without resolved canonical
ownership, including ordinary-looking chats with possible legacy memberships.
Upgrade the provider and deploy its ownership-aware scaffold before retrying.

Version 0.0.12 declares `projectOwnership: 'v1'` on the canonical-history adapter. Deploy the updated sync scaffold before enabling server execution with this version; the runtime marker alone cannot upgrade an existing backend. Projects qualification: `OR3_CANONICAL_HOST_ROOT=/absolute/path/to/or3-chat bun x vitest run src/runtime/__tests__/convex-snapshot-contract.test.ts`, followed by the host's disposable deployed Convex cloud journey.

Updated direct and gateway transports send workspace_item_capability v1.
Deploy the matching sync.ts and workspaceItemCapability.ts templates before
using the updated runtime; older deployed argument validators reject the new
field. Use the documented init --update flow, review conflicts, and merge the
updated admission code into existing scaffold files before deployment. The
template pack must be rebuilt alongside the provider runtime. Do not use a
force reset of an existing backend as an upgrade shortcut.

The canonical mutation checks incoming and stored posts/projects before
applying catalog, logical Trash, or file-membership writes. Snapshot, pull and
watchChanges also reject readers that omit v1 when returning these semantics.
Gateway rejection becomes HTTP 426 with OR3_WORKSPACE_ITEM_UPDATE_REQUIRED;
direct clients receive the explicit Convex update error.

The source host exposes Files when an authorized session selects an adapter advertising workspace-item v1. Qualification against an official local Convex backend covers authenticated direct JWT calls and the Basic Auth gateway separately: schema/serialization, legacy admission, replay, catalog/Trash reference retention, native storage, viewer denial and revocation. The gateway was also exercised with filesystem storage. This is source qualification, not package publication or a live Clerk OAuth sign-in.

Deploy the updated schema and storage.ts alongside the sync templates. file_meta.storage_id is an opaque provider-owned string, permitting filesystem/S3 identifiers. Native Convex storage operations require matching storage_provider_id ownership; viewers may read but cannot reserve, upload, commit, cancel, delete or run GC. Runtime/template publication remains a separate step.

## Coordinated storage deletion

Deploy the updated schema, storage.ts, sync.ts, storageDeletion.ts and workspace cleanup together. Native deletion/GC writes a private storage_deletion_claims barrier in the same mutation as physical deletion; sync metadata/reference creation honors it. Verified upload commits alone release a hash claim. Stale native storage IDs are rejected even after re-upload, including legacy metadata with a missing or empty storage provider ID. Claims persist until verified re-upload or workspace purge, independently of sync history retention. The runtime probes storage.deletionCapability and refuses cleanup against older scaffolds. The host additionally requires a matching storage/sync deletion-coordination declaration. Filesystem storage remains fail closed because it cannot join the canonical Convex transaction.

For open registration, `getOrCreateUser` uses the atomic `workspaces.ensure` result. The current template sets `firstWorkspace` only when it inserts the auth account. The provider reports that result as `createdUser` so concurrent first requests emit a single signup event.

## Instance signup invitations

The updated host distinguishes signup invites from existing team invites. Signup invites create a private workspace for the recipient. A team invite also grants the chosen role in the shared workspace. When someone joins from a link or registration form, their first chat opens in their private workspace. They can select the joined team from the workspace switcher. This requires the updated host and rebuilt provider artifacts, rather than the existing published release alone.

Signup invite functions are trusted internal Convex functions called through the existing SSR bridge. One mutation creates the canonical user/mapping/private workspace/owner membership/active pointer/receipt; same-identity replay performs no writes. Deploy matching updated backend functions with the rebuilt provider. Missing functions fail explicitly; existing backend digest/version guards remain in force. Millisecond history pages omit hashes, cap at 100 rows, and retain terminal receipts for 90 days with cleanup capped at 100 per create/list call. Transaction qualification uses the disposable backend lifecycle harness in signup mode.

Signup email uniqueness uses `users.normalized_email` and its index. After deploying the matching schema/functions, the SSR provider automatically backfills legacy users in transactions of at most 100 rows before creating, validating, or accepting a signup invitation. Progress persists between calls and resumes after an interruption. The first call on a large installation may take longer; retries keep completed work. Acceptance refuses while any legacy rows remain unindexed. All built-in user creation paths maintain the index, including users without an email; custom writers must also set `normalized_email` to the trimmed lowercase email, or `''` when absent. The lifecycle harness verifies migration and signup with 33,000 legacy users, including mixed-case duplicate rejection.

Invalid signup-invite history cursors return HTTP 400 (`Invalid invite cursor`) through a structured backend error. Other backend failures retain their server/service error behavior. The signup lifecycle harness verifies the host HTTP response and valid page continuation against a disposable Convex backend.

## Provider parity updates

The Convex provider now persists encrypted plugin connections and their test
results in private `plugin_connections` and `plugin_connection_tests` tables.
Owner/workspace listings, insert-only identities, revision compare-and-swap,
and rejection of stale test results match the SQLite store. These functions
are internal and require the server's Convex admin key. Credentials remain
ciphertext; the host's `OR3_PLUGIN_CONNECTION_SECRET` stays outside Convex.
Removing a workspace also removes its connection records and test evidence.
Deploy the updated schema, `pluginConnections.ts`, and `workspaces.ts` together.

Selecting Convex for background jobs or rate limits alone now performs the same
startup URL and backend compatibility checks as selecting it for sync/storage.
Convex URLs must be HTTP(S) endpoints without embedded credentials; local HTTP
still requires `OR3_CONVEX_ALLOW_INSECURE_HTTP=true`. Durable rate limits reject
missing credentials, invalid policies, and backend failures; they no longer
switch to process-local memory during an outage. Select the host's `memory`
rate-limit provider explicitly when process-local limits are intended.

Chat jobs preserve the committed text and reasoning when a worker loses its lease
after a model dispatch. The existing Continue action can extend the saved prefix.
An active worker settles a Stop request after cancelling its upstream reader.
Canonical admission and finalization receipts identify completed requests after
job retention expires. Admission and worker claims enforce per-workspace capacity
alongside the global and per-user limits. Set `OR3_BACKGROUND_MAX_JOBS_PER_WORKSPACE`
in OR3 Chat to change the default of 10.
Deploy the matching Convex schema and backend functions with the provider update.

Leased progress writes stop on a cancellation request, even while the job is
still streaming. The adapter checks cancellation after a rejected leased write
to distinguish an abort from a superseded lease.

Background jobs also implement owner-scoped lookup by admission idempotency
key, allowing the host to recover an admitted job when the original response
was lost. Deploy the updated `backgroundJobs.ts` before using this recovery.

The sync adapter advertises `retainedStorageMetadata: 'v1'` and supports bounded
`retained_metadata` pages of deleted materialized file metadata. This is
read-only accounting, independent of sync-history retention, and does not grant
permission to delete physical objects. Convex stores delete-before-put records
as tombstones rather than fabricated zero-size file metadata; only actual
materialized file records appear in these pages.

A native upload commit can safely retry its exact consumed receipt without
writing history again. Workspace, user, normalized hash, MIME type, size,
provider and storage ID must match; cancelled intents and changed receipts
remain rejected. Deploy the updated schema and `storage.ts` to enable this.

`bun scripts/test/provider-parity.mjs <cached-convex-local-backend> <host-source>
<evidence-dir>` runs these contracts against a disposable localhost backend and
writes `provider-parity.json`. It verifies owner-scoped admission recovery,
concurrent durable rate limiting,
invalid/missing configuration and outages, retained metadata pagination,
native upload retries, durable connection CAS/evidence, internal-only access,
and workspace cleanup. It never accepts a production deployment URL.

The provider forwards the host archive signal to storage. Updated hosts allow 120 seconds to connect and another 120 seconds per pending read, pausing the timer while the client accepts the previous chunk. Older hosts without that signal keep the two-minute total timeout.

Workspace archives include retained Trash originals through the server-only
`sync:backupSnapshot` and `storage:getBackupFileUrl` functions. Normal sync still
returns tombstones and ordinary downloads still refuse Trash. Backup reads
require current membership and the snapshot's exact workspace, hash and storage
ID, recheck access after opening the stream, and never delete or modify an
original or upload intent. Missing, replaced or unavailable originals fail the
archive instead of producing a successful partial backup. Native URLs stay on
the server. Update the provider artifact and deploy the matching schema, sync,
storage and snapshot templates together; older runtimes/backends fail closed.
No new environment variable or dashboard setting is required. The disposable
parity command above also writes `trash-backup.json`, proving checksummed Trash
bytes in the real host archive and unchanged source and unfinished upload state.

Native upload commits preserve snapshot preimages, so a re-upload between archive
pages cannot silently omit the original metadata at the frozen watermark. If the
selected original is no longer available, export fails instead of completing an
incomplete archive. Restore advances destination revisions, verifies each write
was applied, and preserves Trash through explicit soft-delete operations.
Native writes advance beyond the current record and retained tombstone revisions,
so fresh backups select the latest committed original even after synced edits or
rapid reuploads. The parity receipt `concurrent-backup.json` verifies frozen and
fresh snapshots, exact original bytes, and reupload after permanent deletion.

### Short signup codes

New signup invitations use eight random characters (shown as `K7MP-4X9Q`) and retain clickable invite links. Lowercase, spaces, and an optional dash are accepted. The host hashes codes with HMAC using `OR3_AUTH_INVITE_TOKEN_SECRET`, shares a 20/minute/IP lookup limit across invitation entry points, and preserves email binding, expiry, revocation, and atomic single use. Previously issued signed links remain supported. Codes and hashes are omitted from invitation history.

`findSignupInviteByTokenHash` is a trusted-server internal query using the existing `by_token_hash` index. Deploy the matching rebuilt backend templates with the provider before using short codes; no schema change is required. Public and provider-only callers cannot look up invitation emails.

Run the disposable backend qualification with `bun --tsconfig-override ./tsconfig.json scripts/test/backend-lifecycle.mjs ...` so host and provider imports resolve the same Nuxt shim. The signup mode verifies pending hash lookup, consumed-code refusal, atomic provisioning, and transport behavior, and writes a repeatable JSON receipt.

## Dashboard restart drain accounting

The background provider implements `getShutdownBlockerCount`: streaming jobs
(including browser-tool handoffs and workflows), pending admission and terminal
history delivery prevent replacement. Database failures propagate so the host
cancels preparation and restores admission rather than treating failure as idle.
Deploy the matching generated backend along with the rebuilt provider. The
internal query checks indexed bucket existence in one transaction, reading at
most one record per bucket to avoid large-snapshot read limits; its count may
be a lower bound, but zero means no blockers. A missing backend function fails
closed. With the host's explicit persisted-delegation option, indexed lease
deadlines let saved waits and unleased terminal deliveries survive restart.
Ordinary jobs and live or incomplete leases still block it. Existing jobs
without a marker retain conservative behavior. Dashboard restarts never
deploy backend changes.

History delivery and cleanup also stop at a per-bucket byte budget, while keeping
the existing row caps for small jobs. This prevents large retained snapshots
from exhausting a maintenance transaction before history can recover. The
provider requires Convex SDK 1.31.7 or newer for its native size accounting.

## Cost-conscious storage and sync

Deploy the matching schema and all updated templates together. New tables
`retained_storage`, `storage_usage` and `background_job_controls`, the upload-intent
expiry index, `storageUsage.ts`, `sync:watchVersion`, and
`backgroundJobs:getControl` are required by these runtime optimizations.

Upload admission uses a transactional retained-hash ledger and aggregate usage
instead of scanning the entire file catalog. Initialization processes 200 rows
per mutation, with bounded progress per request and retryable 503 while more
pages remain. A configured quota requires the `retained-v1` backend handshake;
old templates cannot silently bypass it. Trash and logical metadata deletion
remain charged. Verified coordinated deletion and GC release the charge only after the last
metadata alias is removed; restores of the same hash do not double-charge.
The private ledger records actual metadata keys, including legacy hash casing
and metadata synced directly into Trash, so alias removal cannot release space early.
Uploads larger than their retained size reserve the difference. Verified native
commits replace understated historical sizes with the actual object size.
Configure the host's `OR3_STORAGE_WORKSPACE_QUOTA_BYTES` explicitly (unlimited by
default). This bounds admission accounting, not all physical objects or egress.

Optional presign-download `verify_content` uses `_storage`'s actual SHA-256 and
size to prove redundancy without downloading the original into the browser.
The ordinary download still verifies received bytes and retains live auth checks.

Gateway sync watches only the workspace version counter through a shared
server-only Convex reactive client. Content-free hints wake ordinary authorized
pulls; the host retains its polling fallback and one-minute safety pulls. The
client closes when its last listener leaves. Hosts billing long HTTP request
duration should compare SSE duration costs with saved polling invocations.

Background writes maintain small owner-scoped job controls with a monotonic
progress revision. Local stream viewers and abort checks avoid reading accumulated
text; remote viewers fetch full snapshots only when the revision changes. The
existing viewer polling cadence and terminal snapshot recovery remain intact;
progress mutations already enforce abort and lease ownership atomically. Legacy
jobs retain the safe full-record fallback.

## Enrollment and native object ownership

The host admits new canonical accounts after enforcing registration policy.
Public `workspaces.ensure` may maintain an already admitted account, but only
the trusted server bridge can create its user/auth-account mapping and supply
its verified email. Public `workspaces.create` requires an existing mapping.
A direct Convex identity token alone cannot enroll a new account.

Native object ownership comes from the persisted consumed upload receipt,
scoped to the workspace and normalized content hash. Sync cannot introduce
another workspace's native storage ID, including in deleted metadata. Commit
refuses an ID already owned or referenced by another workspace. Physical
single-object deletion and GC require that same receipt; expired authorization
windows do not erase ownership. Legacy originals without a receipt remain
readable but cannot be physically collected or republished through sync with
that ID; re-upload through the normal host gateway to establish a verified
receipt. No automatic metadata-based ownership backfill is performed.

Deploy the matching backend templates, including the storage-ID indexes on
`file_meta` and `upload_intents`, with the rebuilt provider. Host-only changes
do not secure the public functions of an older deployed backend.

Background request-usage measurements preserve optional cost, cached and reasoning
token counts, and running totals from the host. Malformed optional fields are
discarded without rejecting an otherwise complete measurement.

Provider `0.0.26` returns structured validation, authorization, conflict, and supersession errors from background history mutations. The gateway preserves those codes while leaving unknown transport failures retryable. Apply updated Convex templates when upgrading the provider.

The sync gateway retains complete background tool results in immutable workspace
KV chunks through the internal `sync:retainChatToolResult` and
`sync:readChatToolResult` functions. Apply the matching updated backend templates
with the provider. Retention authorizes the live admitted generation and commits
chunks plus contiguous UUID-stamped sync changes atomically; identical retries
allocate no versions. Deleted/conflicting chunks and superseded generations are
rejected. With the updated host, all nonempty results use bounded transcript
references, leaving the assistant response budget available for its answer.
Full results remain available for sync, reload and model replay, within the existing
256 KiB per-result limit.

### Snapshot retry and corrupt history

Snapshot continuation responses are persisted as bounded UTF-8 chunks until the
one-hour session expiry. Repeating the same token and page size returns the same
page during concurrent writes; authorization, table/mode and capability checks
still run on every request. Maintenance removes expired page chunks within the
shared transaction read budget. Workspace deletion schedules a separate bounded
purge for its cached pages. Deploy the scaffold to install the additive
`sync_snapshot_pages` table.

Version 0.0.27 implements `unavailableRecords: 'v1'` and
`historyIncarnation: 'v1'` in gateway and direct modes. Deploy matching templates
and initialize history before activating the matching host/browser. The package
upgrade does not qualify an already deployed older backend.

`sync.pullChecked` is a **mutation**: classification and durable evidence commit before a
cursor or marker is returned. The old `sync.pull` query returns an explicit
structured 426 update requirement. Reactive `watchChanges` queries carry only
`{historyIncarnation, version}`; direct delivery pulls checked pages and awaits
`onPage` before advancing. Both protocols require `history_incarnation_capability:
'incarnation-v1'`, `unavailable_record_capability: 'unavailable-v1'` and the expected
`history_incarnation` outside operation fingerprints. Incapable callers receive
structured `OR3_SYNC_UPDATE_REQUIRED` / 426 data. Unbound pull returns an empty
snapshot-required envelope; old-history push/ACK rejects with structured
`OR3_SYNC_HISTORY_CHANGED` / 409 before receipt lookup or mutation.

Malformed stored envelopes/payloads become exact host unavailable markers.
Healthy entries and markers share count/byte limits and complete coverage.
Untrustworthy identity/order/version still fails the operation. Unknown-owner
notification evidence stays private. Historical `fork_reason: null` is losslessly
omitted on wire reads without changing storage/revisions/fingerprints; absent
legacy revisions retain the existing baseline, while explicitly invalid stored
revisions are contained.

`sync_unavailable_records` stores bounded metadata/provenance and resolution.
`sync_unavailable_sources` stores original Convex user fields without a wrapper,
so the original 1 MiB document/depth ceiling still applies; the header preserves
the original system ID/time. Originals are copied as native Convex values,
including bytes/Int64/nonfinite numbers, rather than expanding them into escaped
JSON for persistence. Neither table is collected by log GC, snapshot expiry,
workspace removal or history reset. Deduplication includes history and the exact
source revision. Ordinary read budgets remain 10 MiB / 4,000 documents with 6 MiB
reserved for bounded metadata/point reads. Storage failures reject coverage.

Privileged operator actions are `sync.unavailable.inspect`, `.export`,
`.revalidate`, `.repair` through the existing provider-admin API. Inspect accepts
`cursor` and returns 25 bounded summaries. Other actions require `evidenceRef`;
export also requires integer `chunk` and returns at most 32,768 bytes of
`convex-json-utf8` plus `chunks`. Concatenate chunks, UTF-8 decode, JSON parse and
use `jsonToConvex` from `convex/values` to reconstruct original values. Revalidate
reports the current canonical defect/status. Repair requires `historyIncarnation`
and explicit `replacement` (or `operation:'delete'`); it authorizes the current
workspace and commits a fresh UUID, strictly winning safe clock, normal writer
transaction/server version and resolution atomically. A newer winner marks old
evidence superseded; invalid/exhausted clocks require explicit offline recovery.
Old-history evidence remains exportable but cannot authorize new-history repair.

### Stored-record push holds

Push negotiates the separate `stored_record_capability: 'stored-record-v1'`
(host `storedRecordCapability`) before returning `STORED_RECORD_UNAVAILABLE`.
The gateway forwards the caller's capability; it never upgrades an old client.
The matched direct provider advertises support. An affected unsupported batch
receives structured 426 `OR3_SYNC_UPDATE_REQUIRED` with
`requiredCapability:'stored-record-v1'`, with no committed batch writes.

Receipt, current winner, revision and notification-owner defects are classified
before version allocation. Supported affected ops return only
`{opId,success:false,errorCode:'STORED_RECORD_UNAVAILABLE',evidenceRef,error}`;
the fixed error contains no stored content, and healthy siblings commit. Export
the reference with the existing privileged `.export` action: its `intent` is the
exact submitted operation, and `evidence_ref` links to the separately retained
original source. Repeated requests deduplicate both records. Evidence survives
GC, snapshot expiry and reset. Hold the original local UUID/intent for manual
recovery; do not automatically retry, re-ID or report replay success. Other-user
notification owners are denied without returning their content or references.
Storage/evidence failures still roll back the entire mutation.

A valid winning replacement can replace a malformed older payload only after
its original is retained and its ordering validated. Complete-record puts do not
parse obsolete stored attachment JSON. Invalid ordering needs explicit offline
recovery. Push reserves 12 MiB of worst-case point-read work before each op from
a 14 MiB budget, conservatively charging repeated reads/preimages and submitted
bytes. Remaining ops receive retryable `RATE_LIMITED` results, without version
allocation, rather than overflowing a transaction or fabricating a hold. Near-
1 MiB poison documents therefore make bounded progress over multiple requests.

### History initialization and managed replacement

History is deployment-wide, not per workspace. After the first matching schema
upgrade, explicitly call admin-only `syncHistory:initialize` with one fresh UUID,
then repeat `syncHistory:finishReplacement` with the returned `attemptId` until
`ready:true`. This is a one-time migration: repeated initialization preserves an
existing token. First initialization invalidates only pre-contract snapshot
sessions/cached pages/device ACKs; canonical rows, logs, receipt fingerprints,
counters, tombstones and unavailable evidence are preserved. It does not prove
continuity for old browsers. Ordinary reads, deploys, restarts, repairs, backup capture and GC
never mint/rotate one. Missing/invalid initialized state fails closed.

A **database replacement** means importing/restoring the complete deployment's
application tables (including restored sync metadata/evidence), or replacing a
self-hosted deployment's complete database plus matching object-storage snapshot.
A restored deployment must be an **isolated candidate**: stop application,
background and maintenance writers; drain old handlers and close watchers;
prevent direct clients/gateway access and scheduled writers until the replacement
gate completes. `convex deploy`, function/schema pushes and ordinary process
restarts are code/runtime changes, not database replacements. Do not run reset
as an ordinary deploy hook. Hot imports into a serving deployment and partial-workspace
restores are unsupported. Preserve and pin a checksum-verified pre-replacement
backup, including any unresolved evidence; reset never merges/discards it.

The provider supplies `scripts/history.mjs`, shipped in the package. Use the
exact matching package and set target `CONVEX_SELF_HOSTED_URL` (or `CONVEX_URL`),
its admin/deploy key, `OR3_CONVEX_BACKUP_SHA256` and
`OR3_CONVEX_TEMPLATE_DIGEST`. Keep the journal **outside** all replaced data and
archived configuration:

```sh
node node_modules/or3-provider-convex/scripts/history.mjs prepare /external/new-attempt.json
# Import the authenticated complete backup into the isolated candidate.
node node_modules/or3-provider-convex/scripts/history.mjs complete /external/new-attempt.json
```

`prepare` exclusively creates/fsyncs a new attempt and UUID before extraction.
`complete` verifies the exact template, fsyncs resetting state, fences all sync
endpoints, drains all snapshot headers/cached pages/device ACKs in bounded
transactions, then atomically installs the token and opens the provider gate.
It verifies and fsyncs completion; a retry reconciles the same stopped candidate.
A new extraction, repeated restore, rollback or safety recovery always uses a
**fresh journal path/attempt**. Never reuse a completed attempt for restored
bytes. Once candidate startup might have served, never automatically restore
older bytes. Only then release the isolated candidate to compatible writers.
Keep the prior deployment/safety backup until post-startup acceptance.

Canonical rows, tombstones, logs/counters and evidence survive rotation. No
numeric floor/counter bump is invented. Tokens include incarnation, so restored
pre-reset snapshot tokens reject even under the new request token. Evidence at
reused versions has separate provenance. Explicit resets remain admin-only;
incarnation grants no workspace access.

Qualification uses an official disposable local backend, real snapshot table
imports, interrupted reset reconciliation, exact repeated restoration, both
shipped HTTP readers, poison/repair/GC cases and C1 large-record bounds. The cached
2026-09-21 local backend rejects its own whole ZIP export at
`retained_storage/generated_schema`; the lifecycle fixture therefore imports
unchanged `documents.jsonl` archive members through its supported table API.
That fixture precedes byte-valued cache fixtures because this backend's standalone
JSONL importer also lacks generated-schema byte conversion. The authenticated
archive is never rewritten. These are local backend import limitations, not a
claim of hosted Convex import/browser sign-in/deployment certification. Real
production restore tooling must support the exact snapshot value codecs and
storage bytes; provider reset does not itself extract or certify a backup.

CI and tag qualification check out the exact host commit recorded in
`templates/convex/syncContract/source.json` and compare every generated validator
with that original source after module-path spelling changes. Updating only the
generated manifest hash cannot bless a weaker validator. The referenced host
commit must be available remotely before release qualification can pass.

The disposable sync-hardening harness additionally qualifies upgrades from the
exact published 0.0.26 template pack when `OR3_CONVEX_UPGRADE_PACK` points to its
`templates/convex.pack.json.gz`. It verifies the pack digest, deploys that backend,
commits legacy rows/receipts, then deploys the candidate and checks exact replay.
Release CI supplies this fixture and retains the upgrade receipt artifact.

Replacement import details: Convex `import --replace` affects only included
tables, while `--replace-all` also clears schema tables omitted from the archive.
Use an authenticated complete snapshot with matching storage, never infer full
replacement from a successful partial import. The helper resets sync identity;
it does not isolate hosted traffic, stop scheduled writers, extract storage, or
certify the archive. Hosted replacement remains unqualified until those external
controls and exact import codecs are demonstrated. See the official
[import guide](https://docs.convex.dev/database/import-export/import) and
[CLI reference](https://docs.convex.dev/cli/reference/import).

### Files and Projects folders

On OR3 Chat hosts that support Files and Projects folders, this provider syncs folder names and item locations as ordinary workspace KV records.

## Workspace signup templates

The provider stores private template publication and setup records for OR3 workspace signup templates. OR3 Chat also uses this store for the site default selected under **Admin → Workspaces** and for each new workspace’s pending setup. The host checks the approved publication revision and sharing status before assigning a copy. The current owner can resume setup using the same workspace assignment and lease. Initial settings use the provider’s atomic compare-and-set to preserve existing choices on retry. Deploy the updated Convex scaffold to enable template records and native template image storage.

## Chat attachments

Compatible OR3 Chat hosts can use `readChatAttachment` for live SHA-256 images
and PDFs. The adapter resolves the current user and workspace, checks the live
storage ID before and after fetching the original, and keeps the native URL
server-side. This uses the existing internal `storage.getFileUrl` query.
The host verifies canonical metadata, length and digest before model dispatch.
An older installed adapter without this method continues to use inline requests.

### Sync history continuity

Change-log cleanup rechecks the oldest retained version on every page and stops at the first recent or unacknowledged entry. Checked pulls verify physical versions before filtering tables or private notifications. Missing versions trigger snapshot recovery at the original cursor. Deploy the matching backend templates to apply these checks.

A delete must win against both the materialized row and its tombstone before starting a new retention interval. A winning delete that precedes the first put creates a tombstone. Losing operations and retries report the current winner without renewing retention.

Direct subscriptions forward watch and checked-pull failures to the host’s `onError` handler for recovery. Late callbacks from a disposed watch are ignored. A failed local page acknowledgement leaves the cursor unchanged.

### Explorer folders

The gateway checks the selected workspace and deployed backend for Explorer v1. Updated direct and gateway clients can synchronize folder and placement posts. Older clients receive an update request before reading or writing folder records, including deletions and cached snapshot pages. The backend verifies placement IDs, folder names and immutable scope. Restore archives containing folders only after deploying the matching templates.

### Background history delivery

When admission finishes, the job owner’s current status determines the next phase within the Convex mutation. A stopped or failed job goes directly to pending finalization. A late admission response cannot reopen a settled job.

Failed admission or finalization retries use a durable indexed deadline. The minimum delay is 15 seconds, or 30 seconds for delegated recovery, and a longer host delay wins. Older jobs without deadlines remain eligible. Changing phase starts a fresh retry window.

### Document previews

The gateway can read a live document preview for the signed-in workspace member. A single internal query checks membership and the winning record, excludes Trash, and returns up to 200 title characters and 900 characters of paragraph or heading text. Embedded files and nested nodes are omitted. It creates no sync or snapshot state.

### Delegated generation history

The gateway advertises `delegationTerminalHistory: 'v1'`. The finalization transaction checks the expected workspace revision and any requirement that the parent thread still be unavailable. A changed precondition requests a retry without writing a receipt. Once committed, the same terminal payload replays even if these conditions change. A deleted thread settles as superseded.
