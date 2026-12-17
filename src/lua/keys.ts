/**
 * Lua mirror of `src/keys.ts`. Prepend it to a script and call
 * `K.init(prefix)` first; every key name a script builds comes from here.
 * Scripts build key names from the prefix (passed in ARGV) instead of
 * declaring them in KEYS: the World requires a single Redis primary (D4),
 * where that is allowed.
 *
 * `test/keys.test.ts` checks every function here against `createKeys`.
 */
export const LUA_KEYS = `
local K = {}
function K.init(prefix) K.p = prefix end
function K.receipt(id) return K.p .. ':receipt:' .. id end
local function K_run_base(runId) return K.p .. ':{' .. runId .. '}' end
function K.run(runId) return K_run_base(runId) .. ':run' end
function K.events(runId) return K_run_base(runId) .. ':ev' end
function K.eventData(runId) return K_run_base(runId) .. ':evd' end
function K.correlation(runId, correlationId) return K_run_base(runId) .. ':corr:' .. correlationId end
function K.created(runId) return K_run_base(runId) .. ':created' end
function K.step(runId, stepId) return K_run_base(runId) .. ':step:' .. stepId end
function K.steps(runId) return K_run_base(runId) .. ':steps' end
function K.wait(runId, waitId) return K_run_base(runId) .. ':wait:' .. waitId end
function K.waits(runId) return K_run_base(runId) .. ':waits' end
function K.hook(runId, hookId) return K_run_base(runId) .. ':hook:' .. hookId end
function K.runHooks(runId) return K_run_base(runId) .. ':hooks' end
function K.resume(runId, resumeId) return K_run_base(runId) .. ':resume:' .. resumeId end
function K.claimed(runId, hookId) return K_run_base(runId) .. ':claimed:' .. hookId end
function K.snapshot(runId) return K_run_base(runId) .. ':snapshot' end
function K.runStreams(runId) return K_run_base(runId) .. ':streams' end
function K.orchestration(runId) return K_run_base(runId) .. ':orch' end
function K.runCleanup(runId) return K_run_base(runId) .. ':cleanup' end
function K.runPurge(runId) return K_run_base(runId) .. ':purge' end
function K.runMessages(runId) return K_run_base(runId) .. ':msgs' end
function K.runResumes(runId) return K_run_base(runId) .. ':resumes' end
function K.runs() return K.p .. ':runs' end
function K.runsByStatus(status) return K.p .. ':runs:s:' .. status end
function K.runsByName(workflowName) return K.p .. ':runs:n:' .. workflowName end
function K.runsByNameStatus(workflowName, status) return K.p .. ':runs:ns:' .. status .. ':' .. workflowName end
function K.hooks() return K.p .. ':hooks' end
function K.hookId(hookId) return K.p .. ':hook-id:' .. hookId end
function K.hookToken(token) return K.p .. ':hook-token:' .. token end
function K.startHook(runId) return K.p .. ':start-hook:' .. runId end
function K.hookExpiry() return K.p .. ':hook-expiry' end
function K.runCleanups() return K.p .. ':run-cleanup' end
function K.purgeBackfill() return K.p .. ':purge-backfill' end
function K.runPurges() return K.p .. ':run-purge' end
function K.hookBackfill() return K.p .. ':hook-backfill' end
function K.retentionOn() return K.p .. ':retention-on' end
function K.runsFinished() return K.p .. ':run-finished' end
function K.runsKept() return K.p .. ':run-kept' end
function K.runsDeferred() return K.p .. ':run-deferred' end
function K.runsDeleting() return K.p .. ':run-deleting' end
function K.finishedBackfill() return K.p .. ':finished-backfill' end
function K.streamChunks(name) return K.p .. ':stream:{' .. name .. '}:chunks' end
function K.streamMeta(name) return K.p .. ':stream:{' .. name .. '}:meta' end
function K.rate(key) return K.p .. ':rate:' .. key end
function K.queueMessage(messageId) return K.p .. ':q:msg:' .. messageId end
function K.queueDue() return K.p .. ':q:due' end
function K.queueDueByPrefix(p) return K.p .. ':q:due:' .. p end
function K.queueDueByDeployment(d) return K.p .. ':q:dd:' .. d end
function K.queueDueByDeploymentPrefix(d, p) return K.p .. ':q:dd:' .. d .. ':' .. p end
function K.queueRepairCursor() return K.p .. ':q:repair' end
function K.queueRecovery() return K.p .. ':q:recovery' end
function K.queueInflight() return K.p .. ':q:inflight' end
function K.queueGateDrains() return K.p .. ':q:drains' end
function K.queueGate(runId) return K.p .. ':q:gate:' .. runId end
function K.queueGateWaiting(runId) return K.p .. ':q:gate:' .. runId .. ':waiting' end
function K.queueIdempotency(key) return K.p .. ':q:idem:' .. key end
function K.queueParked() return K.p .. ':q:parked' end
function K.queueTargetHold(p) return K.p .. ':q:hold:' .. p end
function K.queueAuthKey() return K.p .. ':queue-auth-key' end
function K.wakeQueueChannel() return K.p .. ':wake:q' end
function K.wakeRunChannel(runId) return K.p .. ':wake:run:{' .. runId .. '}' end
function K.wakeStreamChannel(name) return K.p .. ':wake:stream:{' .. name .. '}' end
`;
