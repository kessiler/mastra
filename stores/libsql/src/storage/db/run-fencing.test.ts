import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createClient } from '@libsql/client';
import { MastraError } from '@mastra/core/error';
import type { MemoryStorage, RunFence, RunFenceScope, WorkflowsStorage } from '@mastra/core/storage';
import { isRunFenceConflictError, setRunFenceContext } from '@mastra/core/storage';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { resetConnectionsAfterBusy } from '../../shared/reset-after-busy-client';
import { WorkflowsLibSQL } from '../domains/workflows';
import { LibSQLStore } from '../index';
import type { SqliteClient, SqliteResultSet, SqliteTransaction } from './client';
import { isLockError } from './utils';

/**
 * A client that counts statements refused because the database is locked,
 * and can stop the next fenced write right after its fence check.
 *
 * It wraps its connections the way a store-owned local client is wrapped, so a
 * refused statement doesn't leave its pooled connection unable to commit.
 */
function instrumentedClient(url: string, busyTimeoutMs: number) {
  const inner = resetConnectionsAfterBusy(createClient({ url, timeout: busyTimeoutMs })) as unknown as SqliteClient;
  let pause: { reached: () => void; released: Promise<void> } | undefined;
  // Run a peer operation after the database has answered the read, before the writer sees it.
  // Cover both a standalone SELECT and a SELECT inside an interactive transaction (#33146).
  let afterRead: (() => Promise<unknown>) | undefined;
  let afterFence: (() => Promise<unknown>) | undefined;
  const onResult = async (result: SqliteResultSet) => {
    if (afterFence && result.columns.includes('generation') && result.columns.includes('ownerId')) {
      const run = afterFence;
      afterFence = undefined;
      await run();
    }
    if (afterRead && result.rows.length && (result.columns.includes('snapshot') || result.columns.includes('header'))) {
      const run = afterRead;
      afterRead = undefined;
      await run();
    }
    return result;
  };
  let lockedOut = 0;
  const refused = (error: unknown) => {
    if (isLockError(error)) lockedOut++;
  };

  const client: SqliteClient = {
    execute: statement => inner.execute(statement).then(onResult),
    batch: (statements, mode) => inner.batch(statements, mode),
    async transaction(mode) {
      let tx: SqliteTransaction;
      try {
        tx = await inner.transaction(mode);
      } catch (error) {
        refused(error);
        throw error;
      }
      let fenceChecked = false;
      return {
        async execute(statement) {
          if (fenceChecked && pause) {
            const { reached, released } = pause;
            pause = undefined;
            reached();
            await released;
          }
          const result = await tx.execute(statement).catch((error: unknown) => {
            refused(error);
            throw error;
          });
          fenceChecked = typeof statement !== 'string' && statement.sql.startsWith('SELECT generation, ownerId FROM');
          return onResult(result);
        },
        commit: () => tx.commit(),
        rollback: () => tx.rollback(),
        close: () => tx.close(),
        get closed() {
          return tx.closed;
        },
      };
    },
    close: () => inner.close(),
    get closed() {
      return inner.closed;
    },
    get protocol() {
      return inner.protocol;
    },
  };

  return {
    client,
    lockedOut: () => lockedOut,
    afterNextFenceRead(operation: () => Promise<unknown>) {
      afterFence = operation;
    },
    afterNextRunRead(operation: () => Promise<unknown>) {
      afterRead = operation;
    },
    /** Stops the next fenced write after its fence check; resolves once it has stopped there. */
    pauseAfterNextFenceCheck() {
      let release!: () => void;
      const released = new Promise<void>(resolve => (release = resolve));
      const reached = new Promise<void>(resolve => (pause = { reached: resolve, released }));
      return { reached, release };
    },
  };
}

/**
 * A takeover must wait for an interactive write. During an optimistic update
 * it can win between the read and the write, and the stale write must then fail.
 * Two stores with their own connections to one file stand in for two processes.
 * B's short busy timeout lets the tests observe lock retries without stalling.
 */
describe('LibSQL concurrent writes and run fencing', () => {
  const LEASE_MS = 30_000;
  let tmpDir: string;
  let a: ReturnType<typeof instrumentedClient>;
  let b: ReturnType<typeof instrumentedClient>;
  let storeA: LibSQLStore;
  let storeB: LibSQLStore;

  beforeAll(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'libsql-run-fencing-'));
    const url = `file:${path.join(tmpDir, 'run-fencing.db')}`;
    a = instrumentedClient(url, 5_000);
    b = instrumentedClient(url, 1);
    await a.client.execute('PRAGMA journal_mode=WAL');
    storeA = new LibSQLStore({ id: 'run-fence-a', client: a.client });
    storeB = new LibSQLStore({ id: 'run-fence-b', client: b.client, initialBackoffMs: 10, maxRetries: 20 });
    await storeA.init();
    await storeB.init();
  });

  afterAll(async () => {
    await Promise.all([storeA, storeB].map(store => store?.close().catch(() => {})));
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  function track<T>(promise: Promise<T>) {
    const state = { settled: false };
    const tracked = promise.finally(() => {
      state.settled = true;
    });
    return { promise: tracked, settled: () => state.settled };
  }

  /** Resolves true once B has been locked out of a write, or false if `settled()` turns true first. */
  async function bLockedOut(settled: () => boolean): Promise<boolean> {
    const before = b.lockedOut();
    const deadline = Date.now() + 2_000;
    while (Date.now() < deadline) {
      if (b.lockedOut() > before) return true;
      if (settled()) return false;
      await new Promise(resolve => setTimeout(resolve, 5));
    }
    throw new Error('B was neither locked out nor done within 2s');
  }

  async function expectFenceConflict(write: Promise<unknown>) {
    const error = await write.then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(isRunFenceConflictError(error)).toBe(true);
  }

  const snapshot = (runId: string, value: Record<string, unknown>) =>
    ({
      runId,
      status: 'running',
      value,
      context: {},
      activePaths: [],
      activeStepsPath: {},
      serializedStepGraph: [],
      suspendedPaths: {},
      waitingPaths: {},
      resumeLabels: {},
      timestamp: Date.now(),
    }) as any;

  async function startRun(storageVersion: 1 | 2) {
    const run = { workflowName: 'concurrent-write', runId: randomUUID() };
    const workflows = storeA.stores.workflows!;
    const initial = snapshot(run.runId, {});
    if (storageVersion === 2) {
      await workflows.appendWorkflowRunEntries({ ...run, header: initial, steps: {} });
    } else {
      await workflows.persistWorkflowSnapshot({ ...run, snapshot: initial });
    }
    return run;
  }

  // #33146: a slow worker must leave the database writable between requests.
  it.each(['results', 'v1 state', 'v2 state'])('allows an unrelated write while merging %s', async operation => {
    const workflows = storeA.stores.workflows!;
    const storageVersion = operation === 'v2 state' ? 2 : 1;
    const run = await startRun(storageVersion);

    await b.client.execute('CREATE TABLE IF NOT EXISTS probe (id TEXT PRIMARY KEY)');
    a.afterNextRunRead(async () => {
      // Assert here so the adapter can't retry a SQLITE_BUSY and mask the failure.
      await expect(b.client.execute({ sql: 'INSERT INTO probe VALUES (?)', args: [run.runId] })).resolves.toMatchObject(
        {
          rowsAffected: 1,
        },
      );
    });
    if (operation === 'results') {
      await workflows.updateWorkflowResults({
        ...run,
        stepId: 'step',
        requestContext: {},
        result: { status: 'success', payload: {}, output: 1, startedAt: 1, endedAt: 2 },
      });
    } else {
      await workflows.updateWorkflowState({ ...run, storageVersion, opts: { status: 'success' } });
    }
    const written = await b.client.execute({ sql: 'SELECT id FROM probe WHERE id = ?', args: [run.runId] });
    expect(written.rows).toHaveLength(1);
    expect(await storeB.stores.workflows!.loadWorkflowSnapshot(run)).toMatchObject(
      operation === 'results' ? { context: { step: { output: 1 } } } : { status: 'success' },
    );
  });

  it('merges foreach results committed between the snapshot read and write', async () => {
    const run = await startRun(1);
    const aWorkflows = storeA.stores.workflows!;
    const bWorkflows = storeB.stores.workflows!;
    const iteration = (index: number) => ({
      ...run,
      stepId: 'each',
      requestContext: { [index]: true },
      result: {
        status: 'success' as const,
        payload: {},
        startedAt: 1,
        endedAt: 2,
        output: index ? [null, 'b'] : ['a', null],
        metadata: { foreachNestedRunIds: { [index]: 'child-' + index } },
      },
    });
    a.afterNextRunRead(() => bWorkflows.updateWorkflowResults(iteration(1)));
    const context = await aWorkflows.updateWorkflowResults(iteration(0));
    expect(context.each).toMatchObject({
      output: ['a', 'b'],
      metadata: { foreachNestedRunIds: { 0: 'child-0', 1: 'child-1' } },
    });
    expect(await bWorkflows.loadWorkflowSnapshot(run)).toMatchObject({ context, requestContext: { 0: true, 1: true } });
  });

  // #33146: independent clients that immediately retry can collide on every round.
  it('keeps every foreach output when twelve workers finish together', async () => {
    const run = await startRun(1);
    const url = `file:${path.join(tmpDir, 'run-fencing.db')}`;
    const clients = Array.from({ length: 12 }, () => createClient({ url }));
    const outputs = clients.map((_, i) => `result-${i}`);
    try {
      const writes = await Promise.allSettled(
        clients.map((client, i) =>
          new WorkflowsLibSQL({ client }).updateWorkflowResults({
            ...run,
            stepId: 'each',
            requestContext: {},
            result: {
              status: 'success',
              payload: {},
              startedAt: 1,
              endedAt: 2,
              output: outputs.map((value, j) => (i === j ? value : null)),
            },
          }),
        ),
      );
      expect(writes.filter(write => write.status === 'rejected')).toEqual([]);
      const stored = await storeB.stores.workflows!.loadWorkflowSnapshot(run);
      expect(stored?.context.each).toMatchObject({ status: 'success', output: outputs });
    } finally {
      clients.forEach(client => client.close());
    }
  });

  it.each([1, 2] as const)('respects a cancellation that wins the race in v%i', async storageVersion => {
    const run = { ...(await startRun(storageVersion)), storageVersion };
    const workflows = storeA.stores.workflows!;
    a.afterNextRunRead(() => storeB.stores.workflows!.updateWorkflowState({ ...run, opts: { status: 'canceled' } }));
    const updated = await workflows.updateWorkflowState({
      ...run,
      opts: { expectedStatus: ['running'], status: 'success' },
    });
    expect(updated).toBeUndefined();
    expect((await workflows.loadWorkflowSnapshot(run))?.status).toBe('canceled');
  });

  it('returns steps appended while another worker patches a v2 header', async () => {
    const run = await startRun(2);
    a.afterNextRunRead(() =>
      storeB.stores.workflows!.appendWorkflowRunEntries({
        ...run,
        steps: { peer: { status: 'success', output: 42, payload: {}, startedAt: 1, endedAt: 2 } },
      }),
    );
    const updated = await storeA.stores.workflows!.updateWorkflowState({ ...run, opts: { status: 'success' } });
    expect(updated).toMatchObject({ status: 'success', context: { peer: { output: 42 } } });
    expect(await storeB.stores.workflows!.loadWorkflowSnapshot(run)).toEqual(updated);
  });

  it('keeps inherited v2 state when the parent is deleted during an update', async () => {
    const parent = await startRun(2);
    const child = { ...parent, runId: randomUUID() };
    const workflows = storeA.stores.workflows!;
    const version = await workflows.appendWorkflowRunEntries({ ...parent, steps: {}, state: { count: 42 } });
    await workflows.writeWorkflowRunCheckpoint({
      ...child,
      header: snapshot(child.runId, {}),
      steps: {},
      stateBase: { ...parent, seq: version!.lastSeq },
    });

    a.afterNextRunRead(() => storeB.stores.workflows!.deleteWorkflowRunById(parent));
    const updated = await workflows.updateWorkflowState({ ...child, opts: { status: 'success' } });
    expect(updated?.value).toEqual({ count: 42 });
    expect(await storeB.stores.workflows!.loadWorkflowSnapshot(child)).toEqual(updated);
  });

  it('rechecks the step guard when a peer starts the same step first', async () => {
    const run = await startRun(1);
    const start = (store: LibSQLStore, eventId: string) =>
      store.stores.workflows!.updateWorkflowResults({
        ...run,
        stepId: 'step',
        startGuard: { eventId },
        requestContext: { eventId },
        result: { status: 'running', startedAt: 1, payload: {}, metadata: { startedBy: eventId } },
      });
    a.afterNextRunRead(() => start(storeB, 'b'));
    await expect(start(storeA, 'a')).rejects.toMatchObject({ code: 'WORKFLOW_STEP_CONFLICT', reason: 'stale' });
    expect(await storeA.stores.workflows!.loadWorkflowSnapshot(run)).toMatchObject({
      context: { step: { metadata: { startedBy: 'b' } } },
      requestContext: { eventId: 'b' },
    });
  });

  // #33146: the new owner changes the run after A checked its claim but before A reads the run.
  it.each([1, 2] as const)('reports the lost fence before a status mismatch in v%i', async storageVersion => {
    const run = { ...(await startRun(storageVersion)), storageVersion };
    const claim = { runId: run.runId, ownerId: 'a', leaseMs: LEASE_MS };
    const workflows = storeA.stores.workflows!;
    const { record } = await workflows.claimRunOwnership(claim);
    a.afterNextFenceRead(async () => {
      const peer = storeB.stores.workflows!;
      const takeover = await peer.claimRunOwnership({ ...claim, ownerId: 'b', force: true });
      await peer.updateWorkflowState({ ...run, fence: takeover.record!, opts: { status: 'canceled' } });
    });
    await expectFenceConflict(
      workflows.updateWorkflowState({ ...run, fence: record!, opts: { expectedStatus: 'running', status: 'success' } }),
    );
    expect((await workflows.loadWorkflowSnapshot(run))?.status).toBe('canceled');
  });

  it('reports the lost fence before a step conflict with the new owner', async () => {
    const run = await startRun(1);
    const claim = { runId: run.runId, ownerId: 'a', leaseMs: LEASE_MS };
    const workflows = storeA.stores.workflows!;
    const { record } = await workflows.claimRunOwnership(claim);
    const start = (store: WorkflowsStorage, fence: RunFence, eventId: string) =>
      store.updateWorkflowResults({
        ...run,
        fence,
        stepId: 'step',
        startGuard: { eventId },
        requestContext: {},
        result: { status: 'running', payload: {}, startedAt: 1, metadata: { startedBy: eventId } },
      });
    a.afterNextFenceRead(async () => {
      const peer = storeB.stores.workflows!;
      const takeover = await peer.claimRunOwnership({ ...claim, ownerId: 'b', force: true });
      await start(peer, takeover.record!, 'b');
    });
    await expectFenceConflict(start(workflows, record!, 'a'));
    expect((await workflows.loadWorkflowSnapshot(run))?.context.step?.metadata?.startedBy).toBe('b');
  });

  it('rejects a step result if a peer took ownership during the merge', async () => {
    const run = await startRun(1);
    const workflows = storeA.stores.workflows!;
    const claim = { runId: run.runId, ownerId: 'a', leaseMs: LEASE_MS };
    const { record } = await workflows.claimRunOwnership(claim);
    a.afterNextRunRead(() => storeB.stores.workflows!.claimRunOwnership({ ...claim, ownerId: 'b', force: true }));
    await expectFenceConflict(
      workflows.updateWorkflowResults({
        ...run,
        stepId: 'step',
        requestContext: {},
        fence: record!,
        result: { status: 'success', payload: {}, output: 1, startedAt: 1, endedAt: 2 },
      }),
    );
    expect((await workflows.loadWorkflowSnapshot(run))?.context).toEqual({});
  });

  it('workflows: a forced claim waits for an interactive header update, and later writes are rejected', async () => {
    const workflowsA = (await storeA.getStore('workflows')) as WorkflowsStorage;
    const workflowsB = (await storeB.getStore('workflows')) as WorkflowsStorage;
    const workflowName = 'run-fence-race';
    const runId = randomUUID();

    const claimA = await workflowsA.claimRunOwnership({ runId, ownerId: 'a', leaseMs: LEASE_MS });
    expect(claimA.acquired).toBe(true);
    const fenceA: RunFence = { runId, generation: claimA.record!.generation, ownerId: 'a' };
    await workflowsA.appendWorkflowRunEntries({
      workflowName,
      runId,
      header: snapshot(runId, {}),
      steps: {},
      fence: fenceA,
    });

    // A passes its ownership check, then stops before writing.
    const pause = a.pauseAfterNextFenceCheck();
    const writeA = track(
      workflowsA.updateWorkflowRunHeader({ workflowName, runId, opts: { status: 'success' }, fence: fenceA }),
    );
    await pause.reached;

    // B's takeover has to wait for A's transaction. B reads the run as soon as
    // its claim returns, so the read shows whether A committed first.
    const claimB = track(
      workflowsB
        .claimRunOwnership({ runId, ownerId: 'b', leaseMs: LEASE_MS, force: true })
        .then(async claimed => ({ claimed, loaded: await workflowsB.loadWorkflowSnapshot({ workflowName, runId }) })),
    );
    expect(await bLockedOut(claimB.settled)).toBe(true);

    pause.release();
    await writeA.promise;
    const { claimed, loaded } = await claimB.promise;
    expect(claimed).toMatchObject({ acquired: true, record: { generation: fenceA.generation + 1, ownerId: 'b' } });

    // A's write landed before the takeover; nothing from A lands after it.
    expect(loaded?.status).toBe('success');
    await expectFenceConflict(
      workflowsA.persistWorkflowSnapshot({
        workflowName,
        runId,
        snapshot: snapshot(runId, { stale: true }),
        fence: fenceA,
      }),
    );
    expect((await workflowsB.loadWorkflowSnapshot({ workflowName, runId }))?.value).toEqual({});
  });

  // A writer that lost the run must learn so even when its value can't be serialized, as when the
  // fence was checked before serializing. A current writer gets the store's own error.
  it('workflows: a draft that cannot be serialized reports a stale fence first, and writes nothing', async () => {
    const workflowsA = (await storeA.getStore('workflows')) as WorkflowsStorage;
    const workflowName = 'run-fence-unserializable';
    const runId = randomUUID();
    await workflowsA.appendWorkflowRunEntries({ workflowName, runId, header: snapshot(runId, {}), steps: {} });
    const claim = async (ownerId: string): Promise<RunFence> => {
      const { record } = await workflowsA.claimRunOwnership({ runId, ownerId, leaseMs: LEASE_MS, force: true });
      return { runId, ownerId, generation: record!.generation };
    };
    const stale = await claim('a');
    const current = await claim('b');
    const stored = await workflowsA.loadWorkflowRunHeader({ workflowName, runId });
    const scopes = new AsyncLocalStorage<RunFenceScope | undefined>();
    const context = setRunFenceContext({ current: () => scopes.getStore(), run: (s, f) => scopes.run(s, f) });
    const draft = (fence: RunFence) =>
      context.run({ fenceFor: () => fence }, () =>
        workflowsA.appendWorkflowRunStateDraft({
          workflowName,
          runId,
          state: {
            value: {
              toJSON() {
                throw new Error('cannot serialize');
              },
            },
          },
        }),
      );

    await expectFenceConflict(draft(stale));
    await expect(draft(current)).rejects.toSatisfy(
      error => error instanceof MastraError && !isRunFenceConflictError(error),
    );
    expect((await workflowsA.loadWorkflowRunHeader({ workflowName, runId }))!.lastSeq).toBe(stored!.lastSeq);
  });

  it('memory: raising the fence waits for the in-flight write, and later writes are rejected', async () => {
    const memoryA = (await storeA.getStore('memory')) as MemoryStorage;
    const memoryB = (await storeB.getStore('memory')) as MemoryStorage;
    const runId = randomUUID();
    const threadId = randomUUID();
    const fenceA: RunFence = { runId, generation: 1, ownerId: 'a' };
    const fenceB: RunFence = { runId, generation: 2, ownerId: 'b' };

    expect(await memoryA.raiseRunFence(fenceA)).toBe(true);
    const now = new Date();
    await memoryA.saveThread({
      thread: { id: threadId, resourceId: 'resource', title: 'initial', metadata: {}, createdAt: now, updatedAt: now },
      fence: fenceA,
    });

    // A passes its fence check, then stops before writing.
    const pause = a.pauseAfterNextFenceCheck();
    const writeA = track(memoryA.updateThread({ id: threadId, title: 'from-a', fence: fenceA }));
    await pause.reached;

    // B's fence raise has to wait for A's transaction. B reads the thread as
    // soon as its raise returns, so the read shows whether A committed first.
    const raiseB = track(
      memoryB
        .raiseRunFence(fenceB)
        .then(async raised => ({ raised, thread: await memoryB.getThreadById({ threadId }) })),
    );
    expect(await bLockedOut(raiseB.settled)).toBe(true);

    pause.release();
    await writeA.promise;
    const { raised, thread } = await raiseB.promise;
    expect(raised).toBe(true);

    // A's write landed before the raise; nothing from A lands after it.
    expect(thread?.title).toBe('from-a');
    await expectFenceConflict(memoryA.updateThread({ id: threadId, title: 'stale', fence: fenceA }));
    expect((await memoryB.getThreadById({ threadId }))?.title).toBe('from-a');
  });
});
