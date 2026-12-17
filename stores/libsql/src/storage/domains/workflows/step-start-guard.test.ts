import { mkdtempSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createContinuedResultTransferTest, createWorkflowStepGuardTests } from '@internal/storage-test-utils';
import type { RecordedTransfers } from '@internal/storage-test-utils';
import { createClient } from '@libsql/client';
import type { Client } from '@libsql/client';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { LibSQLStore } from '../../index';

// COR-1596: independent workers must not replace a committed occurrence with a stale delivery.
// Two stores on one database file, as workers share one database: each holds its own
// connection, so the database must enforce the guards across independent write queues.
describe('LibSQL workflow occurrence guards', () => {
  const dir = mkdtempSync(join(tmpdir(), 'mastra-step-guard-'));
  const url = `file:${join(dir, 'runs.db')}`;
  const stores = ['a', 'b'].map(id => new LibSQLStore({ id: `step-guard-${id}`, url }));

  beforeAll(async () => {
    for (const store of stores) {
      await store.init();
      expect((await store.getStore('workflows'))!.supportsWorkflowStepGuards()).toBe(true);
    }
  });
  afterAll(async () => {
    await Promise.all(stores.map(store => store.close()));
    await rm(dir, { recursive: true, force: true, maxRetries: 5 });
  });

  createWorkflowStepGuardTests({ storage: stores[0]!, peerStorage: stores[1]! });
});

// What crosses between the store and the database, recorded on the libSQL client the store uses:
// every statement's arguments and every result, with blobs (JSONB payloads) read as text.
function recordingClient(client: Client): { client: Client; transfers: RecordedTransfers } {
  let seen: string[] = [];
  const decoder = new TextDecoder();
  const text = (value: unknown) =>
    JSON.stringify(value, (_key, item) =>
      item instanceof ArrayBuffer
        ? decoder.decode(item)
        : ArrayBuffer.isView(item)
          ? decoder.decode(new Uint8Array(item.buffer, item.byteOffset, item.byteLength))
          : typeof item === 'bigint'
            ? String(item)
            : item,
    );
  const recorded = <T extends object>(target: T): T =>
    new Proxy(target, {
      get(object, property) {
        const value = Reflect.get(object, property, object);
        if (typeof value !== 'function') return value;
        if (property === 'transaction') {
          return async (...args: unknown[]) => recorded(await value.apply(object, args));
        }
        if (property !== 'execute' && property !== 'batch') return value.bind(object);
        return async (...args: unknown[]) => {
          seen.push(text(args));
          const result = await value.apply(object, args);
          seen.push(text(result));
          return result;
        };
      },
    });
  return {
    client: recorded(client),
    transfers: {
      reset: () => {
        seen = [];
      },
      seen: () => seen.join('\n'),
    },
  };
}

describe('LibSQL workflow data transfers', () => {
  const dir = mkdtempSync(join(tmpdir(), 'mastra-continued-'));
  const { client, transfers } = recordingClient(createClient({ url: `file:${join(dir, 'runs.db')}` }));
  const store = new LibSQLStore({ id: 'continued-transfer', client });

  beforeAll(() => store.init());
  afterAll(async () => {
    await store.close();
    await rm(dir, { recursive: true, force: true, maxRetries: 5 });
  });

  createContinuedResultTransferTest({ storage: store, transfers });

  // #33146: even a rejected status change used to pull the entire v2 journal over the wire.
  it('leaves large step outputs on the server when a v2 status guard refuses an update', async () => {
    const workflows = store.stores.workflows!;
    const run = { workflowName: 'status-guard', runId: 'guarded-run' };
    const output = 'large-step-output-' + 'x'.repeat(1024 * 1024);
    const header = {
      runId: run.runId,
      status: 'running' as const,
      activePaths: [],
      activeStepsPath: {},
      serializedStepGraph: [],
      suspendedPaths: {},
      waitingPaths: {},
      resumeLabels: {},
      timestamp: Date.now(),
    };
    // An older v1 snapshot would match the guard. A refused v2 update must not fall back to it.
    await workflows.persistWorkflowSnapshot({
      ...run,
      snapshot: { ...header, status: 'suspended', context: {}, value: {} },
    });
    await workflows.appendWorkflowRunEntries({
      ...run,
      header,
      steps: { large: { status: 'success', payload: {}, output, startedAt: 1, endedAt: 2 } },
    });
    transfers.reset();
    const refused = await workflows.updateWorkflowState({
      ...run,
      opts: { status: 'canceled', expectedStatus: 'suspended' },
    });
    expect(refused).toBeUndefined();
    expect(transfers.seen().includes('large-step-output-')).toBe(false);
    expect((await workflows.loadWorkflowSnapshot({ ...run, storageVersion: 1 }))?.status).toBe('suspended');

    const updated = await workflows.updateWorkflowState({
      ...run,
      opts: { status: 'success', expectedStatus: ['pending', 'running'] },
    });
    expect(updated?.context.large).toMatchObject({ status: 'success', output });
    expect(transfers.seen().includes('large-step-output-')).toBe(true);
  });
});
