import { readFileSync } from 'node:fs';
import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { parseOrcaSupplementRequest } from '@cindy/device-link';
import { assertQueuedSupplementBinding, deliverRemoteSupplement, type RemoteSupplementDeps } from '../orcaRemoteSupplement.js';

const request = parseOrcaSupplementRequest({
  sessionId: 'worker-session', leadSessionId: 'lead-session', teamId: 'team', workerId: 'worker',
  clientId: 'supplement-abcdefghijklmnopqrstuvwx', action: 'deliver', message: 'use the second dataset',
});
const source = 'lead-computer';
const binding = { leadDeviceId: source, leadSessionId: request.leadSessionId, workerLabel: 'tester',
  binding: { teamId: request.teamId, workerId: request.workerId } };
const migration = readFileSync(new URL('../../../../drizzle/0177_orca_supplement_receipts.sql', import.meta.url), 'utf8');

describe('remote Worker supplement receipts', () => {
  let sql: DatabaseSync;
  function setup() {
    sql = new DatabaseSync(':memory:');
    sql.exec('CREATE TABLE sessions(id TEXT PRIMARY KEY, status TEXT, orca_remote_lead TEXT)');
    sql.exec(migration);
    sql.prepare('INSERT INTO sessions VALUES (?, ?, ?)').run(request.sessionId, 'active', JSON.stringify(binding));
    const db: ReturnType<RemoteSupplementDeps['database']> = {
      async queryOne<T>(statement: string, params: unknown[] = []) {
        return sql.prepare(statement).get(...params as SQLInputValue[]) as T | undefined;
      },
      async exec(statement, params = []) {
        const { changes, lastInsertRowid } = sql.prepare(statement).run(...params as SQLInputValue[]);
        return { changes: Number(changes), lastInsertRowid };
      },
    };
    let gen = 1;
    const runtime = {};
    const deliver = vi.fn<RemoteSupplementDeps['deliver']>(async () => 'steered');
    const deps: RemoteSupplementDeps = {
      database: () => db, activeTurn: () => ({ session: runtime, turnGeneration: gen, instanceId: 'runtime' }),
      withLock: (_id, task) => task(), deliver,
    };
    const send = (input = request) => deliverRemoteSupplement(deps, input, source, async () => {});
    return { send, deliver, db, nextTurn: () => ++gen };
  }
  afterEach(() => sql?.close());

  it.each(['steered', 'queued'] as const)('retains %s and its original turn across retries and lost acknowledgements', async state => {
    const { send, deliver, nextTurn } = setup();
    deliver.mockResolvedValue(state);
    await Promise.all([send(), send()]);
    nextTurn();
    const receipt = await send({ ...request, action: 'receipt', message: undefined });
    expect(receipt).toEqual({ clientId: request.clientId, state, turnId: '["runtime",1]' });
    expect(await send()).toEqual(receipt);
    expect(deliver).toHaveBeenCalledTimes(1);
  });

  it('keeps a provider outcome with no durable confirmation unknown across redispatch', async () => {
    const { send, deliver } = setup();
    deliver.mockRejectedValueOnce(new Error('worker stopped before commit'));
    await expect(send()).rejects.toThrow('before commit');
    expect((await send()).state).toBe('unknown');
    await expect(send({ ...request, message: 'different input' })).rejects.toThrow('identity changed');
    expect(deliver).toHaveBeenCalledTimes(1);
  });

  it('rejects a queued supplement after its recorded team binding is released', async () => {
    const { send, deliver, db } = setup();
    deliver.mockResolvedValue('queued');
    await send();
    await assertQueuedSupplementBinding(db, request.sessionId, request.clientId);
    sql.prepare('UPDATE sessions SET orca_remote_lead = ? WHERE id = ?')
      .run(JSON.stringify({ ...binding, releasedAt: 123 }), request.sessionId);
    await expect(assertQueuedSupplementBinding(db, request.sessionId, request.clientId)).rejects.toThrow('binding changed');
  });
});
