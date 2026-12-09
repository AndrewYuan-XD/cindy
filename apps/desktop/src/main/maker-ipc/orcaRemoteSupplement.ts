import { createHash } from 'node:crypto';
import type { OrcaSupplementReceipt, parseOrcaSupplementRequest } from '@cindy/device-link';
import { parseOrcaRemoteLead } from '../../shared/orcaRemoteWorker.js';
import { throwIpcError } from '../utils/ipcValidate.js';
import type { DbClient } from '../localDb/client/DbClient.js';

type Request = ReturnType<typeof parseOrcaSupplementRequest>;
type State = OrcaSupplementReceipt['state'];
type Stored = { bindingDigest: string; messageDigest: string; turnId: string | null; state: State };
export type RemoteSupplementSteerResult = 'steered' | 'not-attempted' | 'unknown' | 'rejected';

export interface SupplementTurn {
  session: object;
  turnGeneration: number;
  instanceId: string;
}

export interface RemoteSupplementDeps {
  database(): Pick<DbClient, 'queryOne' | 'exec'>;
  activeTurn(sessionId: string): SupplementTurn | null;
  withLock<T>(sessionId: string, task: () => Promise<T>): Promise<T>;
  deliver(request: Request, senderDeviceId: string, expected: SupplementTurn | null,
    authorize: () => Promise<void>): Promise<State>;
}

function digest(values: readonly string[]) {
  return createHash('sha256').update(JSON.stringify(values)).digest('hex');
}

export async function deliverRemoteSupplement(deps: RemoteSupplementDeps, request: Request,
  senderDeviceId: string, authorize: () => Promise<void>): Promise<OrcaSupplementReceipt> {
  const { sessionId, leadSessionId, teamId, workerId, clientId } = request;
  const expected = deps.activeTurn(sessionId);
  const turnId = expected ? JSON.stringify([expected.instanceId, expected.turnGeneration]) : null;
  const db = deps.database();
  const bindingDigest = digest([senderDeviceId, leadSessionId, teamId, workerId, sessionId]);
  const messageDigest = digest([request.message ?? '', request.senderMessageClientId ?? '']);
  return deps.withLock(sessionId, async () => {
    await authorize();
    const read = () => db.queryOne<Stored>(
      'SELECT binding_digest AS bindingDigest, message_digest AS messageDigest, state, turn_id AS turnId FROM orca_supplement_receipts WHERE client_id = ?',
      [clientId],
    );
    const receipt = async (stored?: Stored): Promise<OrcaSupplementReceipt> => {
      await authorize();
      if (!stored) return { clientId, state: 'unknown', turnId: null };
      if (stored.bindingDigest !== bindingDigest || (request.action === 'deliver' && stored.messageDigest !== messageDigest))
        throw new Error('[PRECONDITION_FAILED] Worker supplement identity changed');
      return { clientId, state: stored.state, turnId: stored.turnId };
    };
    if (request.action === 'receipt') return receipt(await read());
    const admission = await db.exec(
      'INSERT INTO orca_supplement_receipts (client_id, session_id, binding_digest, message_digest, turn_id, state) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(client_id) DO NOTHING',
      [clientId, sessionId, bindingDigest, messageDigest, turnId, 'unknown'],
    );
    if (admission.changes !== 1) return receipt(await read());
    await authorize();
    const state = await deps.deliver(request, senderDeviceId, expected, authorize);
    await authorize();
    if (state !== 'unknown') {
      await db.exec('UPDATE orca_supplement_receipts SET state = ? WHERE client_id = ? AND binding_digest = ? AND state = ?',
        [state, clientId, bindingDigest, 'unknown']);
    }
    return receipt(await read());
  });
}


export async function assertQueuedSupplementBinding(db: Pick<DbClient, 'queryOne'>, sessionId: string, clientId: string) {
  if (!clientId.startsWith('supplement-')) return;
  const row = await db.queryOne<{ binding: string; sessionId: string; status: string; lead: string | null }>(
    'SELECT r.binding_digest AS binding, r.session_id AS sessionId, s.status, s.orca_remote_lead AS lead FROM orca_supplement_receipts r LEFT JOIN sessions s ON s.id = r.session_id WHERE r.client_id = ?',
    [clientId],
  );
  if (!row) return;
  const lead = parseOrcaRemoteLead(row.lead);
  if (row.status !== 'active' || row.sessionId !== sessionId || !lead?.binding || lead.releasedAt !== undefined ||
      row.binding !== digest([lead.leadDeviceId, lead.leadSessionId, lead.binding.teamId, lead.binding.workerId, sessionId]))
    throwIpcError('PERMISSION_DENIED', 'Worker supplement binding changed before dispatch');
}
