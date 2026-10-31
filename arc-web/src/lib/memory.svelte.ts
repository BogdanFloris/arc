import { MemoryChange_Action, type MemoryChange, type MemoryChanges as MemoryChangesReply } from './arc/gen/wire_pb';
import { MemoryRecord_Kind, Source, type MemoryRecord } from './arc/gen/events_pb';

export const MEMORY_HISTORY_LIMIT = 20;
export const MEMORY_NOTICE_LIMIT = 3;

export type MemoryAction = { state: 'working' | 'failed' | 'uncertain'; message: string };

// Absent timestamp is unknown; epoch zero is recorded.
export function changeTime(at?: { seconds: bigint }) {
  if (!at) return 'Time unknown';
  const date = new Date(Number(at.seconds) * 1000);
  return Number.isFinite(date.getTime()) ? date.toLocaleString() : 'Time unknown';
}

export function actionLabel(action: MemoryChange_Action) {
  switch (action) {
    case MemoryChange_Action.SAVED: return 'Saved';
    case MemoryChange_Action.UPDATED: return 'Updated';
    case MemoryChange_Action.REMOVED: return 'Removed';
    case MemoryChange_Action.RESTORED: return 'Restored';
    default: return 'Changed';
  }
}

export function kindLabel(kind: MemoryRecord_Kind) {
  switch (kind) {
    case MemoryRecord_Kind.PERSON: return 'person';
    case MemoryRecord_Kind.PROJECT: return 'project';
    case MemoryRecord_Kind.PREFERENCE: return 'preference';
    case MemoryRecord_Kind.FACT: return 'fact';
    case MemoryRecord_Kind.DECISION: return 'decision';
    default: return 'unclassified';
  }
}

// MODEL includes jobs, not just conversational writes.
export function sourceLabel(source: Source) {
  switch (source) {
    case Source.USER: return 'user';
    case Source.MODEL: return 'model';
    case Source.SYSTEM: return 'background';
    default: return 'source unknown';
  }
}

export function changeTitle(change: MemoryChange) {
  return change.title || change.summary || change.recordId;
}

export function normalizeChanges(incoming: MemoryChange[]) {
  const bySeq = new Map<bigint, MemoryChange>();
  for (const change of incoming) {
    if (!change.recordId) continue;
    bySeq.set(change.seq, change);
  }
  return [...bySeq.values()].sort((left, right) => (left.seq === right.seq ? 0 : left.seq > right.seq ? -1 : 1))
    .slice(0, MEMORY_HISTORY_LIMIT);
}

export class MemoryChanges {
  changes = $state<MemoryChange[]>([]);
  revision = $state(0n);
  loaded = $state(false);
  loading = $state(false);
  error = $state('');
  actions = $state<Record<string, MemoryAction>>({});
  private quietThrough = 0n;
  private quietNext = true;
  private dismissed = $state<bigint[]>([]);

  get notices() {
    if (!this.loaded) return [];
    const superseded = new Set(this.changes.flatMap((change) => change.supersededId ? [change.supersededId] : []));
    const newest = new Map<string, bigint>();
    for (const change of this.changes) if (!newest.has(change.recordId)) newest.set(change.recordId, change.seq);
    return this.changes.filter((change) => change.seq > this.quietThrough
      && (change.action === MemoryChange_Action.SAVED || change.action === MemoryChange_Action.UPDATED)
      && !superseded.has(change.recordId)
      && newest.get(change.recordId) === change.seq
      && !this.dismissed.includes(change.seq)).slice(0, MEMORY_NOTICE_LIMIT);
  }

  dismiss(seq: bigint) {
    this.dismissed = [...this.dismissed.filter((item) => item !== seq), seq].slice(-MEMORY_HISTORY_LIMIT * 2);
  }

  beginConnection() {
    this.quietNext = true;
  }

  apply(reply: MemoryChangesReply) {
    const quiet = this.quietNext || !this.loaded;
    const previous = this.revision;
    const incoming = normalizeChanges(reply.changes);
    const changed = quiet || reply.revision !== previous || reply.revision < previous
      || this.changes.length !== incoming.length
      || this.changes.some((change, index) => change.seq !== incoming[index]?.seq);
    this.changes = incoming;
    this.revision = reply.revision;
    this.loaded = true;
    this.error = '';
    this.quietNext = false;
    if (quiet || reply.revision < previous) this.quietThrough = newestSeq(incoming);
    return changed;
  }

  fail(message: string) {
    this.error = message;
  }

  action(recordId: string) {
    return this.actions[recordId];
  }

  setAction(recordId: string, action: MemoryAction | null) {
    const next = { ...this.actions };
    if (action) next[recordId] = action;
    else delete next[recordId];
    this.actions = next;
  }
}

function newestSeq(changes: MemoryChange[]) {
  return changes.reduce((last, change) => change.seq > last ? change.seq : last, 0n);
}

export function recordBody(record: MemoryRecord) {
  return record.body.trim();
}

export function provenanceLabel(entry: { sessionId: string; ts?: { seconds: bigint } }) {
  return `${entry.sessionId || 'session unknown'} · ${changeTime(entry.ts)}`;
}
