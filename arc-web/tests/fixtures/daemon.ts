import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import type { WebSocketRoute } from '@playwright/test';
import { MemoryRecord_Kind, MemoryRecordSchema, Role, SessionRole, Source, ToolOutcome, type MemoryRecord } from '../../src/lib/arc/gen/events_pb';
import {
  ClientFrameSchema, ServerFrameSchema, SessionInfoSchema, SessionListSchema,
  JobListSchema, JobInfoSchema, HistoryEntrySchema, HistoryMessageSchema,
  ProjectListSchema,
  HistoryToolCallSchema, HistoryToolResultSchema, SessionHistorySchema,
  MessageAcceptedSchema, DeltaSchema, StreamEndSchema, ModelListSchema, ModelChoiceSchema,
  SessionStatusSchema,
  AllowanceWindowSchema,
  ErrorSchema,
  NotificationSchema,
  MemoryChangeSchema,
  MemoryChangesSchema,
  MemoryChange_Action,
  MemoryRecordsSchema,
  type MemoryChange,
} from '../../src/lib/arc/gen/wire_pb';
import { ContextMeasuredSchema } from '../../src/lib/arc/gen/events_pb';
import { histories, jobs, sessions } from './sessions';

export function fixtureDaemon(options: {
  jobsRunning?: boolean;
  streamGate?: () => Promise<void>;
  streamEndGate?: () => Promise<void>;
  toolGate?: () => Promise<void>;
  historyGate?: () => Promise<void>;
  steerGate?: () => Promise<void>;
  cancelGate?: () => Promise<void>;
  cancelError?: string;
  onCancel?: (kind: 'turn' | 'job', sessionId: string) => void;
  runningSessions?: string[];
  memory?: { records?: MemoryRecord[]; changes?: MemoryChange[] };
  memoryGate?: () => Promise<void>;
  deleteGate?: () => Promise<void>;
  deleteError?: { code: string; message: string };
  restoreError?: { code: string; message: string };
} = {}) {
  let jobState = options.jobsRunning === false ? 2 : 1;
  let cancelError = options.cancelError;
  const cancelled = new Set<string>();
  const running = new Set(options.runningSessions);
  const subscriptions = new Map<WebSocketRoute, bigint>();
  const activeRecords = new Map((options.memory?.records ?? []).map((record) => [record.id, record]));
  const removedRecords = new Map<string, MemoryRecord>();
  let changes: MemoryChange[] = [...(options.memory?.changes ?? [])];
  let nextChangeSeq = changes.reduce((last, change) => change.seq >= last ? change.seq + 1n : last, 1n);
  const notify = (event: Parameters<typeof create<typeof NotificationSchema>>[1]['event']) => {
    for (const [route, id] of subscriptions) route.send(Buffer.from(toBinary(ServerFrameSchema, create(ServerFrameSchema, {
      requestId: id, msg: { case: 'notification', value: { event } },
    }))));
  };
  const reviewChanged = () => notify({ case: 'reviewChanged', value: { pending: changes.filter((change) => change.action === MemoryChange_Action.REMOVED).length } });
  const pushMemoryChange = (change: Partial<MemoryChange> & { action: MemoryChange_Action }, { silent = false } = {}) => {
    const row = create(MemoryChangeSchema, { seq: nextChangeSeq++, at: { seconds: BigInt(Math.floor(Date.now() / 1000)), nanos: 0 }, source: Source.MODEL, namespace: 'global', kind: MemoryRecord_Kind.PREFERENCE, title: 'Record', ...change });
    changes = [row, ...changes].slice(0, 20);
    if (!silent) reviewChanged();
    return row;
  };
  const activity = (sessionId: string, active: boolean) => {
    if (active) running.add(sessionId); else running.delete(sessionId);
    notify({ case: 'sessionActivity', value: { sessionId, running: active } });
  };
  const sessionMetadata = new Map(sessions.map((session) => [session.id, {
    id: session.id, title: session.title, project: '', role: jobs.some((job) => job.id === session.id) ? SessionRole.EXECUTOR : SessionRole.CHAT,
    source: jobs.some((job) => job.id === session.id) ? Source.MODEL : Source.USER,
    provider: 'openai', model: 'gpt-test',
  }]));
  let nextSession = 0;
  const historyEntries = new Map<string, ReturnType<typeof create<typeof SessionHistorySchema>>>();
  for (const [id, messages] of Object.entries(histories)) {
    const entries = messages.flatMap((message, index) => {
      if (message.tools?.length) {
        return [
          create(HistoryEntrySchema, { seq: BigInt(index * 2 + 1), entry: { case: 'toolCall', value: create(HistoryToolCallSchema, { callId: message.tools[0].id, name: message.tools[0].name, argumentsJson: '{}' }) } }),
          create(HistoryEntrySchema, { seq: BigInt(index * 2 + 2), entry: { case: 'toolResult', value: create(HistoryToolResultSchema, { callId: message.tools[0].id, outcome: ToolOutcome.OK, content: message.tools[0].output }) } }),
        ];
      }
      return [create(HistoryEntrySchema, { seq: BigInt(index + 1), entry: { case: 'message', value: create(HistoryMessageSchema, { role: message.role === 'you' ? Role.USER : Role.ASSISTANT, source: message.role === 'you' ? Source.USER : Source.MODEL, content: message.content }) } })];
    });
    historyEntries.set(id, create(SessionHistorySchema, { sessionId: id, entries }));
  }
  const thinking = new Map(sessions.map((session) => [session.id, 'low']));
  let statusOverride: Partial<{ context: ReturnType<typeof create<typeof ContextMeasuredSchema>> | undefined; contextObservedAt: bigint; allowance: ReturnType<typeof create<typeof AllowanceWindowSchema>>[]; allowanceObservedAt: bigint; allowanceStale: boolean; effectiveThinking: string; supportedThinking: string[] }> = {};
  let statusFetches = 0;
  const created = (route: WebSocketRoute) => {
  route.onClose(() => subscriptions.delete(route));
  route.onMessage(async (data) => {
    if (typeof data === 'string') throw new Error('Expected binary protobuf frame');
    const request = fromBinary(ClientFrameSchema, new Uint8Array(data as Buffer));
    const id = request.requestId;
    const reply = (msg: Parameters<typeof create<typeof ServerFrameSchema>>[1]['msg']) =>
      route.send(Buffer.from(toBinary(ServerFrameSchema, create(ServerFrameSchema, { requestId: id, msg }))));
    switch (request.msg.case) {
      case 'subscribe': subscriptions.set(route, id); break;
      case 'listSessions':
        reply({ case: 'sessionList', value: create(SessionListSchema, { sessions: [...sessionMetadata.values()].map((metadata) => {
          const session = sessions.find((entry) => entry.id === metadata.id);
          const time = BigInt(Math.floor((session?.lastAt ?? new Date()).getTime() / 1000));
          return create(SessionInfoSchema, { ...metadata, preview: session?.preview ?? '',
            startedAt: { seconds: time, nanos: 0 },
            ...(metadata.title ? { lastAt: { seconds: time, nanos: 0 } } : {}) });
        }) }) });
        break;
      case 'listJobs':
        reply({ case: 'jobList', value: create(JobListSchema, { jobs: jobs.map((job) => create(JobInfoSchema, { sessionId: job.id, title: job.title, state: jobState })) }) });
        break;
      case 'listProjects':
        reply({ case: 'projectList', value: create(ProjectListSchema, { projects: [{ name: 'configured-project' }] }) });
        break;
      case 'listModels':
        reply({ case: 'modelList', value: create(ModelListSchema, { choices: [
          create(ModelChoiceSchema, { role: SessionRole.CHAT, name: 'fast', provider: 'openai', model: 'gpt-fast', thinking: 'low', selected: true }),
          create(ModelChoiceSchema, { role: SessionRole.CHAT, name: 'deep', provider: 'openai', model: 'gpt-deep', thinking: 'high' }),
          create(ModelChoiceSchema, { role: SessionRole.EXECUTOR, name: 'fast', provider: 'openai', model: 'gpt-fast', thinking: 'low', selected: true }),
          create(ModelChoiceSchema, { role: SessionRole.EXECUTOR, name: 'deep', provider: 'openai', model: 'gpt-deep', thinking: 'high' }),
        ] }) });
        break;
      case 'createSession':
      case 'forkSession': {
        const value = request.msg.value;
        const id = `created-${++nextSession}`;
        const parent = request.msg.case === 'forkSession' ? value.sessionId : '';
        const choice = value.choice || 'fast';
        const model = choice === 'deep' ? 'gpt-deep' : 'gpt-fast';
        const parentHistory = parent ? historyEntries.get(parent) : undefined;
        const forkPoint = request.msg.case === 'forkSession' ? value.forkPoint : 0n;
        sessionMetadata.set(id, { id, title: '', project: request.msg.case === 'createSession' ? value.project : sessionMetadata.get(parent)?.project ?? '', role: sessionMetadata.get(parent)?.role ?? SessionRole.CHAT, source: Source.USER, provider: 'openai', model, parentSession: parent });
        thinking.set(id, choice === 'deep' ? 'high' : 'low');
        historyEntries.set(id, create(SessionHistorySchema, { sessionId: id, parentSession: parent, forkPoint, entries: parentHistory?.entries.filter((entry) => entry.seq <= forkPoint) ?? [] }));
        reply({ case: 'messageAccepted', value: create(MessageAcceptedSchema, { sessionId: id }) });
        break;
      }
      case 'fetchStatus':
      case 'setSessionThinking': {
        if (request.msg.case === 'fetchStatus') statusFetches++;
        const sessionId = request.msg.value.sessionId;
        if (request.msg.case === 'setSessionThinking') thinking.set(sessionId, request.msg.value.thinking);
        reply({ case: 'sessionStatus', value: create(SessionStatusSchema, { sessionId,
          context: create(ContextMeasuredSchema, { sessionId, inputTokens: 1200, contextWindow: 8000 }),
          contextObservedAt: BigInt(Math.floor(Date.now() / 1000)),
          codex: true, allowance: [create(AllowanceWindowSchema, { remainingPercent: 72, windowSeconds: 604800n })],
          allowanceObservedAt: BigInt(Math.floor(Date.now() / 1000)), allowanceSource: 'account',
          effectiveThinking: thinking.get(sessionId) ?? 'low',
          supportedThinking: ['low', 'medium', 'high'], turnRunning: running.has(sessionId), ...statusOverride }) });
        break;
      }
      case 'fetchHistory': {
        const history = historyEntries.get(request.msg.value.sessionId);
        await options.historyGate?.();
        if (history) reply({ case: 'sessionHistory', value: history });
        break;
      }
      case 'listMemoryChanges':
        await options.memoryGate?.();
        reply({ case: 'memoryChanges', value: create(MemoryChangesSchema, {
          changes: changes.slice(0, 20), revision: changes[0]?.seq ?? 0n,
        }) });
        break;
      case 'listMemoryRecords':
        await options.memoryGate?.();
        reply({ case: 'memoryRecords', value: create(MemoryRecordsSchema, { records: [...activeRecords.values()] }) });
        break;
      case 'memoryReviewDelete': {
        const recordId = request.msg.value.recordId;
        const record = activeRecords.get(recordId);
        if (!record) {
          reply({ case: 'error', value: create(ErrorSchema, { code: 'unknown_record', msg: 'unknown record' }) });
          break;
        }
        if (options.deleteError) {
          reply({ case: 'error', value: create(ErrorSchema, { code: options.deleteError.code, msg: options.deleteError.message }) });
          break;
        }
        await options.deleteGate?.();
        activeRecords.delete(recordId);
        removedRecords.set(recordId, record);
        pushMemoryChange({ action: MemoryChange_Action.REMOVED, source: Source.USER, recordId, namespace: record.namespace, kind: record.kind, title: record.title, summary: record.summary });
        reply({ case: 'messageAccepted', value: create(MessageAcceptedSchema, {}) });
        break;
      }
      case 'memoryReviewRestore': {
        const { recordId, deletedSeq } = request.msg.value;
        const record = removedRecords.get(recordId);
        const deletion = changes.find((change) => change.seq === deletedSeq && change.recordId === recordId && change.action === MemoryChange_Action.REMOVED);
        if (options.restoreError) {
          reply({ case: 'error', value: create(ErrorSchema, { code: options.restoreError.code, msg: options.restoreError.message }) });
          break;
        }
        if (!deletion || !record || activeRecords.has(recordId)) {
          reply({ case: 'error', value: create(ErrorSchema, { code: activeRecords.has(recordId) ? 'memory_conflict' : 'unknown_deletion', msg: 'deletion is no longer current' }) });
          break;
        }
        removedRecords.delete(recordId);
        activeRecords.set(recordId, record);
        pushMemoryChange({ action: MemoryChange_Action.RESTORED, source: Source.USER, recordId, namespace: record.namespace, kind: record.kind, title: record.title, summary: record.summary });
        reply({ case: 'messageAccepted', value: create(MessageAcceptedSchema, {}) });
        break;
      }
      case 'sendMessage': {
        const sessionId = request.msg.value.sessionId || sessions[0].id;
        if (running.has(sessionId)) {
          reply({ case: 'messageAccepted', value: create(MessageAcceptedSchema, { sessionId }) });
          reply({ case: 'streamEnd', value: create(StreamEndSchema, { sessionId, queued: true }) });
          await options.steerGate?.();
          const prior = historyEntries.get(sessionId)!;
          const seq = (prior.entries.at(-1)?.seq ?? 0n) + 1n;
          historyEntries.set(sessionId, create(SessionHistorySchema, { sessionId, entries: [
            ...prior.entries,
            create(HistoryEntrySchema, { seq, entry: { case: 'message', value: { role: Role.USER, source: Source.USER, content: request.msg.value.content } } }),
          ] }));
          notify({ case: 'sessionAppended', value: { sessionId } });
          break;
        }
        void (async () => {
          cancelled.delete(sessionId);
          activity(sessionId, true);
          const initial = historyEntries.get(sessionId)!;
          const userSeq = (initial.entries.at(-1)?.seq ?? 0n) + 1n;
          historyEntries.set(sessionId, create(SessionHistorySchema, { sessionId, entries: [
            ...initial.entries,
            create(HistoryEntrySchema, { seq: userSeq, entry: { case: 'message', value: { role: Role.USER, source: Source.USER, content: request.msg.value.content } } }),
          ] }));
          reply({ case: 'messageAccepted', value: create(MessageAcceptedSchema, { sessionId }) });
          await options.streamGate?.();
          if (options.toolGate) {
            reply({ case: 'toolCallStarted', value: { sessionId, callId: 'live-tool', name: 'bash', argumentsJson: '{"command":"sleep 20"}' } });
            await options.toolGate();
            reply({ case: 'toolCallEnded', value: { sessionId, callId: 'live-tool', outcome: cancelled.has(sessionId) ? ToolOutcome.ERROR : ToolOutcome.OK, content: cancelled.has(sessionId) ? 'Cancelled' : 'Done' } });
          }
          const text = `I’ll help you work through: ${request.msg.value.content}`;
          let streamed = '';
          for (let offset = 0; offset < text.length; offset += 12) {
            await new Promise((resolve) => setTimeout(resolve, 18));
            if (cancelled.has(sessionId)) break;
            const delta = text.slice(offset, offset + 12);
            streamed += delta;
            reply({ case: 'delta', value: create(DeltaSchema, { sessionId, text: delta }) });
            if (offset === 0) await options.streamEndGate?.();
          }
          const prior = historyEntries.get(sessionId);
          const seq = (prior?.entries.reduce((last, entry) => entry.seq > last ? entry.seq : last, 0n) ?? 0n) + 1n;
          historyEntries.set(sessionId, create(SessionHistorySchema, { sessionId, entries: [
            ...(prior?.entries ?? []),
            ...(options.toolGate ? [
              create(HistoryEntrySchema, { seq, entry: { case: 'toolCall', value: { callId: 'live-tool', name: 'bash', argumentsJson: '{"command":"sleep 20"}' } } }),
              create(HistoryEntrySchema, { seq: seq + 1n, entry: { case: 'toolResult', value: { callId: 'live-tool', outcome: cancelled.has(sessionId) ? ToolOutcome.ERROR : ToolOutcome.OK, content: cancelled.has(sessionId) ? 'Cancelled' : 'Done' } } }),
            ] : []),
            create(HistoryEntrySchema, { seq: seq + (options.toolGate ? 2n : 0n), entry: { case: 'message', value: create(HistoryMessageSchema, { role: Role.ASSISTANT, source: Source.MODEL, content: streamed, partial: streamed !== text }) } }),
          ] }));
          reply({ case: 'streamEnd', value: create(StreamEndSchema, { sessionId, partial: cancelled.has(sessionId) }) });
          activity(sessionId, false);
        })();
        break;
      }
      case 'cancelTurn':
      case 'cancelJob': {
        const sessionId = request.msg.value.sessionId;
        const kind = request.msg.case === 'cancelTurn' ? 'turn' : 'job';
        options.onCancel?.(kind, sessionId);
        void (async () => {
          await options.cancelGate?.();
          if (cancelError) {
            reply({ case: 'error', value: create(ErrorSchema, { code: 'cancel_failed', msg: cancelError }) });
            return;
          }
          reply({ case: 'messageAccepted', value: create(MessageAcceptedSchema, { sessionId }) });
          if (kind === 'turn') {
            cancelled.add(sessionId);
            if (options.runningSessions?.includes(sessionId)) activity(sessionId, false);
          }
          else jobState = 4;
        })();
        break;
      }
    }
  });
  };
  return Object.assign(created, {
    setStatus: (status: typeof statusOverride) => { statusOverride = status; },
    setCancelError: (message?: string) => { cancelError = message; },
    setActivity: activity,
    statusFetches: () => statusFetches,
    pushMemoryChange,
    setMemoryRecords: (records: MemoryRecord[]) => {
      activeRecords.clear();
      for (const record of records) activeRecords.set(record.id, record);
    },
  });
}
