import { ArcClient, ArcConnectionError, ArcRequestError } from './arc/client';
import { conversationSessions, historyMessages, jobSummaries, toolState } from './arc/history';
import { SessionRole, Source, Role, MemoryRecordSchema, type MemoryRecord } from './arc/gen/events_pb';
import { SessionInfoSchema, type JobInfo, type Notification, type ServerFrame, type SessionInfo, type ModelChoice, type ProjectInfo, type SessionStatus } from './arc/gen/wire_pb';
import { MemoryChanges } from './memory.svelte';
import { create, equals } from '@bufbuild/protobuf';
import { byteLength } from './grounding';
import type { HostProfile, Job, Message, SessionSummary } from './arc/types';

const STORAGE_KEY = 'arc-web.local.v1';
const LEGACY_STORAGE_KEY = 'cairn.local.v1';
type LocalState = {
  hosts: HostProfile[];
  activeHostId: string;
  selected: Record<string, string>;
  drafts: Record<string, Record<string, string>>;
  inputs: Record<string, PendingInput[]>;
  choices: Record<string, { project: string; model: string }>;
};
export type PendingInput = {
  id: string;
  sessionId: string | null;
  content: string;
  state: 'pending' | 'accepted' | 'uncertain' | 'rejected';
};
type Turn = { input: PendingInput; messages: Message[]; key: string; waitingForReply: boolean; queued?: boolean; settled?: boolean; afterSeq: bigint };
type Client = Pick<ArcClient, 'connect' | 'close' | 'listSessions' | 'listProjects' | 'listModels' | 'createSession' | 'forkSession' | 'fetchStatus' | 'setSessionThinking' | 'fetchHistory' | 'listJobs' | 'subscribe' | 'sendMessage' | 'cancelTurn' | 'cancelJob' | 'listMemoryChanges' | 'listMemoryRecords' | 'deleteMemoryRecord' | 'restoreMemoryRecord'>;
export type MemoryRecordView = { recordId: string; state: 'loading' | 'active' | 'missing' | 'error'; record: MemoryRecord | null; error: string; warning: string };
type ClientFactory = (endpoint: string, onDisconnect: (error: ArcConnectionError) => void) => Client;
const emptyState = (): LocalState => ({ hosts: [], activeHostId: '', selected: {}, drafts: {}, inputs: {}, choices: {} });
const draftKey = (sessionId: string | null) => sessionId ?? '__new__';
const errorMessage = (error: unknown) => error instanceof Error ? error.message : '';
// Only these codes prove the log gained nothing.
const definiteRefusals = new Set(['unknown_record', 'memory_conflict', 'unknown_deletion']);
const actionFailure = (error: unknown, uncertain: string) => error instanceof ArcRequestError && definiteRefusals.has(error.code)
  ? { state: 'failed' as const, message: `ARC refused (${error.code}): ${error.message} ARC made no change.` }
  : { state: 'uncertain' as const, message: `${error instanceof ArcRequestError ? `ARC failed (${error.code}): ${error.message} ` : ''}${uncertain}` };

export class Workspace {
  hosts = $state<HostProfile[]>([]);
  activeHostId = $state('');
  sessions = $state<SessionSummary[]>([]);
  activeSessionId = $state<string | null>(null);
  messages = $state<Message[]>([]);
  jobs = $state<Job[]>([]);
  draft = $state('');
  sending = $state(false);
  waitingForReply = $state(false);
  notice = $state('');
  connectionState = $state<'connecting' | 'connected' | 'unavailable'>('unavailable');
  loading = $state(false);
  pendingInputs = $state<PendingInput[]>([]);
  selectedProject = $state('');
  newProject = $state('');
  newModelChoice = $state('');
  modelChoices = $state<ModelChoice[]>([]);
  controlsBusy = $state(false);
  controlsError = $state('');
  pendingModelFork = $state<string | null>(null);
  sessionStatus = $state<SessionStatus | null>(null);
  statusLoading = $state(false);
  statusError = $state('');
  memory = $state.raw(new MemoryChanges());
  memoryRecord = $state<MemoryRecordView | null>(null);
  private memoryRecordRequest = 0;
  private memoryToken = 0;
  private memoryInflight: number | null = null;
  private memoryDirty = false;
  private memoryTimer: ReturnType<typeof setTimeout> | null = null;
  private choices: LocalState['choices'] = {};
  private navigation = 0;
  private controlsRequest = 0;
  private statusRequest = 0;
  private forkPoints = new Map<string, bigint>();
  private storage: Storage | null;
  private drafts: LocalState['drafts'] = {};
  private selected: LocalState['selected'] = {};
  private generation = 0;
  private histories = new Map<string, Message[]>();
  private initialized = false;
  private legacyStoragePresent = false;
  private inputs: LocalState['inputs'] = {};
  private client: Client | null = null;
  private remoteSessions = $state<SessionInfo[]>([]);
  private configuredProjects = $state<string[]>([]);
  private liveJobs: JobInfo[] = [];
  private liveTurns = new Map<string, Turn>();
  private steerTurns = new Set<Turn>();
  private activity = new Map<string, boolean>();
  private activityVersions = new Map<string, number>();
  private historyMarks = new Map<string, bigint>();
  private sessionRunning = $state(false);
  private cancellingSessions = $state<string[]>([]);
  private historyRequests = new Map<string, number>();
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private refreshTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectDelay = 1000;
  private listRequest = 0;
  private projectVersion = 0;
  private modelVersion = 0;
  private framePending = false;
  private disposed = false;

  constructor(storage: Storage | null = null, private createClient: ClientFactory = (endpoint, onDisconnect) => new ArcClient(endpoint, { onDisconnect }),
    private initialHost?: HostProfile) {
    this.storage = storage;
  }
  get activeHost() { return this.hosts.find((host) => host.id === this.activeHostId) ?? null; }
  get canSend() { return this.connectionState === 'connected'; }
  get canSubmit() {
    return this.canSend && !this.loading && !this.controlsBusy && !!this.draft.trim()
      && !this.cancelling && !this.pendingInputs.some((input) => input.sessionId === this.activeSessionId && input.state === 'pending');
  }
  get working() { return this.sending || this.sessionRunning || this.jobs.some((job) => job.id === this.activeSessionId && job.state === 'running'); }
  get cancelling() { return !!this.activeSessionId && this.cancellingSessions.includes(this.activeSessionId); }
  get canCancel() {
    return this.canSend && this.working && !this.cancelling && !!this.activeSessionId
      && (!this.sending || this.pendingInputs.some((input) => input.sessionId === this.activeSessionId && input.state === 'accepted'));
  }
  get projectOptions() { return this.configuredProjects; }
  get activeSession() { return this.remoteSessions.find((session) => session.id === this.activeSessionId) ?? null; }
  get availableModels() {
    const role = this.activeSessionId ? this.activeSession?.role : SessionRole.CHAT;
    return this.modelChoices.filter((choice) => choice.role === role);
  }
  get recordedModel() { return this.activeSession?.model || 'Unknown model'; }
  get isEmptyConversation() {
    return !this.activeSessionId || (!!this.activeSession && this.activeSession.source === Source.USER
      && this.histories.has(this.activeSessionId) && this.messages.length === 0 && !this.loading && !this.sending);
  }
  get canConfigure() {
    return this.canSend && !this.loading && !this.working && !this.controlsBusy;
  }
  get effectiveThinking() {
    return this.sessionStatus?.effectiveThinking || (!this.activeSessionId
      ? this.availableModels.find((choice) => choice.name === this.newModelChoice)?.thinking || '' : '');
  }
  get visibleSessions() { return conversationSessions(this.remoteSessions, { project: this.selectedProject || null }); }
  get activeTitle() {
    const session = this.remoteSessions.find((session) => session.id === this.activeSessionId);
    return session?.title || session?.preview.split('\n')[0] || this.jobs.find((job) => job.id === this.activeSessionId)?.title || 'New conversation';
  }
  get uncertainInputs() { return this.pendingInputs.filter((input) => input.sessionId === this.activeSessionId && (input.state === 'uncertain' || input.state === 'rejected')); }
  get memoryIssues() {
    return Object.entries(this.memory.actions)
      .filter(([, action]) => action.state === 'failed' || action.state === 'uncertain')
      .map(([recordId, action]) => ({ recordId, message: action.message }));
  }

  initialize() {
    if (this.initialized) return;
    this.initialized = true;
    let state = emptyState();
    if (this.initialHost) { state.hosts = [this.initialHost]; state.activeHostId = this.initialHost.id; }
    try {
      let stored = this.storage?.getItem(STORAGE_KEY);
      let loadedLegacy = false;
      if (stored === null || stored === undefined) {
        stored = this.storage?.getItem(LEGACY_STORAGE_KEY);
        loadedLegacy = stored !== null && stored !== undefined;
      }
      if (stored) {
        const parsed = JSON.parse(stored) as Partial<LocalState>;
        this.legacyStoragePresent = loadedLegacy;
        if (Array.isArray(parsed.hosts)) {
          const hosts = parsed.hosts.filter((host) => host.id !== 'demo' && host.kind === 'daemon');
          if (this.initialHost && !hosts.some((host) => host.id === this.initialHost!.id)) hosts.push(this.initialHost);
          state = { ...state, ...parsed, hosts };
        }
      }
    } catch {}
    this.hosts = state.hosts;
    this.activeHostId = state.hosts.some((host) => host.id === state.activeHostId) ? state.activeHostId : (this.initialHost?.id ?? state.hosts[0]?.id ?? '');
    this.selected = state.selected ?? {};
    this.drafts = state.drafts ?? {};
    this.inputs = state.inputs ?? {};
    this.choices = state.choices ?? {};
    delete this.selected.demo;
    delete this.drafts.demo;
    delete this.inputs.demo;
    delete this.choices.demo;
    for (const [host, inputs] of Object.entries(this.inputs)) {
      this.inputs[host] = inputs.filter((input) => input.state !== 'accepted').map((input) =>
        ({ ...input, state: input.state === 'pending' ? 'uncertain' : input.state }));
    }
    this.activate();
    this.persist();
  }

  selectHost(id: string) {
    if (!this.hosts.some((host) => host.id === id)) throw new Error('Choose a saved host.');
    if (id === this.activeHostId) return;
    this.rememberDraft();
    this.disconnect();
    this.activeHostId = id;
    this.selectedProject = '';
    this.generation++;
    for (const [sessionId, history] of this.histories) {
      this.histories.set(sessionId, history.map((message) => message.streaming ? { ...message, streaming: false } : message));
    }
    this.activate();
    this.persist();
  }

  saveHost(name: string, endpoint: string) {
    const cleanName = name.trim();
    if (!cleanName) throw new Error('Enter a name for this host.');
    let url: URL;
    try { url = new URL(endpoint); } catch { throw new Error('Enter a valid WebSocket endpoint (wss:// or local ws://).'); }
    const local = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
    if ((url.protocol !== 'wss:' && !(url.protocol === 'ws:' && local)) || url.username || url.password || url.hash) {
      throw new Error('Use wss://, or ws:// only for localhost, without credentials or a fragment.');
    }
    const host: HostProfile = { id: globalThis.crypto.randomUUID(), name: cleanName, endpoint: url.toString(), kind: 'daemon' };
    this.hosts = [...this.hosts, host];
    this.selectHost(host.id);
  }

  removeHost(id: string) {
    if (!this.hosts.some((host) => host.id === id)) return;
    const wasActive = this.activeHostId === id;
    if (wasActive) { this.rememberDraft(); this.disconnect(); this.generation++; }
    this.hosts = this.hosts.filter((host) => host.id !== id);
    if (wasActive) { this.activeHostId = this.hosts[0]?.id ?? ''; this.activate(); }
    this.persist();
  }

  selectSession(id: string) {
    if (!this.remoteSessions.some((session) => session.id === id) && !this.jobs.some((job) => job.id === id)) return;
    this.rememberDraft();
    this.resetControls();
    this.activeSessionId = id;
    this.selected[this.activeHostId] = id;
    this.draft = this.drafts[this.activeHostId]?.[draftKey(id)] ?? '';
    this.activateContent();
    void this.loadHistory(id);
    void this.refreshStatus();
    this.persist();
  }

  newConversation() {
    this.rememberDraft();
    this.resetControls();
    this.activeSessionId = null;
    this.selected[this.activeHostId] = '__new__';
    this.draft = this.drafts[this.activeHostId]?.__new__ ?? '';
    this.activateContent();
    this.persist();
  }

  restoreInput(id: string) {
    const input = this.pendingInputs.find((item) => item.id === id);
    if (!input || !['uncertain', 'rejected'].includes(input.state)) return;
    this.setDraft(this.draft ? `${this.draft}\n\n${input.content}` : input.content);
    this.dismissInput(id);
  }

  dismissInput(id: string) {
    this.inputs[this.activeHostId] = (this.inputs[this.activeHostId] ?? []).filter((input) => input.id !== id);
    this.pendingInputs = [...this.inputs[this.activeHostId]];
    for (const turn of this.steerTurns) {
      if (turn.input.id === id && turn.input.state !== 'accepted') this.steerTurns.delete(turn);
    }
    this.activateContent();
    this.persist();
  }

  resume() {
    if (this.disposed || !this.activeHost) return;
    if (this.liveTurns.size) {
      this.disconnect();
      void this.connectRemote();
      return;
    }
    if (this.connectionState === 'connected') {
      void this.refreshRemote();
      if (this.activeSessionId && !this.liveTurns.has(this.activeSessionId)) void this.loadHistory(this.activeSessionId);
      void this.refreshStatus();
      void this.refreshMemory();
    } else if (this.connectionState !== 'connecting') {
      if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
      void this.connectRemote();
    }
  }

  setDraft(text: string) {
    this.draft = text;
    this.rememberDraft();
    this.persist();
  }

  async send() { await this.sendRemote(); }

  async cancel() {
    const client = this.client, id = this.activeSessionId, generation = this.generation;
    if (!client || !id || !this.canCancel) return;
    this.cancellingSessions = [...this.cancellingSessions, id];
    try {
      if (this.jobs.some((job) => job.id === id && job.state === 'running')) await client.cancelJob(id);
      else await client.cancelTurn(id);
      if (generation !== this.generation || client !== this.client) return;
      await this.refreshRemote();
    } catch (error) {
      if (generation !== this.generation || client !== this.client) return;
      this.cancellingSessions = this.cancellingSessions.filter((session) => session !== id);
      if (id === this.activeSessionId) this.notice = `Could not cancel. ${error instanceof Error ? error.message : ''}`;
    }
  }

  private pruneCancellations() {
    this.cancellingSessions = this.cancellingSessions.filter((id) => this.liveTurns.has(id)
      || this.activity.get(id) === true
      || this.jobs.some((job) => job.id === id && job.state === 'running'));
  }

  selectNewProject(project: string) {
    if (!this.canConfigure || !this.isEmptyConversation || (project && !this.projectOptions.includes(project))) return;
    this.stageConversation(project, this.newModelChoice);
  }

  chooseModel(choice: string) {
    if (!this.canConfigure || !this.availableModels.some((model) => model.name === choice)) return;
    if (this.isEmptyConversation) this.stageConversation(this.activeSession?.project ?? this.newProject, choice);
    else this.pendingModelFork = choice;
  }

  cancelModelFork() { this.pendingModelFork = null; }

  async confirmModelFork() {
    const choice = this.pendingModelFork;
    const id = this.activeSessionId;
    const point = id ? this.forkPoints.get(id) : undefined;
    if (!choice || !id || !this.canConfigure) return;
    if (point === undefined) { this.controlsError = 'No durable message to fork. Refresh the conversation first.'; return; }
    const original = this.activeSession;
    const model = this.availableModels.find((item) => item.name === choice);
    if (!original || !model) { this.controlsError = 'This model preset is no longer available.'; return; }
    await this.control(async (client, current) => {
      const ack = await client.forkSession(id, point, choice);
      if (!current()) return;
      this.adoptSession(create(SessionInfoSchema, {
        id: ack.sessionId, role: original.role, source: Source.USER, project: original.project,
        provider: model.provider, model: model.model, parentSession: id,
      }), false);
      await this.loadHistory(ack.sessionId);
      await this.refreshStatus();
    });
  }

  async prepareThinking() {
    if (!this.canConfigure) return;
    await this.control(async (client, current) => {
      if (!this.activeSessionId) await this.createConversation(client, current);
      if (current()) await this.refreshStatus();
    });
  }

  async setThinking(thinking: string) {
    const id = this.activeSessionId;
    if (!id || !this.canConfigure || !this.sessionStatus?.supportedThinking.includes(thinking)) return;
    await this.control(async (client, current) => {
      const status = await client.setSessionThinking(id, thinking);
      if (current()) { this.statusRequest++; this.sessionStatus = status; this.statusLoading = false; this.statusError = ''; }
    });
  }

  async refreshStatus() {
    const client = this.client, id = this.activeSessionId, generation = this.generation;
    if (!client || !id || !this.canSend) return;
    const request = ++this.statusRequest;
    const activityVersion = this.activityVersions.get(id) ?? 0;
    this.statusLoading = true;
    const current = () => generation === this.generation && client === this.client && id === this.activeSessionId && request === this.statusRequest;
    try {
      const status = await client.fetchStatus(id);
      if (current()) {
        this.sessionStatus = status;
        if (status.turnRunning !== undefined && activityVersion === (this.activityVersions.get(id) ?? 0)) {
          this.activity.set(id, status.turnRunning);
        }
        this.pruneCancellations();
        this.activateContent();
        this.statusError = '';
      }
    } catch (error) {
      if (current()) this.statusError = `Could not refresh session status. ${error instanceof Error ? error.message : ''}`;
    } finally {
      if (current()) this.statusLoading = false;
    }
  }

  async refreshMemory() {
    const client = this.client, generation = this.generation;
    if (!client || this.connectionState !== 'connected') return;
    if (this.memoryInflight !== null) {
      this.memoryDirty = true;
      return;
    }
    const token = ++this.memoryToken;
    this.memoryInflight = token;
    this.memory.loading = true;
    const current = () => generation === this.generation && client === this.client && token === this.memoryToken;
    try {
      do {
        this.memoryDirty = false;
        const reply = await client.listMemoryChanges();
        if (!current()) return;
        if (this.memory.apply(reply)) this.revalidateMemoryRecord();
      } while (this.memoryDirty && current());
    } catch (error) {
      if (current()) this.memory.fail(`Could not load memory changes. ${errorMessage(error)}`);
    } finally {
      if (token === this.memoryToken) {
        this.memoryInflight = null;
        this.memoryDirty = false;
        if (current()) this.memory.loading = false;
      }
    }
  }

  async refreshMemoryView() {
    await this.refreshMemory();
    if (this.memoryRecord) this.revalidateMemoryRecord();
  }

  scheduleMemoryRefresh(delay = 120) {
    if (this.memoryTimer) return;
    this.memoryTimer = setTimeout(() => {
      this.memoryTimer = null;
      void this.refreshMemory();
    }, delay);
  }

  // Silent: another client's change must not move the reader.
  private revalidateMemoryRecord() {
    const view = this.memoryRecord;
    if (!view || view.state === 'loading') return;
    void this.openMemoryRecord(view.recordId, true);
  }

  async openMemoryRecord(recordId: string, silent = false) {
    const client = this.client, generation = this.generation;
    if (!client || this.connectionState !== 'connected') {
      if (!silent) this.memoryRecord = { recordId, state: 'error', record: null, error: 'Not connected to ARC. The record cannot be shown.', warning: '' };
      else if (this.memoryRecord?.recordId === recordId) this.memoryRecord = { ...this.memoryRecord, warning: 'Not connected to ARC. This record may be out of date.' };
      return;
    }
    const request = ++this.memoryRecordRequest;
    const current = () => generation === this.generation && client === this.client && request === this.memoryRecordRequest;
    const previous = silent && this.memoryRecord?.recordId === recordId ? this.memoryRecord : null;
    if (!silent) this.memoryRecord = { recordId, state: 'loading', record: null, error: '', warning: '' };
    try {
      const records = await client.listMemoryRecords();
      if (!current()) return;
      const record = records.find((item) => item.id === recordId) ?? null;
      if (previous && previous.state === (record ? 'active' : 'missing')
        && (record ? equals(MemoryRecordSchema, previous.record ?? record, record) : true)) {
        if (previous.warning) this.memoryRecord = { ...previous, warning: '' };
        return;
      }
      this.memoryRecord = { recordId, state: record ? 'active' : 'missing', record, error: '', warning: '' };
    } catch (error) {
      if (!current()) return;
      if (!silent) this.memoryRecord = { recordId, state: 'error', record: null, error: `Could not load this record. ${errorMessage(error)}`, warning: '' };
      else if (this.memoryRecord?.recordId === recordId) {
        this.memoryRecord = { ...this.memoryRecord, warning: 'Could not refresh this record. It may be out of date.' };
      }
    }
  }

  closeMemoryRecord() {
    this.memoryRecordRequest++;
    this.memoryRecord = null;
  }

  async removeMemoryRecord(recordId: string) {
    const client = this.client, generation = this.generation;
    if (!client || this.connectionState !== 'connected') {
      this.memory.setAction(recordId, { state: 'failed', message: 'Not connected to ARC. Nothing was removed.' });
      return;
    }
    if (this.memory.action(recordId)?.state === 'working') return;
    this.memory.setAction(recordId, { state: 'working', message: 'Removing…' });
    try {
      await client.deleteMemoryRecord(recordId);
      if (generation !== this.generation || client !== this.client) return;
      this.memory.setAction(recordId, null);
      this.scheduleMemoryRefresh(0);
      this.revalidateMemoryRecord();
    } catch (error) {
      if (generation !== this.generation || client !== this.client) return;
      this.memory.setAction(recordId, actionFailure(error, 'Removal may or may not have been recorded. Open Recent memory changes and press Refresh before trying again.'));
    }
  }

  async restoreMemoryRecord(recordId: string, deletedSeq: bigint) {
    const client = this.client, generation = this.generation;
    if (!client || this.connectionState !== 'connected') {
      this.memory.setAction(recordId, { state: 'failed', message: 'Not connected to ARC. Nothing was restored.' });
      return;
    }
    if (this.memory.action(recordId)?.state === 'working') return;
    this.memory.setAction(recordId, { state: 'working', message: 'Restoring…' });
    try {
      await client.restoreMemoryRecord(recordId, deletedSeq);
      if (generation !== this.generation || client !== this.client) return;
      this.memory.setAction(recordId, null);
      this.scheduleMemoryRefresh(0);
      this.revalidateMemoryRecord();
    } catch (error) {
      if (generation !== this.generation || client !== this.client) return;
      this.memory.setAction(recordId, actionFailure(error, 'Restore may or may not have been recorded. Open Recent memory changes and press Refresh before trying again.'));
    }
  }

  private resetControls() {
    this.navigation++;
    this.controlsRequest++;
    this.statusRequest++;
    this.controlsBusy = false;
    this.controlsError = '';
    this.pendingModelFork = null;
    this.sessionStatus = null;
    this.statusLoading = false;
    this.statusError = '';
  }

  private stageConversation(project: string, model: string) {
    const draft = this.draft;
    if (this.activeSessionId) this.newConversation();
    this.newProject = project;
    this.newModelChoice = model;
    this.choices[this.activeHostId] = { project, model };
    this.setDraft(draft);
  }

  private async control(action: (client: Client, current: () => boolean) => Promise<void>) {
    const client = this.client, generation = this.generation, navigation = this.navigation;
    if (!client || !this.canConfigure) return;
    const request = ++this.controlsRequest;
    const current = () => generation === this.generation && client === this.client && navigation === this.navigation && request === this.controlsRequest;
    this.controlsBusy = true;
    this.controlsError = '';
    try { await action(client, current); }
    catch (error) { if (current()) this.controlsError = error instanceof Error ? error.message : 'Conversation controls failed.'; }
    finally { if (current()) this.controlsBusy = false; }
  }

  private async createConversation(client: Client, current: () => boolean) {
    const project = this.newProject, choice = this.newModelChoice;
    const model = this.modelChoices.find((item) => item.role === SessionRole.CHAT && item.name === choice);
    if (!model) throw new Error('Choose an available model preset before sending.');
    if (project && !this.projectOptions.includes(project)) throw new Error('This project is no longer configured. Choose another project.');
    const ack = await client.createSession(project, choice);
    if (!current()) return;
    this.adoptSession(create(SessionInfoSchema, {
      id: ack.sessionId, source: Source.USER, role: SessionRole.CHAT,
      project, provider: model.provider, model: model.model,
    }), true);
  }

  private adoptSession(session: SessionInfo, empty: boolean) {
    this.rememberDraft();
    const oldId = this.activeSessionId;
    this.remoteSessions = [...this.remoteSessions.filter((item) => item.id !== session.id), session];
    this.activeSessionId = session.id;
    this.selected[this.activeHostId] = session.id;
    this.drafts[this.activeHostId] ??= {};
    this.drafts[this.activeHostId][session.id] = this.draft;
    if (oldId === null) this.drafts[this.activeHostId].__new__ = '';
    this.pendingModelFork = null;
    this.sessionStatus = null;
    this.statusRequest++;
    if (empty) this.histories.set(session.id, []);
    this.activateContent();
    this.persist();
  }

  dispose() {
    this.disposed = true;
    this.disconnect();
    this.generation++;
    this.sending = false;
    if (this.memoryTimer) clearTimeout(this.memoryTimer);
    this.memoryTimer = null;
    this.rememberDraft();
    this.persist();
  }

  private activate() {
    const host = this.activeHost;
    this.selectedProject = '';
    this.connectionState = host ? 'connecting' : 'unavailable';
    this.notice = '';
    this.resetControls();
    this.modelChoices = [];
    this.newProject = this.choices[this.activeHostId]?.project ?? '';
    this.newModelChoice = this.choices[this.activeHostId]?.model ?? '';
    this.sessions = [];
    this.jobs = [];
    this.remoteSessions = [];
    this.configuredProjects = [];
    this.liveJobs = [];
    this.histories.clear();
    this.forkPoints.clear();
    this.historyRequests.clear();
    this.historyMarks.clear();
    // Host-scoped: switching drops memory so no reply crosses hosts.
    if (this.memoryTimer) clearTimeout(this.memoryTimer);
    this.memoryTimer = null;
    this.memoryToken++;
    this.memoryInflight = null;
    this.memoryDirty = false;
    this.memoryRecordRequest++;
    this.memory = new MemoryChanges();
    this.memoryRecord = null;
    const remembered = this.selected[this.activeHostId];
    this.activeSessionId = remembered && remembered !== '__new__' ? remembered : null;
    this.draft = this.drafts[this.activeHostId]?.[draftKey(this.activeSessionId)] ?? '';
    this.pendingInputs = [...(this.inputs[this.activeHostId] ?? [])];
    this.activateContent();
    if (host) void this.connectRemote();
  }

  private activateContent() {
    const key = draftKey(this.activeSessionId);
    const turn = this.liveTurns.get(key);
    const steers = [...this.steerTurns].filter((item) => item.input.sessionId === this.activeSessionId);
    const echoes = steers.flatMap((item) => item.messages);
    this.messages = [...(this.activeSessionId ? this.histories.get(this.activeSessionId) ?? [] : []), ...(turn?.messages ?? []), ...echoes];
    this.sending = !!turn || steers.some((item) => !item.settled);
    this.sessionRunning = !!this.activeSessionId && this.activity.get(this.activeSessionId) === true;
    this.waitingForReply = turn?.waitingForReply || steers.some((item) => !item.settled && item.waitingForReply);
  }
  private rememberDraft() {
    if (!this.activeHostId) return;
    this.drafts[this.activeHostId] ??= {};
    this.drafts[this.activeHostId][draftKey(this.activeSessionId)] = this.draft;
  }
  private persist() {
    try {
      this.storage?.setItem(STORAGE_KEY, JSON.stringify({ hosts: this.hosts, activeHostId: this.activeHostId, selected: this.selected, drafts: this.drafts, inputs: this.inputs, choices: this.choices }));
      if (this.legacyStoragePresent) {
        this.storage?.removeItem(LEGACY_STORAGE_KEY);
        this.legacyStoragePresent = false;
      }
    } catch { /* Storage may be unavailable. */ }
  }

  private disconnect() {
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    if (this.refreshTimer) clearTimeout(this.refreshTimer);
    this.reconnectTimer = this.refreshTimer = null;
    this.client?.close();
    this.client = null;
    this.loading = false;
    this.resetControls();
    this.reconnectDelay = 1000;
    this.retireTurns();
  }

  private retireTurns() {
    for (const input of this.inputs[this.activeHostId] ?? []) {
      if (input.state === 'pending') input.state = 'uncertain';
    }
    this.pendingInputs = [...(this.inputs[this.activeHostId] ?? [])];
    this.liveTurns.clear();
    this.steerTurns.clear();
    this.activity.clear();
    this.activityVersions.clear();
    this.sessionRunning = false;
    this.cancellingSessions = [];
    this.sending = false;
    this.waitingForReply = false;
    this.persist();
  }

  private async connectRemote() {
    const host = this.activeHost;
    if (!host || this.disposed) return;
    const generation = this.generation;
    this.client?.close();
    const client = this.createClient(host.endpoint, (error) => {
      if (this.client !== client || generation !== this.generation || this.disposed) return;
      this.retireTurns();
      this.activateContent();
      this.connectionState = 'unavailable';
      this.notice = `${error.message} Reconnecting… Displayed history may be out of date.`;
      this.scheduleReconnect();
    });
    this.client = client;
    this.connectionState = 'connecting';
    try {
      await client.connect();
      if (generation !== this.generation || this.client !== client || this.disposed) return;
      await client.subscribe((notification) => this.onNotification(notification, generation));
      if (generation !== this.generation || this.client !== client || this.disposed) return;
      this.memory.beginConnection();
      this.reconnectDelay = 1000;
      const selected = this.activeSessionId;
      await this.refreshRemote(true);
      if (generation !== this.generation || this.client !== client) return;
      if (this.activeSessionId && this.activeSessionId === selected && !this.liveTurns.has(this.activeSessionId)) await this.loadHistory(this.activeSessionId);
      void this.refreshStatus();
      void this.refreshMemory();
    } catch (error) {
      if (generation !== this.generation || this.client !== client || this.disposed) return;
      this.connectionState = 'unavailable';
      this.notice = `Could not connect to ARC. ${error instanceof Error ? error.message : ''} Reconnecting…`;
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect() {
    if (this.reconnectTimer || this.disposed) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connectRemote();
    }, this.reconnectDelay);
    this.reconnectDelay = Math.min(this.reconnectDelay * 2, 10000);
  }

  private async refreshRemote(initial = false) {
    const client = this.client, generation = this.generation;
    if (!client || (this.connectionState !== 'connected' && !initial)) return;
    const request = ++this.listRequest;
    const projectsVersion = this.projectVersion, modelsVersion = this.modelVersion;
    try {
      const [sessions, jobs, projects, models] = await Promise.all([client.listSessions(), client.listJobs(), client.listProjects(), client.listModels()]);
      if (generation !== this.generation || this.client !== client || request !== this.listRequest) return;
      if (initial) {
        this.connectionState = 'connected';
        this.notice = '';
      }
      this.remoteSessions = sessions;
      // A list pushed while this reply was in flight is newer than it.
      if (projectsVersion === this.projectVersion) this.applyProjects(projects);
      if (modelsVersion === this.modelVersion) this.applyModels(models);
      this.liveJobs = jobs;
      this.sessions = conversationSessions(sessions, { showAbandoned: true });
      this.jobs = jobSummaries(jobs);
      this.pruneCancellations();
      const remembered = this.selected[this.activeHostId];
      const first = conversationSessions(sessions).at(0);
      if (!this.activeSessionId && remembered !== '__new__' && !this.liveTurns.has('__new__') && first) {
        this.selectSession(first.id);
      } else if (this.activeSessionId && !sessions.some((session) => session.id === this.activeSessionId)
        && !jobs.some((job) => job.sessionId === this.activeSessionId) && !this.liveTurns.has(this.activeSessionId) && !this.controlsBusy) {
        const fallback = conversationSessions(sessions, {}).at(0);
        if (fallback) this.selectSession(fallback.id);
        else this.newConversation();
      }
    } catch (error) {
      if (initial) throw error;
      if (generation === this.generation && this.client === client) this.notice = `Could not refresh sessions. ${error instanceof Error ? error.message : ''}`;
    }
  }

  private applyProjects(projects: ProjectInfo[]) {
    this.configuredProjects = projects.map((project) => project.name).sort();
    if (this.selectedProject && !this.configuredProjects.includes(this.selectedProject)) this.selectedProject = '';
    if (!this.newProject || this.configuredProjects.includes(this.newProject)) return;
    this.newProject = '';
    const choice = this.choices[this.activeHostId];
    if (!choice) return;
    this.choices[this.activeHostId] = { ...choice, project: '' };
    this.persist();
  }

  private applyModels(models: ModelChoice[]) {
    this.modelChoices = models;
    const offered = models.some((model) => model.role === SessionRole.CHAT && model.name === this.newModelChoice);
    if (offered) return;
    this.newModelChoice = models.find((model) => model.role === SessionRole.CHAT && model.selected)?.name
      ?? models.find((model) => model.role === SessionRole.CHAT)?.name ?? '';
  }

  private async loadHistory(id: string, completedTurn?: Turn) {
    const client = this.client, generation = this.generation;
    const observing = () => (this.liveTurns.has(id) && this.liveTurns.get(id) !== completedTurn)
      || [...this.steerTurns].some((turn) => turn.input.sessionId === id && !turn.settled && turn !== completedTurn);
    if (!client || this.connectionState !== 'connected' || observing()) return;
    const request = (this.historyRequests.get(id) ?? 0) + 1;
    this.historyRequests.set(id, request);
    if (this.activeSessionId === id) this.loading = true;
    try {
      const history = await client.fetchHistory(id);
      if (generation !== this.generation || this.client !== client || this.historyRequests.get(id) !== request
        || observing()) return;
      this.histories.set(id, historyMessages(history));
      this.historyMarks.set(id, history.entries.at(-1)?.seq ?? 0n);
      if (completedTurn && this.liveTurns.get(id) === completedTurn) this.liveTurns.delete(id);
      const users = history.entries.flatMap((entry) => entry.entry.case === 'message'
        && entry.entry.value.role === Role.USER && entry.entry.value.source === Source.USER
        ? [{ seq: entry.seq, content: entry.entry.value.content }] : []);
      const matched = new Set<bigint>();
      for (const turn of this.steerTurns) {
        if (turn.input.sessionId !== id || !turn.settled || turn.input.state !== 'accepted') continue;
        const match = users.find((user) => user.seq > turn.afterSeq && !matched.has(user.seq) && user.content === turn.input.content);
        if (match) {
          matched.add(match.seq);
          this.steerTurns.delete(turn);
          for (const remaining of this.steerTurns) {
            if (remaining.input.sessionId === id && remaining.afterSeq < match.seq) remaining.afterSeq = match.seq;
          }
          this.dismissInput(turn.input.id);
        }
      }
      const point = history.entries.findLast((entry) => entry.entry.case === 'message'
        && entry.entry.value.source !== Source.SYSTEM && (entry.entry.value.role === Role.USER || entry.entry.value.role === Role.ASSISTANT));
      if (point) this.forkPoints.set(id, point.seq);
      else this.forkPoints.delete(id);
      if (this.activeSessionId === id) this.activateContent();
    } catch (error) {
      if (generation === this.generation && this.client === client && this.activeSessionId === id) {
        this.notice = `Could not load conversation. ${error instanceof Error ? error.message : ''}`;
      }
    } finally {
      if (generation === this.generation && this.activeSessionId === id && this.historyRequests.get(id) === request) this.loading = false;
    }
  }

  private onNotification(notification: Notification, generation: number) {
    if (generation !== this.generation) return;
    if (notification.event.case === 'reviewChanged') {
      this.scheduleMemoryRefresh();
      return;
    }
    if (notification.event.case === 'modelsChanged') {
      this.modelVersion++;
      this.applyModels(notification.event.value.choices);
      return;
    }
    if (notification.event.case === 'projectsChanged') {
      this.projectVersion++;
      this.applyProjects(notification.event.value.projects);
      return;
    }
    if (notification.event.case === 'sessionActivity') {
      const { sessionId, running } = notification.event.value;
      this.activityVersions.set(sessionId, (this.activityVersions.get(sessionId) ?? 0) + 1);
      this.activity.set(sessionId, running);
      this.pruneCancellations();
      if (sessionId === this.activeSessionId) {
        this.activateContent();
        if (!running) void this.loadHistory(sessionId);
      }
      return;
    }
    if (notification.event.case === 'jobChanged') {
      const job = notification.event.value;
      const index = this.liveJobs.findIndex((item) => item.sessionId === job.sessionId);
      if (index < 0) this.liveJobs = [job, ...this.liveJobs];
      else this.liveJobs = this.liveJobs.map((item, row) => row === index ? job : item);
      this.jobs = jobSummaries(this.liveJobs);
      this.pruneCancellations();
    }
    if (notification.event.case !== 'sessionAppended' && notification.event.case !== 'jobChanged') return;
    if (this.refreshTimer) return;
    this.refreshTimer = setTimeout(() => {
      this.refreshTimer = null;
      if (generation !== this.generation) return;
      void this.refreshRemote();
      if (this.activeSessionId && !this.liveTurns.has(this.activeSessionId)) void this.loadHistory(this.activeSessionId);
      void this.refreshStatus();
    }, 120);
  }

  private paintStream() {
    if (this.framePending) return;
    this.framePending = true;
    const paint = () => {
      this.framePending = false;
      if (!this.disposed && this.activeHost) this.activateContent();
    };
    if (typeof requestAnimationFrame === 'function') requestAnimationFrame(paint);
    else queueMicrotask(paint);
  }

  private streamFrame(turn: Turn, frame: ServerFrame) {
    const msg = frame.msg;
    if (msg.case === 'messageAccepted') {
      const id = msg.value.sessionId, oldId = turn.input.sessionId;
      turn.input.state = 'accepted';
      turn.input.sessionId = id;
      turn.messages[0].delivery = undefined;
      if (!this.steerTurns.has(turn)) {
        this.liveTurns.delete(turn.key);
        turn.key = id;
        this.liveTurns.set(id, turn);
      }
      if (this.activeSessionId === oldId) {
        this.rememberDraft();
        this.activeSessionId = id;
        this.selected[this.activeHostId] = id;
        if (oldId === null) this.drafts[this.activeHostId][id] = this.draft;
      }
      this.pendingInputs = [...(this.inputs[this.activeHostId] ?? [])];
      this.persist();
    } else if (msg.case === 'delta') {
      if (!msg.value.text) return;
      turn.waitingForReply = false;
      let tail = turn.messages.at(-1);
      if (!tail || tail.tools || !tail.streaming) {
        tail = { id: `${turn.input.id}-reply-${turn.messages.length}`, role: 'arc', content: '', streaming: true };
        turn.messages.push(tail);
      }
      tail.content += msg.value.text;
    } else if (msg.case === 'toolCallStarted') {
      turn.waitingForReply = false;
      const value = msg.value;
      const tail = turn.messages.at(-1);
      if (tail) tail.streaming = false;
      turn.messages.push({ id: `${turn.input.id}-tool-${value.callId}`, role: 'arc', content: '', tools: [{
        id: value.callId, name: value.name, arguments: value.argumentsJson, output: '', state: 'running',
      }] });
    } else if (msg.case === 'toolCallEnded') {
      const value = msg.value;
      const tool = turn.messages.flatMap((message) => message.tools ?? []).find((tool) => tool.id === value.callId);
      if (tool) {
        tool.output = value.content;
        tool.state = toolState(value.outcome);
      }
    } else if (msg.case === 'streamEnd') {
      if (!msg.value.queued && msg.value.groundingJson) {
        const replies = turn.messages.filter((message) => message.role === 'arc' && !!message.content);
        let codepoints = 0;
        let bytes = 0;
        for (const reply of replies) {
          reply.groundingJson = msg.value.groundingJson;
          reply.groundingOffset = codepoints;
          reply.groundingByteOffset = bytes;
          reply.groundingEnd = false;
          codepoints += Array.from(reply.content).length;
          bytes += byteLength(reply.content);
        }
        if (replies.at(-1)) replies.at(-1)!.groundingEnd = true;
      }
    }
    this.paintStream();
  }

  private async sendRemote() {
    if (!this.canSubmit) return;
    if (!this.activeSessionId) {
      const navigation = this.navigation;
      const draft = this.draft;
      await this.control(async (client, current) => { await this.createConversation(client, current); });
      if (navigation !== this.navigation || !this.activeSessionId || this.controlsError || !this.canSend || this.draft !== draft) return;
    }
    const client = this.client, generation = this.generation, hostId = this.activeHostId;
    const key = draftKey(this.activeSessionId);
    if (!client || this.connectionState !== 'connected' || !this.draft.trim() || this.loading || this.controlsBusy
      || this.pendingInputs.some((item) => item.sessionId === this.activeSessionId && item.state === 'pending')) return;
    const input: PendingInput = { id: globalThis.crypto.randomUUID(), sessionId: this.activeSessionId, content: this.draft, state: 'pending' };
    const turn: Turn = { input, key, waitingForReply: true, afterSeq: this.historyMarks.get(key) ?? 0n,
      messages: [{ id: input.id, role: 'you', content: input.content, delivery: 'pending' }] };
    this.inputs[hostId] ??= [];
    this.inputs[hostId].push(input);
    this.pendingInputs = [...this.inputs[hostId]];
    const steering = !!input.sessionId && (this.activity.get(input.sessionId) === true || this.liveTurns.has(input.sessionId)
      || this.jobs.some((job) => job.id === input.sessionId && job.state === 'running'));
    if (steering) { turn.waitingForReply = false; this.steerTurns.add(turn); }
    else this.liveTurns.set(key, turn);
    this.draft = '';
    this.rememberDraft();
    this.persist();
    this.activateContent();
    try {
      const end = await client.sendMessage(input.sessionId ?? undefined, input.content, (frame) => {
        if (generation === this.generation && this.client === client) this.streamFrame(turn, frame);
      });
      if (generation !== this.generation || this.client !== client) return;
      if (end.queued) {
        turn.queued = true;
        this.steerTurns.add(turn);
        this.notice = 'Message accepted into the running turn.';
      } else {
        this.dismissInput(input.id);
      }
      if (!end.queued && (end.partial || end.stepCapped)) this.notice = 'ARC returned a partial reply.';
      else if (!end.queued) this.notice = '';
    } catch (error) {
      if (generation !== this.generation || this.client !== client) return;
      if (input.state === 'accepted') {
        this.dismissInput(input.id);
        this.notice = `Message accepted by ARC; reply observation stopped. Refresh history to check the outcome. ${error instanceof Error ? error.message : ''}`;
      } else {
        const uncertain = error instanceof ArcConnectionError && error.accepted !== false;
        input.state = uncertain ? 'uncertain' : 'rejected';
        if (uncertain) turn.messages[0].delivery = 'uncertain';
        else this.steerTurns.delete(turn);
        this.pendingInputs = [...this.inputs[hostId]];
        this.notice = uncertain ? 'Delivery is unknown. Check conversation history before sending this input again.'
          : `Message not accepted. ${error instanceof Error ? error.message : ''}`;
        this.persist();
      }
    } finally {
      if (generation === this.generation && this.client === client) {
        turn.settled = true;
        turn.waitingForReply = false;
        this.activateContent();
        if (input.sessionId && input.state === 'accepted' && !turn.queued) {
          for (const message of turn.messages) message.streaming = false;
          await this.loadHistory(input.sessionId, turn);
          if (generation !== this.generation || this.client !== client) return;
          if (this.liveTurns.get(turn.key) === turn) {
            this.histories.set(turn.key, [...(this.histories.get(turn.key) ?? []), ...turn.messages]);
            this.forkPoints.delete(turn.key);
          }
        }
        if (this.liveTurns.get(turn.key) === turn) this.liveTurns.delete(turn.key);
        this.pruneCancellations();
        this.activateContent();
        if (input.sessionId && input.state !== 'accepted') await this.loadHistory(input.sessionId);
        if (input.sessionId && input.state === 'accepted' && (turn.queued || this.steerTurns.has(turn))) void this.loadHistory(input.sessionId);
        await this.refreshRemote();
        void this.refreshStatus();
      }
    }
  }
}
