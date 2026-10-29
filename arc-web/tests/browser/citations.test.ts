import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { expect, test, type Page, type WebSocketRoute } from '@playwright/test';
import { Role, SessionRole, Source, ToolOutcome } from '../../src/lib/arc/gen/events_pb';
import {
  ClientFrameSchema, ServerFrameSchema, SessionInfoSchema, SessionListSchema, JobListSchema,
  SessionHistorySchema, HistoryEntrySchema, HistoryMessageSchema, HistoryToolCallSchema,
  HistoryToolResultSchema, HistoryServerCallSchema, MessageAcceptedSchema, DeltaSchema,
  ToolCallStartedSchema, ToolCallEndedSchema, StreamEndSchema, ProjectListSchema, ModelListSchema,
  ModelChoiceSchema, SessionStatusSchema, type SessionHistory,
} from '../../src/lib/arc/gen/wire_pb';

const MARK_A = '\uE200cite\uE202turn0search0\uE201';
const MARK_B = '\uE200cite\uE202turn0search1\uE201';
const MARK_UNKNOWN = '\uE200cite\uE202turn9search9\uE201';
const SESSION = 'citations-chat';
const ENDPOINT = 'ws://127.0.0.1:8787/citations';

function annotation(url: string, title: string, start: number, end: number) {
  return { type: 'url_citation', url, title, start_index: start, end_index: end };
}

function message(seq: bigint, content: string, groundingJson = '') {
  return create(HistoryEntrySchema, {
    seq,
    entry: {
      case: 'message',
      value: create(HistoryMessageSchema, {
        role: Role.ASSISTANT, source: Source.MODEL, content, groundingJson,
      }),
    },
  });
}

function user(seq: bigint, content: string) {
  return create(HistoryEntrySchema, {
    seq,
    entry: { case: 'message', value: create(HistoryMessageSchema, { role: Role.USER, source: Source.USER, content }) },
  });
}

function combinedContent() {
  return `Earlier ${MARK_A} and later ${MARK_B}.\n\nUnknown ${MARK_UNKNOWN}.\n\n\\(x_{b,t}\\)\n\n\`${MARK_A}\``;
}

function combinedGrounding() {
  const content = combinedContent();
  const a = content.indexOf(MARK_A);
  const b = content.indexOf(MARK_B);
  return JSON.stringify({
    groundingChunks: [{ web: { uri: 'https://chunk.example/page', title: 'Chunk source' } }],
    annotations: [
      annotation('https://a.example/x', 'Source A', a, a + MARK_A.length),
      annotation('https://b.example/y', 'Source B', b, b + MARK_B.length),
    ],
  });
}

function historicalHistory(): SessionHistory {
  const content = combinedContent();
  return create(SessionHistorySchema, {
    sessionId: SESSION,
    entries: [
      user(1n, 'Show citations'),
      message(2n, content, combinedGrounding()),
    ],
  });
}

function liveHistory(): SessionHistory {
  const content = `Earlier ${MARK_A} and later ${MARK_B}.`;
  return create(SessionHistorySchema, {
    sessionId: SESSION,
    entries: [
      user(1n, 'Show citations'),
      user(2n, 'Live question'),
      message(3n, content, combinedGrounding()),
      create(HistoryEntrySchema, {
        seq: 4n,
        entry: { case: 'serverCall', value: create(HistoryServerCallSchema, {
          name: 'web_search',
          argumentsJson: JSON.stringify({ type: 'web_search_call', id: 'ws_1', status: 'in_progress' }),
          responseJson: JSON.stringify({ type: 'web_search_call', id: 'ws_1', status: 'completed', action: { type: 'search', query: 'codex query' } }),
        }) },
      }),
      create(HistoryEntrySchema, {
        seq: 5n,
        entry: { case: 'toolCall', value: create(HistoryToolCallSchema, { callId: 'fetch-1', name: 'web_fetch', argumentsJson: JSON.stringify({ url: 'https://fetch.example/page' }) }) },
      }),
      create(HistoryEntrySchema, {
        seq: 6n,
        entry: { case: 'toolResult', value: create(HistoryToolResultSchema, { callId: 'fetch-1', outcome: ToolOutcome.OK, content: 'fetched' }) },
      }),
    ],
  });
}

async function setup(page: Page) {
  let history = historicalHistory();
  let pendingHistory: (() => void) | undefined;
  let gateHistory = false;
  await page.addInitScript(({ session }) => localStorage.setItem('arc-web.local.v1', JSON.stringify({
    hosts: [{ id: 'citations-test', name: 'Citation daemon', endpoint: 'ws://127.0.0.1:8787/citations', kind: 'daemon' }],
    activeHostId: 'citations-test', selected: { 'citations-test': session }, drafts: {}, inputs: {},
  })), { session: SESSION });
  await page.routeWebSocket(ENDPOINT, (route: WebSocketRoute) => route.onMessage((data) => {
    const request = fromBinary(ClientFrameSchema, new Uint8Array(data as Buffer));
    const reply = (msg: Parameters<typeof create<typeof ServerFrameSchema>>[1]['msg']) =>
      route.send(Buffer.from(toBinary(ServerFrameSchema, create(ServerFrameSchema, { requestId: request.requestId, msg }))));
    switch (request.msg.case) {
      case 'listSessions':
        reply({ case: 'sessionList', value: create(SessionListSchema, { sessions: [
          create(SessionInfoSchema, { id: SESSION, title: 'Citations', source: Source.USER }),
        ] }) });
        break;
      case 'listJobs': reply({ case: 'jobList', value: create(JobListSchema) }); break;
      case 'listProjects': reply({ case: 'projectList', value: create(ProjectListSchema) }); break;
      case 'listModels': reply({ case: 'modelList', value: create(ModelListSchema, { choices: [
        create(ModelChoiceSchema, { role: SessionRole.CHAT, name: 'default', provider: 'openai', model: 'gpt-test', selected: true }),
      ] }) }); break;
      case 'fetchStatus':
      case 'setSessionThinking':
        reply({ case: 'sessionStatus', value: create(SessionStatusSchema, {
          sessionId: SESSION, effectiveThinking: 'low', supportedThinking: ['low', 'medium', 'high'],
        }) });
        break;
      case 'fetchHistory': {
        const send = () => reply({ case: 'sessionHistory', value: history });
        if (gateHistory) pendingHistory = send;
        else send();
        break;
      }
      case 'sendMessage': {
        const content = `Earlier ${MARK_A} and later ${MARK_B}.`;
        void (async () => {
          reply({ case: 'messageAccepted', value: create(MessageAcceptedSchema, { sessionId: SESSION }) });
          reply({ case: 'delta', value: create(DeltaSchema, { sessionId: SESSION, text: content.slice(0, content.indexOf(' and later')) }) });
          reply({ case: 'toolCallStarted', value: create(ToolCallStartedSchema, { sessionId: SESSION, callId: 'live-1', name: 'lookup', argumentsJson: '{}' }) });
          reply({ case: 'toolCallEnded', value: create(ToolCallEndedSchema, { sessionId: SESSION, callId: 'live-1', outcome: ToolOutcome.OK, content: 'ok' }) });
          reply({ case: 'delta', value: create(DeltaSchema, { sessionId: SESSION, text: content.slice(content.indexOf(' and later')) }) });
          history = liveHistory();
          reply({ case: 'streamEnd', value: create(StreamEndSchema, { sessionId: SESSION, groundingJson: combinedGrounding() }) });
        })();
        break;
      }
    }
  }));
  await page.goto('/');
  await expect(page.locator('.status')).toContainText('Connected');
  return {
    gateHistory() { gateHistory = true; },
    releaseHistory() { gateHistory = false; pendingHistory?.(); pendingHistory = undefined; },
  };
}

test('history renders math, cited links, unavailable markers, and literal code at phone width', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await setup(page);
  const body = page.locator('.message .markdown').last();
  await expect(body.locator('.katex').first()).toBeVisible();
  await expect(body.locator('sup.citation a')).toHaveCount(2);
  await expect(body.locator('sup.citation a').first()).toHaveAttribute('href', 'https://a.example/x');
  await expect(body.locator('sup.citation-unavailable')).toHaveText('[source unavailable]');
  await expect(body.locator('code').filter({ hasText: MARK_A })).toHaveCount(1);
  await expect(page.locator('.sources')).toContainText('Chunk source');
  await expect(page.locator('.sources a[href="https://a.example/x"]')).toHaveCount(1);
  await expect(page.locator('.sources a[href="https://b.example/y"]')).toHaveCount(1);
  await expect(page.locator('.sources a[href^="javascript:"]')).toHaveCount(0);
});

test('live completion shows grounded citations before history reload and keeps them after reload', async ({ page }) => {
  const server = await setup(page);
  server.gateHistory();
  await page.getByRole('textbox', { name: 'Message to ARC' }).fill('Live question');
  await page.getByRole('button', { name: 'Send', exact: true }).click();
  await expect(page.locator('sup.citation a')).toHaveCount(4);
  await expect(page.locator('.sources').last()).toContainText('Source A');
  server.releaseHistory();
  await expect(page.locator('.sources').last()).toContainText('Source A');
  await expect(page.locator('.tool-name').filter({ hasText: 'codex query' })).toHaveCount(1);
  await expect(page.locator('.tool-name').filter({ hasText: 'https://fetch.example/page' })).toHaveCount(1);
  await page.reload();
  await expect(page.locator('.status')).toContainText('Connected');
  await expect(page.locator('.sources').last()).toContainText('Source A');
  await expect(page.locator('sup.citation a')).toHaveCount(2);
  await expect(page.locator('.tool-name').filter({ hasText: 'codex query' })).toHaveCount(1);
});
