import { expect, test, type Page } from '@playwright/test';
import { create } from '@bufbuild/protobuf';
import { MemoryRecord_Kind, MemoryRecordSchema, Source, type MemoryRecord } from '../../src/lib/arc/gen/events_pb';
import { MemoryChangeSchema, MemoryChange_Action, type MemoryChange } from '../../src/lib/arc/gen/wire_pb';
import { fixtureDaemon } from '../fixtures/daemon';

const ENDPOINT = 'ws://127.0.0.1:8787/arc';
const BODY = `${Array.from({ length: 12 }, (_, index) => `Paragraph ${index + 1}: ${'detail '.repeat(24)}`).join('\n\n')}\n\nEND OF BODY`;

function record(overrides: Partial<MemoryRecord> = {}) {
  return create(MemoryRecordSchema, {
    id: 'm-training', kind: MemoryRecord_Kind.PREFERENCE, namespace: 'global',
    title: 'Training constraints', summary: 'Trains at home in the evenings.', body: BODY,
    provenance: { entries: [{ sessionId: 'sess-9', ts: { seconds: 1_767_225_600n, nanos: 0 } }] },
    ...overrides,
  });
}

function change(action: MemoryChange_Action, overrides: Partial<MemoryChange> = {}) {
  return create(MemoryChangeSchema, {
    seq: 1n, at: { seconds: 1_767_225_600n, nanos: 0 }, source: Source.MODEL, action,
    recordId: 'm-training', namespace: 'global', kind: MemoryRecord_Kind.PREFERENCE,
    title: 'Training constraints', summary: 'Trains at home in the evenings.', ...overrides,
  });
}

async function seed(page: Page, endpoints: string[]) {
  await page.addInitScript(({ hosts }) => {
    if (localStorage.getItem('arc-web.local.v1')) return;
    localStorage.setItem('arc-web.local.v1', JSON.stringify({
      hosts: hosts.map((endpoint, index) => ({ id: index === 0 ? 'test-daemon' : `test-daemon-${index}`,
        name: index === 0 ? 'Test daemon' : `Other daemon ${index}`, endpoint, kind: 'daemon' })),
      activeHostId: 'test-daemon', selected: { 'test-daemon': 'test-planning' }, drafts: {}, inputs: {}, choices: {},
    }));
  }, { hosts: endpoints });
  await page.goto('/');
  await expect(page.locator('.status')).toContainText('Connected');
}

async function connect(page: Page, attach: ReturnType<typeof fixtureDaemon>) {
  await page.routeWebSocket(ENDPOINT, (socket) => attach(socket));
  await seed(page, [ENDPOINT]);
}
test('a live memory save opens the full record without disturbing the draft or focus', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const attach = fixtureDaemon({
    memory: { records: [record()], changes: [change(MemoryChange_Action.SAVED)] },
  });
  await connect(page, attach);
  const composer = page.getByRole('textbox', { name: 'Message to ARC' });
  await composer.fill('unsent draft survives the sheet');
  await expect(page.locator('.main > .notice')).toHaveCount(0);

  attach.pushMemoryChange({ action: MemoryChange_Action.UPDATED, recordId: 'm-training', source: Source.MODEL, title: 'Training constraints', summary: 'Trains at home, evenings.' });
  const notice = page.locator('.memory-notice');
  await expect(notice).toHaveCount(1);
  await expect(notice.locator('.memory-action')).toHaveText('Updated');
  await expect(notice.locator('.memory-notice-title')).toHaveText('Training constraints');
  await expect(notice.locator('.memory-notice-meta')).toContainText('global');
  await expect(notice.locator('.memory-notice-meta')).toContainText('model');
  await expect(page.locator('.main > .notice')).toHaveCount(0);
  const transcriptBefore = await page.locator('.transcript').evaluate((el) => el.scrollTop);

  await notice.locator('.memory-notice-open').click();
  const detail = page.locator('.memory-detail');
  await expect(detail.locator('.memory-detail-title')).toHaveText('Training constraints');
  await expect(detail.locator('.memory-state')).toContainText('Active');
  await expect(detail.locator('.memory-body')).toContainText('Paragraph 1:');

  const metrics = await detail.evaluate((el) => ({ scrollHeight: el.scrollHeight, clientHeight: el.clientHeight }));
  expect(metrics.scrollHeight).toBeGreaterThan(metrics.clientHeight);
  const last = detail.locator('.memory-body p').last();
  await expect(last).toContainText('END OF BODY');
  const hidden = await last.boundingBox();
  const box = await detail.boundingBox();
  expect(hidden!.y).toBeGreaterThan(box!.y + box!.height - 1);
  await detail.evaluate((el) => el.scrollTo({ top: el.scrollHeight }));
  const revealed = await last.boundingBox();
  expect(revealed!.y + revealed!.height).toBeLessThanOrEqual(box!.y + box!.height + 1);

  await expect(detail.locator('.memory-provenance')).toContainText('sess-9');
  await page.getByRole('button', { name: 'Close' }).click();
  await expect(page.getByRole('dialog')).not.toBeVisible();
  await expect(composer).toHaveValue('unsent draft survives the sheet');
  const transcriptAfter = await page.locator('.transcript').evaluate((el) => el.scrollTop);
  expect(transcriptAfter).toBe(transcriptBefore);
  await expect(notice.locator('.memory-notice-open')).toBeFocused();
  await expect(notice).toHaveCount(1);
  await page.locator('.memory-notice-dismiss').click();
  await expect(page.locator('.memory-notice')).toHaveCount(0);
});

test('removal asks for confirmation, keeps the record while it is in flight, and undoes by deletion sequence', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 844 });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const attach = fixtureDaemon({
    memory: { records: [record()], changes: [change(MemoryChange_Action.SAVED)] },
    deleteGate: () => gate,
  });
  await connect(page, attach);

  await page.locator('.status-button').click();
  await page.getByRole('button', { name: 'Recent memory changes' }).click();
  await expect(page.getByRole('dialog')).toBeVisible();
  await expect(page.locator('.memory-row')).toHaveCount(1);
  await expect(page.locator('.memory-row-title')).toHaveText('Training constraints');
  await expect(page.locator('.memory-row-meta')).toContainText('preference · global · model');
  await page.locator('.memory-row').click();

  const detail = page.locator('.memory-detail');
  await expect(detail.locator('.memory-state')).toContainText('Active');
  await detail.getByRole('button', { name: 'Remove memory…' }).click();
  await expect(detail.locator('.memory-confirm')).toBeVisible();
  await detail.locator('.memory-confirm').getByRole('button', { name: 'Cancel' }).click();
  await expect(detail.locator('.memory-confirm')).toHaveCount(0);
  await expect(detail.locator('.memory-state')).toContainText('Active');

  await detail.getByRole('button', { name: 'Remove memory…' }).click();
  await detail.locator('.memory-confirm').getByRole('button', { name: 'Remove', exact: true }).click();
  await expect(detail.locator('.memory-issue')).toContainText('Removing…');
  await expect(detail.locator('.memory-body')).toContainText('Paragraph 1:');
  release();
  await expect(detail.locator('.memory-state')).toContainText('No longer active');
  await expect(detail.locator('.memory-body')).toHaveCount(0);
  await detail.getByRole('button', { name: 'Undo removal' }).click();
  await expect(detail.locator('.memory-state')).toContainText('Active');
  await expect(detail.locator('.memory-body')).toContainText('END OF BODY');
  await expect(detail.locator('.memory-issue')).toHaveCount(0);

  await page.getByRole('button', { name: 'Close' }).click();
  await expect(page.getByRole('dialog')).not.toBeVisible();
  await expect(page.locator('.status-button')).toBeFocused();
});

test('a record ARC no longer holds shows metadata only, never a historical body', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const attach = fixtureDaemon({
    memory: {
      records: [record()],
      changes: [change(MemoryChange_Action.UPDATED, {
        seq: 2n, recordId: 'm-superseded', title: 'Old guitar plan', summary: 'Earlier set of instruments.',
        kind: MemoryRecord_Kind.FACT,
      }), change(MemoryChange_Action.SAVED)],
    },
  });
  await connect(page, attach);
  await page.locator('.status-button').click();
  await page.getByRole('button', { name: 'Recent memory changes' }).click();
  await expect(page.locator('.memory-row')).toHaveCount(2);
  await page.locator('.memory-row').first().click();
  const detail = page.locator('.memory-detail');
  await expect(detail.locator('.memory-detail-title')).toHaveText('Old guitar plan');
  await expect(detail.locator('.memory-state')).toHaveText('No longer active');
  await expect(detail.locator('.memory-summary')).toHaveText('Earlier set of instruments.');
  await expect(detail.locator('.memory-body')).toHaveCount(0);
  await expect(detail).not.toContainText('END OF BODY');
  await expect(detail.getByRole('button', { name: 'Undo removal' })).toHaveCount(0);
  await expect(detail.getByRole('button', { name: 'Remove memory…' })).toHaveCount(0);
  await expect(detail.locator('.memory-missing')).not.toContainText('undone');
});

test('Refresh reloads the history and revalidates the open record in place', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const attach = fixtureDaemon({ memory: { records: [record()], changes: [change(MemoryChange_Action.SAVED)] } });
  await connect(page, attach);
  await page.locator('.status-button').click();
  await page.getByRole('button', { name: 'Recent memory changes' }).click();
  await expect(page.locator('.memory-row')).toHaveCount(1);
  await page.locator('.memory-row').click();
  const detail = page.locator('.memory-detail');
  await expect(detail.locator('.memory-detail-title')).toHaveText('Training constraints');

  attach.setMemoryRecords([]);
  attach.pushMemoryChange({ action: MemoryChange_Action.REMOVED, recordId: 'm-training', source: Source.USER, title: 'Training constraints' }, { silent: true });
  await expect(detail.locator('.memory-state')).toContainText('Active');
  await detail.getByRole('button', { name: 'Refresh', exact: true }).click();
  await expect(detail.locator('.memory-state')).toHaveText('No longer active');
  await expect(detail.locator('.memory-body')).toHaveCount(0);
  await expect(detail.getByRole('button', { name: 'Undo removal' })).toBeVisible();
  await expect(detail.getByRole('button', { name: 'Refresh', exact: true })).toBeFocused();

  await detail.getByRole('button', { name: 'Recent changes' }).click();
  await expect(page.locator('.memory-row')).toHaveCount(2);
  await expect(page.locator('.memory-row-title').first()).toHaveText('Training constraints');
});

test('switching hosts never shows the previous host memory, even when its read lands late', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  let release!: () => void;
  const late = new Promise<void>((resolve) => { release = resolve; });
  const first = fixtureDaemon({
    memory: { records: [record({ id: 'm-a', title: 'Host A memory' })], changes: [
      change(MemoryChange_Action.SAVED, { recordId: 'm-a', title: 'Host A memory' }),
    ] },
    memoryGate: () => late,
  });
  const second = fixtureDaemon({
    memory: { records: [record({ id: 'm-b', title: 'Host B memory' })], changes: [
      change(MemoryChange_Action.SAVED, { recordId: 'm-b', title: 'Host B memory' }),
    ] },
  });
  const endpoints = ['ws://127.0.0.1:8787/arcA', 'ws://127.0.0.1:8787/arcB'];
  await page.routeWebSocket(endpoints[0], (socket) => first(socket));
  await page.routeWebSocket(endpoints[1], (socket) => second(socket));
  await seed(page, endpoints);

  await page.locator('.icon-button[aria-label="Settings"]').click();
  await page.locator('.host-select').filter({ hasText: 'Other daemon 1' }).click();
  await expect(page.locator('.status')).toContainText('Other daemon 1');
  await page.getByRole('button', { name: 'Close' }).click();
  await page.locator('.status-button').click();
  await page.getByRole('button', { name: 'Recent memory changes' }).click();
  await expect(page.locator('.memory-row')).toHaveCount(1);
  await expect(page.locator('.memory-row-title')).toHaveText('Host B memory');
  release();
  await page.waitForTimeout(400);
  await expect(page.locator('.memory-row')).toHaveCount(1);
  await expect(page.locator('body')).not.toContainText('Host A memory');
});
