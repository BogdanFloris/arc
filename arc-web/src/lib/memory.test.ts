import { describe, expect, it } from 'vitest';
import { create } from '@bufbuild/protobuf';
import { TimestampSchema } from '@bufbuild/protobuf/wkt';
import { MemoryChange_Action, MemoryChangeSchema, MemoryChangesSchema } from './arc/gen/wire_pb';
import { MemoryRecord_Kind, Source } from './arc/gen/events_pb';
import {
  MEMORY_HISTORY_LIMIT, MEMORY_NOTICE_LIMIT, MemoryChanges, actionLabel, changeTime, changeTitle,
  kindLabel, normalizeChanges, sourceLabel,
} from './memory.svelte';

const change = (seq: number, action = MemoryChange_Action.SAVED, overrides: Record<string, unknown> = {}) =>
  create(MemoryChangeSchema, {
    seq: BigInt(seq), action, recordId: `m-${seq}`, title: `Record ${seq}`, namespace: 'global',
    kind: MemoryRecord_Kind.PREFERENCE, source: Source.MODEL, ...overrides,
  });

const reply = (changes: ReturnType<typeof change>[], revision = 0n) =>
  create(MemoryChangesSchema, { changes, revision });

describe('memory changes', () => {
  it('keeps the newest bounded history newest first without duplicating sequences', () => {
    const merged = normalizeChanges([3, 5, 4, 5, 3].map((seq) => change(seq)));
    expect(merged.map((item) => item.seq)).toEqual([5n, 4n, 3n]);
  });

  it('replaces the window with each reply instead of unioning rows', () => {
    const changes = new MemoryChanges();
    changes.apply(reply([change(2), change(1)], 2n));
    expect(changes.changes.map((item) => item.seq)).toEqual([2n, 1n]);
    changes.apply(reply([change(40, MemoryChange_Action.UPDATED, { title: 'New 40' }), change(39)], 40n));
    expect(changes.changes.map((item) => item.seq)).toEqual([40n, 39n]);
    expect(changes.changes[0].title).toBe('New 40');
  });

  it('returns at most the history limit when the daemon sends more', () => {
    const changes = new MemoryChanges();
    changes.apply(reply(Array.from({ length: MEMORY_HISTORY_LIMIT + 6 }, (_, index) => change(index + 1))));
    expect(changes.changes.length).toBe(MEMORY_HISTORY_LIMIT);
    expect(changes.changes[0].seq).toBe(BigInt(MEMORY_HISTORY_LIMIT + 6));
  });

  it('keeps the first reply quiet and notices only later saves and updates', () => {
    const changes = new MemoryChanges();
    expect(changes.notices).toEqual([]);
    changes.apply(reply([change(1), change(2)]));
    expect(changes.loaded).toBe(true);
    expect(changes.notices).toEqual([]);
    changes.apply(reply([change(4, MemoryChange_Action.REMOVED), change(3, MemoryChange_Action.UPDATED), change(2), change(1)]));
    expect(changes.notices.map((item) => item.seq)).toEqual([3n]);
  });

  it('shows a bounded set of live notices and forgets dismissed ones', () => {
    const changes = new MemoryChanges();
    changes.apply(reply([]));
    changes.apply(reply(Array.from({ length: MEMORY_NOTICE_LIMIT + 2 }, (_, index) => change(index + 1)).reverse()));
    expect(changes.notices.length).toBe(MEMORY_NOTICE_LIMIT);
    const newest = changes.notices[0].seq;
    changes.dismiss(newest);
    expect(changes.notices.map((item) => item.seq)).not.toContain(newest);
    expect(changes.changes.map((item) => item.seq)).toContain(newest);
  });

  it('keeps a notice only while its action is the newest for that record', () => {
    const changes = new MemoryChanges();
    changes.apply(reply([]));
    changes.apply(reply([change(3, MemoryChange_Action.SAVED, { recordId: 'm-keep' }), change(2, MemoryChange_Action.SAVED, { recordId: 'm-removed' })]));
    expect(changes.notices.map((item) => item.recordId)).toEqual(['m-keep', 'm-removed']);
    changes.apply(reply([
      change(4, MemoryChange_Action.REMOVED, { recordId: 'm-removed' }),
      change(3, MemoryChange_Action.SAVED, { recordId: 'm-keep' }),
      change(2, MemoryChange_Action.SAVED, { recordId: 'm-removed' }),
    ]));
    expect(changes.notices.map((item) => item.recordId)).toEqual(['m-keep']);
    expect(changes.changes.map((item) => item.seq)).toEqual([4n, 3n, 2n]);
  });

  it('suppresses a notice for a record that a newer change superseded', () => {
    const changes = new MemoryChanges();
    changes.apply(reply([]));
    changes.apply(reply([change(2, MemoryChange_Action.SAVED, { recordId: 'm-old' })]));
    expect(changes.notices.map((item) => item.recordId)).toEqual(['m-old']);
    changes.apply(reply([
      change(3, MemoryChange_Action.UPDATED, { recordId: 'm-new', supersededId: 'm-old' }),
      change(2, MemoryChange_Action.SAVED, { recordId: 'm-old' }),
    ]));
    expect(changes.notices.map((item) => item.recordId)).toEqual(['m-new']);
    expect(changes.changes.map((item) => item.recordId)).toEqual(['m-new', 'm-old']);
  });

  it('never turns a removal or a restoration into a live notice', () => {
    const changes = new MemoryChanges();
    changes.apply(reply([]));
    changes.apply(reply([change(2, MemoryChange_Action.RESTORED), change(1, MemoryChange_Action.REMOVED)]));
    expect(changes.notices).toEqual([]);
    expect(changes.changes.map((item) => item.action)).toEqual([MemoryChange_Action.RESTORED, MemoryChange_Action.REMOVED]);
  });

  it('keeps every reconnect quiet and lets a reset revision reveal later saves', () => {
    const changes = new MemoryChanges();
    changes.apply(reply([change(1), change(2)], 2n));
    changes.apply(reply([change(3), change(2), change(1)], 3n));
    expect(changes.notices.map((item) => item.seq)).toEqual([3n]);
    changes.beginConnection();
    changes.apply(reply([change(9), change(3), change(2), change(1)], 9n));
    expect(changes.notices).toEqual([]);
    changes.apply(reply([change(5), change(3), change(2), change(1)], 5n));
    expect(changes.notices).toEqual([]);
    changes.apply(reply([change(10), change(5)], 10n));
    expect(changes.notices.map((item) => item.seq)).toEqual([10n]);
  });

  it('keeps a failed refresh visible without dropping known history', () => {
    const changes = new MemoryChanges();
    changes.apply(reply([change(1)], 9n));
    changes.fail('Could not load memory changes.');
    expect(changes.changes.length).toBe(1);
    expect(changes.revision).toBe(9n);
    expect(changes.error).toBe('Could not load memory changes.');
    changes.apply(reply([change(2)], 10n));
    expect(changes.error).toBe('');
    expect(changes.revision).toBe(10n);
  });

  it('tracks per-record actions and clears them on request', () => {
    const changes = new MemoryChanges();
    changes.setAction('m-1', { state: 'working', message: 'Removing…' });
    expect(changes.action('m-1')?.state).toBe('working');
    changes.setAction('m-1', null);
    expect(changes.action('m-1')).toBeUndefined();
  });

  it('labels changes, kinds, sources, times, and titles honestly', () => {
    expect(actionLabel(MemoryChange_Action.SAVED)).toBe('Saved');
    expect(actionLabel(MemoryChange_Action.UPDATED)).toBe('Updated');
    expect(actionLabel(MemoryChange_Action.REMOVED)).toBe('Removed');
    expect(actionLabel(MemoryChange_Action.RESTORED)).toBe('Restored');
    expect(actionLabel(MemoryChange_Action.UNSPECIFIED)).toBe('Changed');
    expect(kindLabel(MemoryRecord_Kind.DECISION)).toBe('decision');
    expect(kindLabel(MemoryRecord_Kind.UNSPECIFIED)).toBe('unclassified');
    expect(sourceLabel(Source.USER)).toBe('user');
    expect(sourceLabel(Source.SYSTEM)).toBe('background');
    expect(sourceLabel(Source.UNSPECIFIED)).toBe('source unknown');
    expect(changeTime(undefined)).toBe('Time unknown');
    expect(changeTime(create(TimestampSchema, { seconds: 0n }))).toBe(new Date(0).toLocaleString());
    expect(changeTime(create(TimestampSchema, { seconds: 1_767_225_600n }))).not.toBe('Time unknown');
    expect(changeTitle(change(1, MemoryChange_Action.SAVED, { title: '', summary: 'Summary' }))).toBe('Summary');
    expect(changeTitle(change(1, MemoryChange_Action.SAVED, { title: '', summary: '' }))).toBe('m-1');
  });
});
