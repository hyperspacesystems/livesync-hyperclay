const { liveSync } = require('../../index.js');

// Mock Express res — captures write() calls into a log.
function mockRes() {
  const writes = [];
  return {
    writes,
    write(msg) { writes.push(msg); },
    get count() { return writes.length; }
  };
}

function parseSSE(msg) {
  // "data: {...}\n\n" → {...}
  const m = msg.match(/^data: (.+)\n\n$/);
  return m ? JSON.parse(m[1]) : null;
}

describe('subscribe / broadcast key isolation', () => {
  test('same key delivers', () => {
    const res = mockRes();
    liveSync.subscribe('alice:blog/post.html', res);
    liveSync.broadcast('alice:blog/post.html', { html: '<p>hi</p>', sender: 'A' });
    expect(res.count).toBe(1);
    const msg = parseSSE(res.writes[0]);
    expect(msg).toMatchObject({ html: '<p>hi</p>', sender: 'A' });
    expect(typeof msg.seq).toBe('number');
    liveSync.unsubscribe('alice:blog/post.html', res);
  });

  test('different keys do not cross-deliver', () => {
    const alice = mockRes();
    const bob = mockRes();
    liveSync.subscribe('alice:post.html', alice);
    liveSync.subscribe('bob:post.html', bob);
    liveSync.broadcast('alice:post.html', { html: 'A', sender: 'x' });
    expect(alice.count).toBe(1);
    expect(bob.count).toBe(0);
    liveSync.unsubscribe('alice:post.html', alice);
    liveSync.unsubscribe('bob:post.html', bob);
  });

  test('unsubscribe removes the subscriber', () => {
    const res = mockRes();
    liveSync.subscribe('t:isolate.html', res);
    liveSync.unsubscribe('t:isolate.html', res);
    liveSync.broadcast('t:isolate.html', { html: 'x', sender: 'x' });
    expect(res.count).toBe(0);
  });

  test('multiple subscribers on same channel all receive', () => {
    const r1 = mockRes();
    const r2 = mockRes();
    liveSync.subscribe('t:multi.html', r1);
    liveSync.subscribe('t:multi.html', r2);
    liveSync.broadcast('t:multi.html', { html: 'x', sender: 'y' });
    expect(r1.count).toBe(1);
    expect(r2.count).toBe(1);
    liveSync.unsubscribe('t:multi.html', r1);
    liveSync.unsubscribe('t:multi.html', r2);
  });
});

describe('broadcast stamps a monotonic seq', () => {
  test('consecutive broadcasts produce strictly increasing seq', () => {
    const res = mockRes();
    liveSync.subscribe('t:seq.html', res);
    // Three back-to-back broadcasts — on fast machines all three land in the
    // same ms, which exercises the tie-break branch (lastSeq + 1).
    liveSync.broadcast('t:seq.html', { html: 'a', sender: 'x' });
    liveSync.broadcast('t:seq.html', { html: 'b', sender: 'x' });
    liveSync.broadcast('t:seq.html', { html: 'c', sender: 'x' });

    const seqs = res.writes.map(w => parseSSE(w).seq);
    expect(seqs.length).toBe(3);
    expect(seqs[0]).toBeLessThan(seqs[1]);
    expect(seqs[1]).toBeLessThan(seqs[2]);
    liveSync.unsubscribe('t:seq.html', res);
  });

  test('seq advances across different channels', () => {
    const r1 = mockRes();
    const r2 = mockRes();
    liveSync.subscribe('t:seq-a.html', r1);
    liveSync.subscribe('t:seq-b.html', r2);
    liveSync.broadcast('t:seq-a.html', { html: 'a', sender: 'x' });
    liveSync.broadcast('t:seq-b.html', { html: 'b', sender: 'x' });

    const s1 = parseSSE(r1.writes[0]).seq;
    const s2 = parseSSE(r2.writes[0]).seq;
    expect(s1).toBeLessThan(s2);
    liveSync.unsubscribe('t:seq-a.html', r1);
    liveSync.unsubscribe('t:seq-b.html', r2);
  });
});

describe('broadcast forwards identityMap when present', () => {
  test('identityMap is included in the SSE payload when defined', () => {
    const res = mockRes();
    liveSync.subscribe('t:idmap.html', res);
    liveSync.broadcast('t:idmap.html', {
      html: '<p>hi</p>',
      sender: 'A',
      identityMap: { '': 'A:1', '0': 'A:2' }
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.identityMap).toEqual({ '': 'A:1', '0': 'A:2' });
    liveSync.unsubscribe('t:idmap.html', res);
  });

  test('identityMap is absent (not undefined) when not provided', () => {
    const res = mockRes();
    liveSync.subscribe('t:idmap-absent.html', res);
    liveSync.broadcast('t:idmap-absent.html', { html: 'x', sender: 'A' });
    const raw = res.writes[0];
    expect(raw).not.toContain('identityMap');
    const msg = parseSSE(raw);
    expect('identityMap' in msg).toBe(false);
    liveSync.unsubscribe('t:idmap-absent.html', res);
  });

  test('broadcastToUser never carries identityMap even if passed', () => {
    const res = mockRes();
    liveSync.subscribeUser('u-idmap', res);
    liveSync.broadcastToUser('u-idmap', 'idx.html', {
      html: 'x',
      sender: 'A',
      identityMap: { '': 'A:1' }
    });
    const msg = parseSSE(res.writes[0]);
    expect('identityMap' in msg).toBe(false);
    liveSync.unsubscribeUser('u-idmap', res);
  });
});

// Spec §6, the version stamp. It rides ON a content frame and never alone, because a
// receiver may only adopt a stamp as part of applying the content that stamp describes.
// This package's job is to carry it, unread: nothing here computes or checks a stamp.
describe('broadcast forwards etag when present', () => {
  test('etag is included in the SSE payload when defined', () => {
    const res = mockRes();
    liveSync.subscribe('t:etag.html', res);
    liveSync.broadcast('t:etag.html', {
      html: '<p>saved</p>',
      sender: 'A',
      etag: 'e-17'
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.etag).toBe('e-17');
    expect(msg.html).toBe('<p>saved</p>');
    liveSync.unsubscribe('t:etag.html', res);
  });

  test('etag is absent (not undefined) when not provided', () => {
    const res = mockRes();
    liveSync.subscribe('t:etag-absent.html', res);
    liveSync.broadcast('t:etag-absent.html', { html: 'x', sender: 'A' });
    const raw = res.writes[0];
    expect(raw).not.toContain('etag');
    const msg = parseSSE(raw);
    expect('etag' in msg).toBe(false);
    liveSync.unsubscribe('t:etag-absent.html', res);
  });

  test('etag rides alongside identityMap without displacing it', () => {
    const res = mockRes();
    liveSync.subscribe('t:etag-both.html', res);
    liveSync.broadcast('t:etag-both.html', {
      html: 'x',
      sender: 'A',
      identityMap: { '': 'A:1' },
      etag: 'e-18'
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.identityMap).toEqual({ '': 'A:1' });
    expect(msg.etag).toBe('e-18');
    liveSync.unsubscribe('t:etag-both.html', res);
  });

  // Spec §10: the stamp tells a tab which version its next save is answering, and
  // the saved lane is viewers, who make no saves. Carrying it there hands a stamp
  // to a page that cannot have earned it. Asserted through a real subscriber, not
  // through the call, because a payload field dropped between here and the wire is
  // exactly the failure this package shipped once already.
  test('the stamp rides the live lane and is withheld from the saved lane', () => {
    const editor = mockRes();
    const viewer = mockRes();
    liveSync.subscribe('t:etag-lanes.html', editor, { lane: 'live' });
    liveSync.subscribe('t:etag-lanes.html', viewer, { lane: 'saved' });

    liveSync.broadcast('t:etag-lanes.html', { html: '<p>x</p>', sender: 'A', etag: 'e-20' },
      { lane: 'live' });
    liveSync.broadcast('t:etag-lanes.html', { html: '<p>x</p>', sender: 'A', etag: 'e-20' },
      { lane: 'saved' });

    expect(parseSSE(editor.writes[0]).etag).toBe('e-20');
    const toViewer = parseSSE(viewer.writes[0]);
    expect(toViewer.html).toBe('<p>x</p>');
    expect('etag' in toViewer).toBe(false);

    liveSync.unsubscribe('t:etag-lanes.html', editor);
    liveSync.unsubscribe('t:etag-lanes.html', viewer);
  });

  // The reason the etag-only frame this replaces was never delivered: broadcast
  // refuses a payload with no document in it, and always has. A stamp with no
  // content is exactly that payload, so a host sending one is talking to nobody.
  test('a stamp with no html is still refused, so it can never travel alone', () => {
    const res = mockRes();
    liveSync.subscribe('t:etag-alone.html', res);
    liveSync.broadcast('t:etag-alone.html', { sender: 'A', etag: 'e-19' });
    expect(res.writes).toHaveLength(0);
    liveSync.unsubscribe('t:etag-alone.html', res);
  });
});

// The author stamp: the host's own answer about who made an authorized relay,
// carried unread. Same lane rule as the etag above and for a sharper reason —
// the saved lane reaches whoever may view the page, which on a public document
// is anyone, and an author there names the writer to a stranger.
describe('broadcast forwards by on the live lane only', () => {
  test('by is included in the SSE payload when defined', () => {
    const res = mockRes();
    liveSync.subscribe('t:by.html', res);
    liveSync.broadcast('t:by.html', {
      html: '<p>x</p>',
      sender: 'A',
      by: { id: 'p-abc', name: 'Dana' }
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.by).toEqual({ id: 'p-abc', name: 'Dana' });
    liveSync.unsubscribe('t:by.html', res);
  });

  test('by is absent (not undefined) when not provided', () => {
    const res = mockRes();
    liveSync.subscribe('t:by-absent.html', res);
    liveSync.broadcast('t:by-absent.html', { html: 'x', sender: 'A' });
    const raw = res.writes[0];
    expect(raw).not.toContain('by');
    expect('by' in parseSSE(raw)).toBe(false);
    liveSync.unsubscribe('t:by-absent.html', res);
  });

  test('the stamp rides the live lane and is withheld from the saved lane', () => {
    const editor = mockRes();
    const viewer = mockRes();
    liveSync.subscribe('t:by-lanes.html', editor, { lane: 'live' });
    liveSync.subscribe('t:by-lanes.html', viewer, { lane: 'saved' });

    liveSync.broadcast('t:by-lanes.html', { html: '<p>x</p>', sender: 'A', by: { id: 'p1', name: 'Dana' } },
      { lane: 'live' });
    liveSync.broadcast('t:by-lanes.html', { html: '<p>x</p>', sender: 'A', by: { id: 'p1', name: 'Dana' } },
      { lane: 'saved' });

    expect(parseSSE(editor.writes[0]).by).toEqual({ id: 'p1', name: 'Dana' });
    const toViewer = parseSSE(viewer.writes[0]);
    expect(toViewer.html).toBe('<p>x</p>');
    expect('by' in toViewer).toBe(false);
    expect(viewer.writes[0]).not.toContain('Dana');

    liveSync.unsubscribe('t:by-lanes.html', editor);
    liveSync.unsubscribe('t:by-lanes.html', viewer);
  });

  // 'all' reaches the saved lane too, so it is a saved-lane frame as far as this
  // rule is concerned, exactly as it already is for the etag.
  test('lane all carries no stamp, because it reaches viewers', () => {
    const editor = mockRes();
    const viewer = mockRes();
    liveSync.subscribe('t:by-all.html', editor, { lane: 'live' });
    liveSync.subscribe('t:by-all.html', viewer, { lane: 'saved' });

    liveSync.broadcast('t:by-all.html', { html: 'x', sender: 'A', by: { id: 'p1', name: 'Dana' } },
      { lane: 'all' });

    expect('by' in parseSSE(editor.writes[0])).toBe(false);
    expect('by' in parseSSE(viewer.writes[0])).toBe(false);

    liveSync.unsubscribe('t:by-all.html', editor);
    liveSync.unsubscribe('t:by-all.html', viewer);
  });

  test('by rides alongside etag and identityMap without displacing them', () => {
    const res = mockRes();
    liveSync.subscribe('t:by-both.html', res);
    liveSync.broadcast('t:by-both.html', {
      html: 'x',
      sender: 'A',
      identityMap: { '': 'A:1' },
      etag: 'e-21',
      by: { id: 'p1', name: 'Dana' }
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.identityMap).toEqual({ '': 'A:1' });
    expect(msg.etag).toBe('e-21');
    expect(msg.by).toEqual({ id: 'p1', name: 'Dana' });
    liveSync.unsubscribe('t:by-both.html', res);
  });
});

describe('broadcast refuses bad input', () => {
  test('non-string html is refused', () => {
    const res = mockRes();
    liveSync.subscribe('t:bad.html', res);
    liveSync.broadcast('t:bad.html', { html: { not: 'a string' }, sender: 'x' });
    expect(res.count).toBe(0);
    liveSync.unsubscribe('t:bad.html', res);
  });
});

describe('markBrowserSave / wasBrowserSave', () => {
  test('within TTL, was is true', () => {
    liveSync.markBrowserSave('ttl/a.html');
    expect(liveSync.wasBrowserSave('ttl/a.html')).toBe(true);
  });

  test('different key is not matched', () => {
    liveSync.markBrowserSave('ttl/b.html');
    expect(liveSync.wasBrowserSave('ttl/different.html')).toBe(false);
  });

  test('full path with extension treated distinctly from basename', () => {
    // Core refactor invariant: keys are full paths, not bare names.
    liveSync.markBrowserSave('blog/post.html');
    expect(liveSync.wasBrowserSave('blog/post.html')).toBe(true);
    expect(liveSync.wasBrowserSave('post.html')).toBe(false);
    expect(liveSync.wasBrowserSave('blog/post')).toBe(false);
  });

  test('after TTL expires, was is false', async () => {
    liveSync.markBrowserSave('ttl/c.html');
    // BROWSER_SAVE_WINDOW_MS is 2000; wait 2100.
    await new Promise(r => setTimeout(r, 2100));
    expect(liveSync.wasBrowserSave('ttl/c.html')).toBe(false);
  }, 5000);
});

describe('broadcastToUser — user-level channel', () => {
  test('delivers to user subscribers with type:live-sync envelope', () => {
    const res = mockRes();
    liveSync.subscribeUser('alice', res);
    liveSync.broadcastToUser('alice', 'blog/post.html', { html: '<p/>', sender: 'x' });
    expect(res.count).toBe(1);
    const msg = parseSSE(res.writes[0]);
    expect(msg).toEqual({
      type: 'live-sync',
      file: 'blog/post.html',
      html: '<p/>',
      sender: 'x'
    });
    liveSync.unsubscribeUser('alice', res);
  });

  test('file-level subscribers do not receive user-level broadcasts', () => {
    const fileRes = mockRes();
    const userRes = mockRes();
    liveSync.subscribe('alice:index.html', fileRes);
    liveSync.subscribeUser('alice', userRes);
    liveSync.broadcastToUser('alice', 'index.html', { html: 'x', sender: 'y' });
    expect(fileRes.count).toBe(0);
    expect(userRes.count).toBe(1);
    liveSync.unsubscribe('alice:index.html', fileRes);
    liveSync.unsubscribeUser('alice', userRes);
  });

  test('different users are isolated', () => {
    const aliceRes = mockRes();
    const bobRes = mockRes();
    liveSync.subscribeUser('alice-iso', aliceRes);
    liveSync.subscribeUser('bob-iso', bobRes);
    liveSync.broadcastToUser('alice-iso', 'x.html', { html: 'x', sender: 'y' });
    expect(aliceRes.count).toBe(1);
    expect(bobRes.count).toBe(0);
    liveSync.unsubscribeUser('alice-iso', aliceRes);
    liveSync.unsubscribeUser('bob-iso', bobRes);
  });
});

describe('broadcastNodeSaved — payload shape per type', () => {
  test('site without content is refused', () => {
    const res = mockRes();
    liveSync.subscribeUser('u1', res);
    liveSync.broadcastNodeSaved('u1', {
      nodeId: 1, nodeType: 'site', name: 'idx.html', path: 'idx.html',
      checksum: 'abc', modifiedAt: '2026-04-15T00:00:00Z'
      // no content → refused
    });
    expect(res.count).toBe(0);
    liveSync.unsubscribeUser('u1', res);
  });

  test('site with content delivers', () => {
    const res = mockRes();
    liveSync.subscribeUser('u2', res);
    liveSync.broadcastNodeSaved('u2', {
      nodeId: 1, nodeType: 'site', name: 'idx.html', path: 'idx.html',
      content: '<html/>', checksum: 'abc', modifiedAt: '2026-04-15T00:00:00Z'
    });
    expect(res.count).toBe(1);
    const msg = parseSSE(res.writes[0]);
    expect(msg.type).toBe('node-saved');
    expect(msg.content).toBe('<html/>');
    expect(msg.path).toBe('idx.html');
    liveSync.unsubscribeUser('u2', res);
  });

  test('upload does not carry content even if passed', () => {
    const res = mockRes();
    liveSync.subscribeUser('u3', res);
    liveSync.broadcastNodeSaved('u3', {
      nodeId: 2, nodeType: 'upload', name: 'a.png', path: 'a.png',
      content: 'should-be-stripped', size: 42, checksum: 'h',
      modifiedAt: '2026-04-15T00:00:00Z'
    });
    expect(res.count).toBe(1);
    const msg = parseSSE(res.writes[0]);
    expect(msg.content).toBeUndefined();
    expect(msg.size).toBe(42);
    liveSync.unsubscribeUser('u3', res);
  });

  test('folder has no content or size', () => {
    const res = mockRes();
    liveSync.subscribeUser('u4', res);
    liveSync.broadcastNodeSaved('u4', {
      nodeId: 3, nodeType: 'folder', name: 'blog', path: 'blog',
      modifiedAt: '2026-04-15T00:00:00Z'
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.type).toBe('node-saved');
    expect(msg.content).toBeUndefined();
    expect(msg.size).toBeUndefined();
    liveSync.unsubscribeUser('u4', res);
  });
});

describe('broadcastNodeMoved — backfills oldName/newName from name', () => {
  test('legacy caller passing only name gets same name in both fields', () => {
    const res = mockRes();
    liveSync.subscribeUser('u5', res);
    liveSync.broadcastNodeMoved('u5', {
      nodeId: 1, nodeType: 'site', name: 'post.html',
      oldPath: 'blog/post.html', newPath: 'projects/post.html'
      // no oldName / newName provided
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.oldName).toBe('post.html');
    expect(msg.newName).toBe('post.html');
    liveSync.unsubscribeUser('u5', res);
  });

  test('explicit oldName/newName are preserved (move+rename case)', () => {
    const res = mockRes();
    liveSync.subscribeUser('u6', res);
    liveSync.broadcastNodeMoved('u6', {
      nodeId: 1, nodeType: 'site', name: 'new.html',
      oldName: 'old.html', newName: 'new.html',
      oldPath: 'blog/old.html', newPath: 'projects/new.html'
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.oldName).toBe('old.html');
    expect(msg.newName).toBe('new.html');
    liveSync.unsubscribeUser('u6', res);
  });
});

describe('broadcastNodeRenamed', () => {
  test('delivers with type:node-renamed envelope', () => {
    const res = mockRes();
    liveSync.subscribeUser('u7', res);
    liveSync.broadcastNodeRenamed('u7', {
      nodeId: 1, nodeType: 'site',
      oldName: 'a.html', newName: 'b.html',
      oldPath: 'a.html', newPath: 'b.html'
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.type).toBe('node-renamed');
    expect(msg.oldPath).toBe('a.html');
    expect(msg.newPath).toBe('b.html');
    liveSync.unsubscribeUser('u7', res);
  });
});

describe('broadcastNodeDeleted', () => {
  test('delivers with type:node-deleted envelope', () => {
    const res = mockRes();
    liveSync.subscribeUser('u8', res);
    liveSync.broadcastNodeDeleted('u8', {
      nodeId: 1, nodeType: 'site',
      name: 'idx.html', path: 'blog/idx.html'
    });
    const msg = parseSSE(res.writes[0]);
    expect(msg.type).toBe('node-deleted');
    expect(msg.path).toBe('blog/idx.html');
    liveSync.unsubscribeUser('u8', res);
  });
});

describe('notify', () => {
  test('delivers with type:notification envelope', () => {
    const res = mockRes();
    liveSync.subscribe('t:notify.html', res);
    liveSync.notify('t:notify.html', { msgType: 'warning', msg: 'File changed', action: 'reload' });
    const msg = parseSSE(res.writes[0]);
    expect(msg.type).toBe('notification');
    expect(msg.msgType).toBe('warning');
    expect(msg.msg).toBe('File changed');
    expect(msg.action).toBe('reload');
    liveSync.unsubscribe('t:notify.html', res);
  });

  test('omits action field when not provided', () => {
    const res = mockRes();
    liveSync.subscribe('t:notify-noaction.html', res);
    liveSync.notify('t:notify-noaction.html', { msgType: 'info', msg: 'hi' });
    const msg = parseSSE(res.writes[0]);
    expect(msg.action).toBeUndefined();
    liveSync.unsubscribe('t:notify-noaction.html', res);
  });
});

describe('getStats', () => {
  test('reports room + connection counts', () => {
    const before = liveSync.getStats();
    const a = mockRes(), b = mockRes();
    liveSync.subscribe('t:stats/a.html', a);
    liveSync.subscribe('t:stats/b.html', b);
    const after = liveSync.getStats();
    expect(after.rooms).toBeGreaterThanOrEqual(before.rooms + 2);
    expect(after.connections).toBeGreaterThanOrEqual(before.connections + 2);
    liveSync.unsubscribe('t:stats/a.html', a);
    liveSync.unsubscribe('t:stats/b.html', b);
  });

  test('reports userConnections count', () => {
    const before = liveSync.getStats();
    const res = mockRes();
    liveSync.subscribeUser('stats-user', res);
    const after = liveSync.getStats();
    expect(after.userConnections).toBeGreaterThanOrEqual(before.userConnections + 1);
    liveSync.unsubscribeUser('stats-user', res);
  });
});

describe('broadcastCollectionRecord — named SSE event for dashboards', () => {
  // Named-event frames are "event: collection-record\ndata: {...}\n\n", so the
  // bare data-only parseSSE() above won't match them — parse explicitly here.
  function parseNamedSSE(msg) {
    const m = msg.match(/^event: collection-record\ndata: (.+)\n\n$/);
    return m ? JSON.parse(m[1]) : null;
  }

  test('create frame carries op/id/data and a named event', () => {
    const res = mockRes();
    liveSync.subscribe('owner:forms/dashboard.html', res);
    const n = liveSync.broadcastCollectionRecord('owner:forms/dashboard.html', {
      op: 'create', id: 'x', data: { a: 1 }, modifiedAt: 't'
    });
    expect(n).toBe(1);
    const raw = res.writes[0];
    expect(raw.startsWith('event: collection-record\n')).toBe(true);
    const msg = parseNamedSSE(raw);
    expect(msg).toMatchObject({ type: 'collection-record', op: 'create', id: 'x', data: { a: 1 }, modifiedAt: 't' });
    expect(typeof msg.seq).toBe('number');
    liveSync.unsubscribe('owner:forms/dashboard.html', res);
  });

  test('delete frame omits data', () => {
    const res = mockRes();
    liveSync.subscribe('owner:forms/d2.html', res);
    liveSync.broadcastCollectionRecord('owner:forms/d2.html', { op: 'delete', id: 'gone' });
    const raw = res.writes[0];
    expect(raw).not.toContain('"data"');
    const msg = parseNamedSSE(raw);
    expect(msg.op).toBe('delete');
    expect(msg.id).toBe('gone');
    expect('data' in msg).toBe(false);
    liveSync.unsubscribe('owner:forms/d2.html', res);
  });

  test('no subscribers is a safe no-op returning 0', () => {
    expect(liveSync.broadcastCollectionRecord('owner:nobody.html', { op: 'create', id: 'x', data: {} })).toBe(0);
  });
});

describe('closeChannel — force-disconnect a channel (share revoke)', () => {
  // res with both write() and end() — closeChannel ends, broadcast writes.
  function endableRes() {
    const writes = [];
    return {
      writes,
      ended: 0,
      write(msg) { writes.push(msg); },
      end() { this.ended++; },
      get count() { return writes.length; }
    };
  }

  test('drops the channel: a later broadcast reaches nobody', () => {
    const res = endableRes();
    liveSync.subscribe('owner:cc/b.html', res);
    liveSync.closeChannel('owner:cc/b.html');
    liveSync.broadcast('owner:cc/b.html', { html: 'x', sender: 'y' });
    expect(res.count).toBe(0);
    expect(liveSync.broadcastCollectionRecord('owner:cc/b.html', { op: 'create', id: '1', data: {} })).toBe(0);
  });

  test('only the target channel is closed; siblings untouched', () => {
    const target = endableRes();
    const other = endableRes();
    liveSync.subscribe('owner:cc/target.html', target);
    liveSync.subscribe('owner:cc/other.html', other);
    liveSync.closeChannel('owner:cc/target.html');
    expect(target.ended).toBe(1);
    expect(other.ended).toBe(0);
    liveSync.broadcast('owner:cc/other.html', { html: 'x', sender: 'y' });
    expect(other.count).toBe(1);
    liveSync.unsubscribe('owner:cc/other.html', other);
  });

  test('empty / unknown channel is a safe no-op returning 0', () => {
    expect(liveSync.closeChannel('owner:cc/nobody.html')).toBe(0);
  });

  test('one throwing end() does not stop the others', () => {
    const bad = { end() { throw new Error('broken pipe'); } };
    const good = endableRes();
    liveSync.subscribe('owner:cc/throw.html', bad);
    liveSync.subscribe('owner:cc/throw.html', good);
    expect(() => liveSync.closeChannel('owner:cc/throw.html')).not.toThrow();
    expect(good.ended).toBe(1);
  });

  test('the channel can be re-subscribed after close', () => {
    const first = endableRes();
    liveSync.subscribe('owner:cc/reuse.html', first);
    liveSync.closeChannel('owner:cc/reuse.html');
    const second = endableRes();
    liveSync.subscribe('owner:cc/reuse.html', second);
    liveSync.broadcast('owner:cc/reuse.html', { html: 'x', sender: 'y' });
    expect(second.count).toBe(1);
    expect(first.count).toBe(0);
    liveSync.unsubscribe('owner:cc/reuse.html', second);
  });
});
