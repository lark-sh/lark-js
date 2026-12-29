/**
 * Tests for connections that fail or drop at awkward moments, signing in and out
 * around them, and what listeners see locally.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { DataSnapshot } from '../DataSnapshot';
import { LarkDatabase, type ConnectOptions } from '../LarkDatabase';
import { FakeServer } from './fakeServer';

const EXPIRED = 'token expired - please reauthenticate';
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const last = <T>(items: T[]) => items[items.length - 1];
const slow = { timeout: 5000 };

let nextPort = 19700;
let server: FakeServer;
const open: LarkDatabase[] = [];

function newDb(options: ConnectOptions = { anonymous: true }): LarkDatabase {
  const db = new LarkDatabase('localhost/test', { domain: `localhost:${server.port}`, secure: false, ...options });
  open.push(db);
  return db;
}

function listen(db: LarkDatabase, path: string): any[] {
  const seen: any[] = [];
  db.ref(path).on('value', (snap) => seen.push(snap.val()));
  return seen;
}

function errorCodes(db: LarkDatabase): (string | undefined)[] {
  const codes: (string | undefined)[] = [];
  db.onError((error) => codes.push((error as { code?: string }).code));
  return codes;
}

beforeEach(() => {
  vi.spyOn(console, 'error').mockImplementation(() => {});
  server = new FakeServer(nextPort++);
});

afterEach(async () => {
  vi.useRealTimers();
  for (const db of open.splice(0)) await db.disconnect().catch(() => {});
  await server.stop();
  vi.restoreAllMocks();
});

describe('connect() and goOffline()', () => {
  it('goOffline() stops a first connection that is still being made', async () => {
    const db = newDb();
    const seen = listen(db, 'list');
    db.goOffline();
    await sleep(100);
    await server.start();
    await sleep(1800);
    expect({ state: db.state, joins: server.joins.length }).toEqual({ state: 'disconnected', joins: 0 });

    server.data['/list'] = 1;
    db.goOnline();
    await expect.poll(() => seen, slow).toEqual([1]);
  });

  it('connect() during a reconnect waits for a real connection', async () => {
    await server.start();
    const db = newDb();
    await db.connect();
    await server.stop();
    await expect.poll(() => db.state).toBe('reconnecting');
    await expect(db.connect()).rejects.toThrow();
    expect(db.state).toBe('reconnecting');

    await server.start();
    await db.connect();
    expect(db.state).toBe('authenticated');
  });

  it('a read during a reconnect connects first', async () => {
    await server.start();
    const db = newDb();
    await db.connect();
    server.drop();
    await expect.poll(() => db.state).toBe('reconnecting');
    server.data['/x'] = 5;
    expect((await db.ref('x').once('value')).val()).toBe(5);
  });

  it('writes during a reconnect do not cut the wait short', async () => {
    await server.start();
    const db = newDb();
    await db.connect();
    await server.stop();
    await expect.poll(() => db.state).toBe('reconnecting');
    const errors = errorCodes(db);
    const writes = [db.ref('a').set(1), db.ref('b').set(2)];
    await sleep(200);
    expect(errors).toEqual([]);
    await server.start();
    await Promise.all(writes);
  });

  it('connect() with nothing waiting gives up when dropped during the join', async () => {
    await server.start();
    server.intercept = (_send, m, socket) => {
      if (m.o !== 'j') return false;
      socket.terminate();
      return true;
    };
    const db = newDb();
    await expect(db.connect()).rejects.toThrow();
    await sleep(1800);
    expect({ state: db.state, joins: server.joins.length }).toEqual({ state: 'disconnected', joins: 1 });
  });

  it('onReconnecting fires once when the first connection drops during the join', async () => {
    await server.start();
    server.intercept = (_send, m, socket) => {
      if (m.o === 'j') socket.terminate();
      return m.o === 'j';
    };
    const db = newDb();
    const onReconnecting = vi.fn();
    db.onReconnecting(onReconnecting);
    listen(db, 'list');
    await expect.poll(() => db.state).toBe('reconnecting');
    await sleep(200);
    expect(onReconnecting).toHaveBeenCalledTimes(1);
  });

  it('onConnect does not fire if the connection drops while listeners are restored', async () => {
    await server.start();
    const db = newDb();
    listen(db, 'a');
    listen(db, 'b');
    await expect.poll(() => server.subscribes.length).toBe(2);
    const states: string[] = [];
    db.onConnect(() => states.push(db.state));
    let armed = true;
    server.intercept = (_send, m, socket) => {
      if (!armed || m.o !== 'sb') return false;
      armed = false;
      socket.terminate();
      return true;
    };
    server.drop();
    await expect.poll(() => states, { timeout: 8000 }).toEqual(['authenticated']);
    expect(server.joins).toHaveLength(3);
  }, 10000);

  it('a write in flight when the connection drops does not time out', async () => {
    await server.start();
    const db = newDb();
    await db.connect();
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    server.intercept = (_send, m) => m.o === 's';
    const settled = vi.fn();
    const write = db.ref('x').set(1).then(settled, settled);
    await expect.poll(() => server.writes.length).toBe(1);
    db.goOffline();
    await vi.advanceTimersByTimeAsync(40000);
    expect(settled).not.toHaveBeenCalled();
    server.intercept = () => false;
    db.goOnline();
    await write;
    expect(settled).toHaveBeenCalledWith(undefined);
  });

  it('keeps the previous connection ID until the server accepts the token', async () => {
    await server.start();
    let token = 'good';
    const db = newDb({ token: () => token });
    await db.connect();
    server.refuseToken = (t) => (t === 'bad' ? EXPIRED : undefined);
    token = 'bad';
    server.drop();
    await expect.poll(() => server.tokens.includes('bad'), slow).toBe(true);
    token = 'good';
    await expect.poll(() => server.joins.length, slow).toBe(3);
    expect(server.joins.map((join) => join.pcid)).toEqual([undefined, 'cid-1', 'cid-1']);
  }, 10000);
});

describe('Tokens', () => {
  it('a token function that never finishes is retried', async () => {
    await server.start();
    let calls = 0;
    const db = newDb({ token: () => (++calls === 2 ? new Promise<string>(() => {}) : `token-${calls}`) });
    await db.connect();
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    server.drop();
    await expect.poll(() => db.state).toBe('reconnecting');
    await vi.advanceTimersByTimeAsync(1500);
    expect(calls).toBe(2);
    await vi.advanceTimersByTimeAsync(35000);
    await expect.poll(() => db.auth?.uid).toBe('token-3');
  });

  it('a held write is rejected when the server refuses a fixed token', async () => {
    const db = newDb({ token: 'bad' });
    const seen = listen(db, 'x');
    const write = db.ref('x').set(1);
    const result = expect(write).rejects.toMatchObject({ code: 'auth_failed' });
    await expect.poll(() => db.state).toBe('reconnecting');
    server.refuseToken = (token) => (token === 'bad' ? EXPIRED : undefined);
    server.data['/x'] = 'server';
    await server.start();
    await result;
    expect(db.state).toBe('disconnected');

    // A good token brings back the connection and its listeners
    await db.signIn('good');
    expect(db.auth?.uid).toBe('good');
    await expect.poll(() => last(seen)).toBe('server');
  });

  it('keeps held writes when the server could not check a fixed token', async () => {
    const db = newDb({ token: 'fine' });
    const write = db.ref('x').set(1);
    await expect.poll(() => db.state).toBe('reconnecting');
    const errors = errorCodes(db);
    let refusals = 0;
    server.refuseToken = () => (refusals++ === 0 ? 'authentication failed' : undefined);
    await server.start();
    await write;
    expect(errors).toContain('auth_failed');
    expect(server.data['/x']).toBe(1);
  }, 10000);
});

describe('signIn() and signOut()', () => {
  it('signOut() wins over an earlier signIn() that is still getting its token', async () => {
    await server.start();
    const db = newDb();
    await db.connect();
    let finish!: (token: string) => void;
    const signIn = db.signIn(() => new Promise<string>((resolve) => (finish = resolve)));
    const result = expect(signIn).rejects.toMatchObject({ code: 'cancelled' });
    await db.signOut();
    finish('alice');
    await result;
    expect(db.auth?.uid).toBe('anon');
    expect(server.tokens).toEqual(['']);
  });

  it('signIn() while reconnecting is used by the next attempt', async () => {
    await server.start();
    const db = newDb({ token: 'alice' });
    await db.connect();
    server.drop();
    await expect.poll(() => db.state).toBe('reconnecting');
    await db.signIn('bob');
    expect(db.auth?.uid).toBe('bob');
    expect(server.tokens).toEqual(['alice', 'bob']);
  });

  it('signIn() while offline waits for goOnline()', async () => {
    await server.start();
    const db = newDb({ token: 'alice' });
    await db.connect();
    db.goOffline();
    const signIn = db.signIn('bob');
    await sleep(50);
    expect(server.tokens).toEqual(['alice']);
    db.goOnline();
    await signIn;
    expect(db.auth?.uid).toBe('bob');
  });

  it('signIn() during the auth step replaces the token being checked', async () => {
    await server.start();
    let signIn: Promise<void> | undefined;
    const db = newDb({ token: 'alice' });
    server.intercept = (_send, m) => {
      if (m.o === 'au' && m.t === 'alice') signIn = db.signIn('bob');
      return false;
    };
    await db.connect();
    await signIn;
    expect(db.auth?.uid).toBe('bob');
    expect(server.joins).toHaveLength(1);
  });

  it('a refused signIn() while reconnecting keeps the previous user', async () => {
    await server.start();
    const db = newDb({ token: 'alice' });
    await db.connect();
    server.refuseToken = (token) => (token === 'bob' ? EXPIRED : undefined);
    server.drop();
    await expect.poll(() => db.state).toBe('reconnecting');
    await expect(db.signIn('bob')).rejects.toMatchObject({ code: 'auth_failed' });
    await expect.poll(() => db.auth?.uid).toBe('alice');
  });

  it('signOut() while reconnecting comes back anonymous', async () => {
    await server.start();
    const db = newDb({ token: 'alice' });
    await db.connect();
    server.drop();
    await expect.poll(() => db.state).toBe('reconnecting');
    await db.signOut();
    await expect.poll(() => server.tokens, slow).toEqual(['alice', '']);
    await expect.poll(() => db.auth?.provider).toBe('anonymous');
  });

  it('disconnect() rejects a held signIn()', async () => {
    await server.start();
    const db = newDb();
    await db.connect();
    server.drop();
    await expect.poll(() => db.state).toBe('reconnecting');
    const result = expect(db.signIn('bob')).rejects.toThrow('Connection closed');
    await db.disconnect();
    await result;
  });
});

describe('Listeners after a reconnect', () => {
  it('retries one the server failed to restore, and reads past its old data', async () => {
    await server.start();
    server.data['/list'] = 'old';
    const db = newDb();
    const seen = listen(db, 'list');
    await expect.poll(() => seen).toEqual(['old']);
    let failures = 0;
    server.intercept = (send, m) => {
      if (m.o !== 'sb' || failures++ > 0) return false;
      send({ n: m.r, e: 'unavailable' });
      return true;
    };
    server.data['/list'] = 'new';
    server.drop();
    await expect.poll(() => failures, slow).toBe(1);
    await expect.poll(() => db.state).toBe('authenticated');
    expect((await db.ref('list').once('value')).val()).toBe('new');
    await expect.poll(() => seen, slow).toEqual(['old', 'new']);
  }, 10000);

  it('reports one that is denied', async () => {
    await server.start();
    server.data['/list'] = 1;
    const db = newDb();
    const seen = listen(db, 'list');
    const errors = errorCodes(db);
    await expect.poll(() => seen).toEqual([1]);
    server.intercept = (send, m) => {
      if (m.o === 'sb') send({ n: m.r, e: 'permission_denied' });
      return m.o === 'sb';
    };
    server.drop();
    await expect.poll(() => errors, slow).toContain('permission_denied');
  });

  it('a transaction returns the committed value before the new snapshot arrives', async () => {
    await server.start();
    server.data['/n'] = 5;
    const db = newDb();
    const seen = listen(db, 'n');
    await expect.poll(() => seen).toEqual([5]);
    server.intercept = (send, m) => {
      if (m.o !== 'sb') return false;
      setTimeout(() => {
        send({ ev: 'put', sp: m.p, p: '/', v: server.data[m.p] });
        send({ a: m.r });
      }, 200);
      return true;
    };
    await server.stop();
    await expect.poll(() => db.state).toBe('reconnecting');
    const transaction = db.ref('n').transaction((n) => (n as number) + 1);
    await server.start();
    expect((await transaction).snapshot.val()).toBe(6);
    expect(server.data['/n']).toBe(6);
  });
});

describe('Local views', () => {
  /** A listener on `child`, then one on `parent`, both loaded. The server ignores updates. */
  async function parentAndChild(parent: string, child: string, data: any, childData: any) {
    await server.start();
    server.data = { [parent]: data, [child]: childData };
    server.intercept = (_send, m) => m.o === 'u';
    const db = newDb();
    const childSeen = listen(db, child);
    await expect.poll(() => childSeen).toHaveLength(1);
    const parentSeen = listen(db, parent);
    await expect.poll(() => parentSeen).toHaveLength(1);
    const update = (values: Record<string, unknown>) => void db.ref(parent).update(values).catch(() => {});
    return { db, update, childSeen, parentSeen };
  }

  it('update() that replaces a child clears a listener below it', async () => {
    const { update, childSeen, parentSeen } = await parentAndChild('/x', '/x/a/b', { a: { b: 1, c: 2 } }, 1);
    update({ a: { c: 3 } });
    expect([last(parentSeen), last(childSeen)]).toEqual([{ a: { c: 3 } }, null]);
  });

  it('update() with a path key reaches listeners above and below the path', async () => {
    const { update, childSeen, parentSeen } = await parentAndChild('/x', '/x/a', { a: { b: 1, c: 2 } }, { b: 1, c: 2 });
    update({ 'a/b': 9 });
    expect([last(parentSeen), last(childSeen)]).toEqual([{ a: { b: 9, c: 2 } }, { b: 9, c: 2 }]);
  });

  it('update() leaves a listener beside its keys alone', async () => {
    const { update, childSeen } = await parentAndChild('/x', '/x/a', { a: 1 }, 1);
    update({ ab: 2, b: { a: 3 } });
    expect(childSeen).toEqual([1]);
  });

  it('update() applies overlapping keys in the order the server does', async () => {
    const { update, childSeen, parentSeen } = await parentAndChild('/x', '/x/a', { z: 1 }, null);
    update({ 'a/y': 2, a: { x: 1 } });
    expect([last(parentSeen), last(childSeen)]).toEqual([{ z: 1, a: { x: 1, y: 2 } }, { x: 1, y: 2 }]);
  });

  it.each(['set', 'update'] as const)('%s() drops nested nulls, as the server does', async (method) => {
    await server.start();
    server.data['/x'] = { a: { b: 1 } };
    server.intercept = (_send, m) => m.o === 'u' || m.o === 's';
    const db = newDb();
    let snapshot: DataSnapshot | undefined;
    db.ref('x').on('value', (snap) => (snapshot = snap));
    await expect.poll(() => snapshot).toBeTruthy();
    void db.ref('x')[method]({ a: { b: null, c: 3 }, d: { e: null } }).catch(() => {});
    expect(snapshot!.val()).toEqual({ a: { c: 3 } });
    expect(snapshot!.numChildren()).toBe(1);
    expect(snapshot!.child('a').numChildren()).toBe(1);
    expect(snapshot!.child('a').hasChild('b')).toBe(false);
  });

  it('a listener added below a loaded one gets its value at once, then changes', async () => {
    await server.start();
    server.data = { '/p': { k: { n: 7 } }, '/p/k': { n: 7 } };
    const db = newDb();
    const parentSeen = listen(db, 'p');
    await expect.poll(() => parentSeen).toHaveLength(1);
    let push: (message: object) => void = () => {};
    server.intercept = (send) => {
      push = send;
      return false;
    };
    const childSeen = listen(db, 'p/k');
    expect(childSeen).toEqual([{ n: 7 }]);
    await expect.poll(() => server.subscribes).toHaveLength(2);
    push({ ev: 'put', sp: '/p/k', p: '/n', v: 8 });
    await expect.poll(() => childSeen).toEqual([{ n: 7 }, { n: 8 }]);
  });

  it('a listener added offline below a loaded one shows its data and pending writes', async () => {
    await server.start();
    server.data['/p'] = { k: { n: 7, m: 1 } };
    const db = newDb();
    const parentSeen = listen(db, 'p');
    await expect.poll(() => parentSeen).toHaveLength(1);
    db.goOffline();
    void db.ref('p').update({ 'k/n': 8 }).catch(() => {});
    expect(listen(db, 'p/k')).toEqual([{ n: 8, m: 1 }]);
    expect(listen(db, 'p/missing')).toEqual([null]);
  });

  it('a nested delete by another client removes a parent it leaves empty', async () => {
    await server.start();
    server.data['/p'] = { a: { b: { c: 1 } }, z: 1 };
    let push: (message: object) => void = () => {};
    server.intercept = (send) => {
      push = send;
      return false;
    };
    const db = newDb();
    let snapshot: DataSnapshot | undefined;
    const removed: [string | null, unknown][] = [];
    db.ref('p').on('value', (snap) => (snapshot = snap));
    db.ref('p').on('child_removed', (snap) => removed.push([snap.key, snap.val()]));
    await expect.poll(() => snapshot?.numChildren()).toBe(2);
    push({ ev: 'put', sp: '/p', p: '/a/b/c', v: null });
    await expect.poll(() => snapshot?.numChildren()).toBe(1);
    expect(snapshot!.hasChild('a')).toBe(false);
    expect(removed).toEqual([['a', { b: { c: 1 } }]]);
    push({ ev: 'patch', sp: '/p', p: '/', v: { z: null } });
    await expect.poll(() => snapshot?.exists()).toBe(false);
    expect(snapshot!.val()).toBe(null);
  });
});

describe('Volatile writes', () => {
  /** A listener on /players. `other` sends a volatile event, as for another client's write or an echo. */
  async function players() {
    await server.start();
    let push: (message: object) => void = () => {};
    server.intercept = (send, m) => {
      push = send;
      if (m.o === 'j') send({ jc: m.r, vp: ['players/*/pos'], cid: 'cid' });
      return m.o === 'j' || (m.o !== 'sb' && m.r === undefined);
    };
    const db = newDb();
    const seen = listen(db, 'players');
    await expect.poll(() => seen).toEqual([null]);
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
    const other = async (values: Record<string, unknown>) => {
      const before = seen.length;
      push({ ev: 'patch', sp: '/players', p: '/', v: values, x: true });
      await expect.poll(() => seen.length).toBeGreaterThan(before);
    };
    return { db, seen, other };
  }

  it('shows what another client writes later to the same path', async () => {
    const { db, seen, other } = await players();
    void db.ref('players/a/pos').set(1);
    expect(last(seen)).toEqual({ a: { pos: 1 } });
    await vi.advanceTimersByTimeAsync(1500);
    await other({ 'a/pos': 2 });
    expect(last(seen)).toEqual({ a: { pos: 2 } });
  });

  it('shows it after a moment when it comes right after its own write', async () => {
    const { db, seen, other } = await players();
    void db.ref('players/a/pos').set(1);
    await vi.advanceTimersByTimeAsync(300);
    await other({ 'a/pos': 2 });
    await vi.advanceTimersByTimeAsync(1000);
    expect(last(seen)).toEqual({ a: { pos: 2 } });
  });

  it('does not jump back when late echoes arrive while it keeps writing', async () => {
    const { db, seen, other } = await players();
    for (let i = 1; i <= 40; i++) {
      void db.ref('players/a/pos').set({ x: i });
      await vi.advanceTimersByTimeAsync(50);
      if (i > 3) await other({ 'a/pos': { x: i - 3 }, 'b/pos': i });
    }
    const xs = seen.slice(1).map((players) => players.a.pos.x);
    expect(xs).toEqual([...xs].sort((a, b) => a - b));
    expect(last(seen).b.pos).toBe(40);
    expect(db['subscriptionManager'].getView('/players')!.getVolatileWrites()).toHaveLength(1);

    await other({ 'a/pos': { x: 40 } });
    await vi.advanceTimersByTimeAsync(1500);
    expect(last(seen).a.pos.x).toBe(40);
    expect(db['subscriptionManager'].getView('/players')!.getVolatileWrites()).toHaveLength(0);
  });

  it('keeps its own value when nothing comes back', async () => {
    const { db, seen, other } = await players();
    void db.ref('players/a/pos').set(1);
    await vi.advanceTimersByTimeAsync(5000);
    await other({ 'b/pos': 5 });
    expect(last(seen)).toEqual({ a: { pos: 1 }, b: { pos: 5 } });
  });

  it('a later write to the parent replaces it', async () => {
    const { db, seen } = await players();
    void db.ref('players/a/pos').set(1);
    void db.ref('players/a').set({ name: 'Al' }).catch(() => {});
    expect(last(seen)).toEqual({ a: { name: 'Al' } });
  });
});
