/**
 * Tests for losing the connection, starting without one, and refreshing tokens,
 * against a small in-process server.
 */

import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { WebSocketServer, type WebSocket as ServerSocket } from 'ws';
import { LarkDatabase, type ConnectOptions } from '../LarkDatabase';

type Message = Record<string, any>;

class FakeServer {
  data: Record<string, any> = {};
  tokens: string[] = [];
  subscribes: Message[] = [];
  writes: Message[] = [];
  rejectToken: (token: string) => boolean = () => false;
  denySubscribe = false;
  /** Hold snapshots back so acks arrive first. */
  snapshotDelay = 0;
  private wss: WebSocketServer | null = null;

  constructor(readonly port: number) {}

  start(): Promise<void> {
    return new Promise((resolve) => {
      this.wss = new WebSocketServer({ port: this.port }, resolve);
      this.wss.on('connection', (socket) => {
        socket.on('message', (raw) => this.handle(socket, JSON.parse(raw.toString())));
      });
    });
  }

  stop(): Promise<void> {
    const wss = this.wss;
    this.wss = null;
    if (!wss) return Promise.resolve();
    this.drop(wss);
    return new Promise((resolve) => wss.close(() => resolve()));
  }

  drop(wss = this.wss): void {
    wss?.clients.forEach((client) => client.terminate());
  }

  private handle(socket: ServerSocket, m: Message): void {
    const send = (message: Message) => socket.send(JSON.stringify(message));
    if (m.o === 'j') return send({ jc: m.r, vp: [], cid: 'cid' });
    if (m.o === 'au') {
      this.tokens.push(m.t);
      return send(this.rejectToken(m.t) ? { ae: m.r, err: 'token expired' } : { ac: m.r, au: m.t });
    }
    if (m.o === 'pi') return;
    if (m.o === 'sb') {
      this.subscribes.push(m);
      if (this.denySubscribe) return send({ n: m.r, e: 'permission_denied' });
      send({ a: m.r });
      const snapshot = { ev: 'put', sp: m.p, p: '/', v: this.data[m.p] ?? null, tag: m.tag };
      setTimeout(() => socket.readyState === 1 && send(snapshot), this.snapshotDelay);
      return;
    }
    if (m.o === 's') {
      this.writes.push(m);
      if (this.data['/list']?.milk && m.p === '/list/milk/checked') this.data['/list'].milk.checked = m.v;
    }
    send({ a: m.r });
  }
}

let nextPort = 18790;
let server: FakeServer;
const open: LarkDatabase[] = [];

function newDb(options: ConnectOptions = { anonymous: true }): LarkDatabase {
  const db = new LarkDatabase('localhost/test', {
    domain: `localhost:${server.port}`,
    secure: false,
    ...options,
  });
  open.push(db);
  return db;
}

function listen(db: LarkDatabase, path: string): any[] {
  const seen: any[] = [];
  db.ref(path).on('value', (snap) => seen.push(snap.val()));
  return seen;
}

const last = (seen: any[]) => seen[seen.length - 1];
const LIST = () => ({ milk: { checked: false }, eggs: { checked: false } });
const CHECKED = { milk: { checked: true }, eggs: { checked: false } };

beforeEach(() => {
  server = new FakeServer(nextPort++);
  server.data['/list'] = LIST();
});

afterEach(async () => {
  for (const db of open.splice(0)) await db.disconnect().catch(() => {});
  await server.stop();
});

describe('Losing the connection', () => {
  it('keeps the rest of the data when writing while disconnected', async () => {
    await server.start();
    const db = newDb();
    const seen = listen(db, 'list');
    await expect.poll(() => last(seen)).toEqual(LIST());

    await server.stop();
    await expect.poll(() => db.state).toBe('reconnecting');
    const write = db.ref('list/milk/checked').set(true);
    expect(last(seen)).toEqual(CHECKED);

    await server.start();
    await write;
    await expect.poll(() => server.subscribes.length, { timeout: 5000 }).toBe(2);
    expect(server.writes).toHaveLength(1);
  });

  it('never shows the old value between the ack and the new snapshot', async () => {
    await server.start();
    const db = newDb();
    const seen = listen(db, 'list');
    await expect.poll(() => last(seen)).toEqual(LIST());

    await server.stop();
    await expect.poll(() => db.state).toBe('reconnecting');
    const write = db.ref('list/milk/checked').set(true);
    server.snapshotDelay = 200;
    await server.start();
    await write;
    await new Promise((resolve) => setTimeout(resolve, 400));
    expect(seen).toEqual([LIST(), CHECKED]);
  });

  it('does not repeat child_added for children it already has', async () => {
    await server.start();
    const db = newDb();
    const added: (string | null)[] = [];
    db.ref('list').on('child_added', (snap) => added.push(snap.key));
    await expect.poll(() => added.length).toBe(2);

    server.data['/list'].stew = { checked: false };
    server.drop();
    await expect.poll(() => added.length, { timeout: 5000 }).toBe(3);
    expect(added[2]).toBe('stew');
  });

  it('resubscribes a query with its tag', async () => {
    await server.start();
    const db = newDb();
    db.ref('list').orderByChild('checked').limitToFirst(5).on('value', () => {});
    await expect.poll(() => server.subscribes.length).toBe(1);

    server.drop();
    await expect.poll(() => server.subscribes.length, { timeout: 5000 }).toBe(2);
    expect(server.subscribes[0].tag).toBeDefined();
    expect(server.subscribes[1].tag).toBe(server.subscribes[0].tag);
  });

  it('stops serving cached data when access was lost', async () => {
    await server.start();
    const db = newDb();
    const seen = listen(db, 'list');
    await expect.poll(() => last(seen)).toEqual(LIST());

    server.denySubscribe = true;
    server.drop();
    await expect.poll(() => server.subscribes.length, { timeout: 5000 }).toBe(2);
    await expect.poll(() => db._getCachedValue('list').found).toBe(false);
  });
});

describe('Starting without a connection', () => {
  it('keeps writes and listeners, and sends them once connected', async () => {
    const db = newDb();
    const errors: Error[] = [];
    db.onError((error) => errors.push(error));
    const seen = listen(db, 'list');
    let settled = false;
    const write = db.ref('list/milk/checked').set(true).finally(() => (settled = true));

    await expect.poll(() => db.state).toBe('reconnecting');
    expect(errors.length).toBeGreaterThan(0);
    expect(db.getPendingWriteCount()).toBe(1);
    expect(settled).toBe(false);

    await server.start();
    await write;
    await expect.poll(() => last(seen), { timeout: 5000 }).toEqual(CHECKED);
    expect(seen).not.toContain(null);
  });

  it('subscribes waiting listeners when connect() is called again', async () => {
    const db = newDb();
    const seen = listen(db, 'list');
    await expect.poll(() => db.state).toBe('reconnecting');

    await server.start();
    await db.connect();
    await expect.poll(() => last(seen)).toEqual(LIST());
    expect(server.tokens).toHaveLength(1);
  });

  it('gives up after connect() fails with nothing waiting', async () => {
    const db = newDb();
    await expect(db.connect()).rejects.toThrow();
    expect(db.state).toBe('disconnected');
  });

  it('still rejects held writes when the server rejects the token', async () => {
    server.rejectToken = () => true;
    await server.start();
    const db = newDb({ token: 'bad' });
    await expect(db.ref('list/milk/checked').set(true)).rejects.toMatchObject({ code: 'auth_failed' });
    expect(db.state).toBe('disconnected');
    expect(db.getPendingWriteCount()).toBe(0);
  });
});

describe('Token function', () => {
  it('is called for each connection', async () => {
    await server.start();
    let n = 0;
    const db = newDb({ token: async () => `token-${++n}` });
    await db.connect();
    server.rejectToken = (token) => token === 'token-1';
    server.drop();
    await expect.poll(() => server.tokens, { timeout: 5000 }).toEqual(['token-1', 'token-2']);
    await expect.poll(() => db.auth?.uid).toBe('token-2');
  });

  it('recovers once it returns a good token, and reports the rejection', async () => {
    await server.start();
    let token = 'old';
    const db = newDb({ token: () => token });
    const errors: any[] = [];
    db.onError((error) => errors.push(error));
    await db.connect();

    server.rejectToken = (t) => t === 'old';
    server.drop();
    await expect.poll(() => errors.some((e) => e.code === 'auth_failed'), { timeout: 5000 }).toBe(true);
    token = 'new';
    await expect.poll(() => db.auth?.uid, { timeout: 8000 }).toBe('new');
  }, 15000);

  it('keeps retrying when it throws', async () => {
    await server.start();
    let fail = true;
    const db = newDb({
      token: async () => {
        if (fail) throw new Error('no network');
        return 'ok';
      },
    });
    const seen = listen(db, 'list');
    await expect.poll(() => db.state).toBe('reconnecting');
    fail = false;
    await expect.poll(() => last(seen), { timeout: 5000 }).toEqual(LIST());
  });

  it('connects anonymously when it returns null', async () => {
    await server.start();
    const db = newDb({ token: () => null });
    await db.connect();
    expect(server.tokens).toEqual(['']);
    expect(db.auth?.provider).toBe('anonymous');
  });

  it('can be passed to signIn and is used on reconnect', async () => {
    await server.start();
    const db = newDb();
    await db.connect();
    let n = 0;
    await db.signIn(() => `user-${++n}`);
    expect(db.auth?.uid).toBe('user-1');
    server.drop();
    await expect.poll(() => db.auth?.uid, { timeout: 5000 }).toBe('user-2');
  });
});

describe('Local update()', () => {
  it('replaces each child, and only touches the given path for path keys', async () => {
    server.data['/lines'] = { a: { text: 'Monday', heading: 1 }, b: { text: 'stew', n: { x: 1, y: 2 } } };
    await server.start();
    const db = newDb();
    const seen = listen(db, 'lines');
    await expect.poll(() => seen.length).toBe(1);

    db.ref('lines').update({ a: { text: 'Monday' }, 'b/n/x': 5, 'c/d': 1 }).catch(() => {});
    expect(last(seen)).toEqual({ a: { text: 'Monday' }, b: { text: 'stew', n: { x: 5, y: 2 } }, c: { d: 1 } });
    db.ref('lines').update({ a: null, 'b/n/y': null }).catch(() => {});
    expect(last(seen)).toEqual({ b: { text: 'stew', n: { x: 5 } }, c: { d: 1 } });
    expect(seen[0].a.heading).toBe(1); // earlier snapshots aren't changed
  });
});
