/** A small in-process Lark server for tests that need a real connection. */

import { WebSocketServer, type WebSocket as ServerSocket } from 'ws';

export type Message = Record<string, any>;

export class FakeServer {
  data: Record<string, any> = {};
  joins: Message[] = [];
  tokens: string[] = [];
  subscribes: Message[] = [];
  writes: Message[] = [];
  /** Return a message to refuse a token with. */
  refuseToken: (token: string) => string | undefined = () => undefined;
  /** Handle a message instead of the default answer by returning true. */
  intercept: (send: (message: Message) => void, message: Message, socket: ServerSocket) => boolean = () => false;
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
    wss.clients.forEach((client) => client.terminate());
    return new Promise((resolve) => wss.close(() => resolve()));
  }

  drop(): void {
    this.wss?.clients.forEach((client) => client.terminate());
  }

  private handle(socket: ServerSocket, m: Message): void {
    const send = (message: Message) => {
      if (socket.readyState === 1) socket.send(JSON.stringify(message));
    };
    if (m.o === 'j') this.joins.push(m);
    if (m.o === 'au') this.tokens.push(m.t);
    if (m.o === 'sb') this.subscribes.push(m);
    if (['s', 'u', 'd', 'tx'].includes(m.o)) this.writes.push(m);
    if (m.o === 'pi' || this.intercept(send, m, socket)) return;

    if (m.o === 'j') return send({ jc: m.r, vp: [], cid: `cid-${this.joins.length}` });
    if (m.o === 'ua') return send({ ac: m.r, au: 'anon' });
    if (m.o === 'au') {
      const refusal = this.refuseToken(m.t);
      return send(refusal ? { ae: m.r, err: refusal } : { ac: m.r, au: m.t });
    }
    if (m.o === 'sb') send({ ev: 'put', sp: m.p, p: '/', v: this.data[m.p] ?? null, tag: m.tag });
    if (m.o === 'o') return send({ oc: m.r, ov: this.data[m.p] ?? null });
    if (m.o === 's') this.data[m.p] = m.v;
    if (m.o === 'tx') {
      const condition = m.ops.find((op: Message) => op.o === 'c');
      if (condition && condition.v !== (this.data[condition.p] ?? null)) {
        return send({ n: m.r, e: 'condition_failed' });
      }
      for (const op of m.ops) if (op.o === 's') this.data[op.p] = op.v;
    }
    send({ a: m.r });
  }
}
