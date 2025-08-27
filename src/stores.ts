import { v4 as uuidv4 } from "uuid";

export type OutboxRecord = {
  id: string;
  routingKey: string;
  payload: any;
  headers: Record<string, string>;
  attempts: number;
  nextAt: number;
};

export class InMemoryOutbox {
  private items: OutboxRecord[] = [];

  put(routingKey: string, payload: any, headers: Record<string, string> = {}) {
    const rec: OutboxRecord = {
      id: uuidv4(),
      routingKey,
      payload,
      headers,
      attempts: 0,
      nextAt: Date.now()
    };
    this.items.push(rec);
    return rec.id;
  }

  due(now = Date.now()) {
    return this.items.filter(x => x.nextAt <= now);
  }

  reschedule(id: string, delayMs: number) {
    const it = this.items.find(x => x.id === id);
    if (it) {
      it.attempts += 1;
      it.nextAt = Date.now() + delayMs;
    }
  }

  delete(id: string) {
    this.items = this.items.filter(x => x.id !== id);
  }
}

export class InMemoryInbox {
  private seen = new Map<string, number>();
  constructor(private ttlMs: number = 6 * 60 * 60 * 1000) {}

  isProcessed(key: string) {
    const v = this.seen.get(key);
    if (!v) return false;
    if (Date.now() - v > this.ttlMs) {
      this.seen.delete(key);
      return false;
    }
    return true;
  }
  markProcessed(key: string) {
    this.seen.set(key, Date.now());
  }
}
