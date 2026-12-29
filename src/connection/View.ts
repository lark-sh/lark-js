/**
 * View - represents a client's subscription to a database path.
 *
 * Each View encapsulates all state for a single subscription:
 * - Path and query parameters
 * - Event callbacks by type
 * - Ordered children (keys in sorted order, sorted by client)
 * - Local cache of visible data
 *
 * This mirrors the server's View concept, enabling:
 * - Per-View caching (no shared global cache)
 * - Client-side sorting (ignores server's ak/mv hints)
 * - Local-first writes (future)
 * - Independent reconnection per View
 */

import type { DataSnapshot } from '../DataSnapshot';
import { EventType } from '../protocol/constants';
import { QueryParams } from '../protocol/messages';
import { getValueAtPath, isAtOrBelow, joinPath, normalizePath, setValueAtPath, sortedUpdates } from '../utils/path';
import { getSortedKeys, compareKeys, getSortValue, compareEntries, compareValues, createSortEntries, SortEntry } from '../utils/sort';

export type SnapshotCallback = (snapshot: DataSnapshot, previousChildKey?: string | null) => void;

interface SubscriptionEntry {
  callback: SnapshotCallback;
  unsubscribe: () => void;
}

/** A pending write operation that hasn't been ACKed yet */
export interface PendingWriteEntry {
  requestId: string;
  relativePath: string;  // Relative to this View's path ('/' for the view itself)
  value: unknown;
  operation: 'set' | 'update' | 'delete';
}

/**
 * How long a volatile write hides what the server sends for its path. The
 * server echoes volatile writes late and doesn't say whose they are, so without
 * this a value being written many times a second would keep jumping back.
 */
const VOLATILE_HOLD_MS = 1000;

/** This client's latest volatile write to a path. It is never acked. */
interface VolatileWrite {
  relativePath: string;
  value: unknown; // null = delete
  time: number;
  /** Whether the server sent something for the path since, which then replaces it */
  answered: boolean;
}

/**
 * What the server stores for a written value: no nulls, and no objects without
 * children. Returns null if nothing is left.
 */
function withoutNulls(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (typeof value !== 'object') return value;
  if (Array.isArray(value)) {
    const items = value.map(withoutNulls);
    return items.some((item) => item !== null) ? items : null;
  }

  const result: Record<string, unknown> = {};
  for (const [key, child] of Object.entries(value)) {
    const kept = withoutNulls(child);
    if (kept !== null) result[key] = kept;
  }
  // A priority needs a value to belong to
  const hasValue = Object.keys(result).some((key) => key !== '.priority');
  return hasValue ? result : null;
}

export class View {
  /** The absolute path this View is subscribed to */
  readonly path: string;

  /** Query parameters for this View (ordering, limits, ranges) */
  private _queryParams: QueryParams | null;

  /** Event callbacks organized by event type */
  private eventCallbacks = new Map<EventType, SubscriptionEntry[]>();

  /** Child keys in sorted order (computed from display cache) */
  private _orderedChildren: string[] = [];

  /** Server cache: what the server has told us (baseline) */
  private _serverCache: unknown = null;

  /** Whether we've received the initial snapshot from the server */
  private _hasReceivedInitialSnapshot = false;

  /**
   * Whether the server cache is waiting for a snapshot: none has arrived yet, or
   * the connection dropped since the last one. Until then the server sends no
   * events for this View, so an acked write has to be kept locally.
   */
  private _awaitingSnapshot = true;

  /** Pending write operations that haven't been ACKed yet (for local-first) */
  private _pendingWriteData: PendingWriteEntry[] = [];

  /** Volatile writes shown over the server's value, at most one per path */
  private _volatileWrites: VolatileWrite[] = [];

  /** Cached display value (server + pending writes merged) - invalidated when either changes */
  private _displayCacheValid = false;
  private _displayCache: unknown = null;

  constructor(path: string, queryParams?: QueryParams) {
    this.path = normalizePath(path);
    this._queryParams = queryParams ?? null;
  }

  /** Get the current query parameters */
  get queryParams(): QueryParams | null {
    return this._queryParams;
  }

  /**
   * Update query parameters and re-sort cached data.
   * Returns true if queryParams actually changed.
   */
  updateQueryParams(newQueryParams?: QueryParams): boolean {
    const newParams = newQueryParams ?? null;

    // Check if params actually changed
    if (this.queryParamsEqual(this._queryParams, newParams)) {
      return false;
    }

    this._queryParams = newParams;

    // Invalidate display cache and re-sort
    this._displayCacheValid = false;
    this.recomputeOrderedChildren();

    return true;
  }

  /**
   * Compare two QueryParams objects for equality.
   */
  private queryParamsEqual(a: QueryParams | null, b: QueryParams | null): boolean {
    if (a === b) return true;
    if (a === null || b === null) return false;

    // Compare all relevant fields
    return (
      a.orderBy === b.orderBy &&
      a.orderByChild === b.orderByChild &&
      a.limitToFirst === b.limitToFirst &&
      a.limitToLast === b.limitToLast &&
      a.startAt === b.startAt &&
      a.startAtKey === b.startAtKey &&
      a.endAt === b.endAt &&
      a.endAtKey === b.endAtKey &&
      a.equalTo === b.equalTo &&
      a.equalToKey === b.equalToKey
    );
  }

  // ============================================
  // Subscription Management
  // ============================================

  /**
   * Add a callback for an event type.
   * Returns an unsubscribe function.
   */
  addCallback(eventType: EventType, callback: SnapshotCallback): () => void {
    if (!this.eventCallbacks.has(eventType)) {
      this.eventCallbacks.set(eventType, []);
    }

    const unsubscribe = () => {
      this.removeCallback(eventType, callback);
    };

    this.eventCallbacks.get(eventType)!.push({ callback, unsubscribe });
    return unsubscribe;
  }

  /**
   * Remove a specific callback for an event type.
   */
  removeCallback(eventType: EventType, callback: SnapshotCallback): void {
    const entries = this.eventCallbacks.get(eventType);
    if (!entries) return;

    const index = entries.findIndex((entry) => entry.callback === callback);
    if (index !== -1) {
      entries.splice(index, 1);
    }

    // Clean up empty arrays
    if (entries.length === 0) {
      this.eventCallbacks.delete(eventType);
    }
  }

  /**
   * Remove all callbacks for an event type.
   */
  removeAllCallbacks(eventType: EventType): void {
    this.eventCallbacks.delete(eventType);
  }

  /**
   * Get all subscribed event types.
   */
  getEventTypes(): EventType[] {
    return Array.from(this.eventCallbacks.keys());
  }

  /**
   * Get callbacks for a specific event type.
   */
  getCallbacks(eventType: EventType): SubscriptionEntry[] {
    return this.eventCallbacks.get(eventType) ?? [];
  }

  /**
   * Check if there are any callbacks registered.
   */
  hasCallbacks(): boolean {
    return this.eventCallbacks.size > 0;
  }

  /**
   * Check if there's a callback for a specific event type.
   */
  hasCallbacksForType(eventType: EventType): boolean {
    const entries = this.eventCallbacks.get(eventType);
    return entries !== undefined && entries.length > 0;
  }

  // ============================================
  // Cache Management (Dual Cache: Server + Pending Writes)
  // ============================================

  /**
   * Set the server cache (what the server told us).
   * This is the baseline before pending writes are applied.
   * Deep clones the value to ensure each View has its own copy.
   */
  setServerCache(value: unknown): void {
    // Deep clone to ensure this View has its own copy (important for multi-view)
    this._serverCache = this.deepClone(value);
    this._hasReceivedInitialSnapshot = true;
    this._awaitingSnapshot = false;
    this.invalidateDisplayCache();
  }

  /**
   * Get the server cache (baseline without pending writes).
   */
  getServerCache(): unknown {
    return this._serverCache;
  }

  /**
   * Get the display cache (server + pending writes merged).
   * This is what should be shown to the user.
   */
  getDisplayCache(): unknown {
    if (!this._displayCacheValid) {
      this._displayCache = this.computeMergedCache();
      this._displayCacheValid = true;
    }
    return this._displayCache;
  }

  /**
   * Alias for getDisplayCache() - this is what callbacks receive.
   */
  getCache(): unknown {
    return this.getDisplayCache();
  }

  /**
   * Invalidate the display cache (call when serverCache or pendingWrites change).
   */
  private invalidateDisplayCache(): void {
    this._displayCacheValid = false;
    this.recomputeOrderedChildren();
  }

  /**
   * Compute the merged cache (serverCache + pendingWrites), with query constraints applied.
   */
  private computeMergedCache(): unknown {
    let result: unknown;

    if (!this.hasLocalWrites()) {
      result = this._serverCache;
    } else {
      // Deep clone server cache to avoid mutations
      result = this.deepClone(this._serverCache);

      // Apply each pending write in order
      for (const write of this._pendingWriteData) {
        result = this.applyWrite(result, write);
      }
      for (const { relativePath, value } of this._volatileWrites) {
        result = this.applyWrite(result, { requestId: '', relativePath, value, operation: 'set' });
      }
    }

    // Apply query constraints (range filtering and limits) to the merged result
    return this.applyQueryConstraints(result);
  }

  /**
   * Apply query constraints (range filtering and limits) to data.
   * This ensures the displayCache only contains data matching the query.
   */
  private applyQueryConstraints(data: unknown): unknown {
    // No constraints to apply if no query params or data isn't an object
    if (!this._queryParams) {
      return data;
    }

    if (data === null || typeof data !== 'object' || Array.isArray(data)) {
      return data;
    }

    const obj = data as Record<string, unknown>;

    // Check if we have any filtering/limiting to do
    const hasRangeFilter =
      this._queryParams.startAt !== undefined ||
      this._queryParams.startAfter !== undefined ||
      this._queryParams.endAt !== undefined ||
      this._queryParams.endBefore !== undefined ||
      this._queryParams.equalTo !== undefined;
    const hasLimit =
      this._queryParams.limitToFirst !== undefined ||
      this._queryParams.limitToLast !== undefined;

    if (!hasRangeFilter && !hasLimit) {
      return data;
    }

    // Get sorted entries
    let entries = createSortEntries(obj, this._queryParams);

    // Apply range filters (startAt, endAt, startAfter, endBefore, equalTo)
    if (hasRangeFilter) {
      entries = this.filterByRange(entries);
    }

    // Apply limits (limitToFirst, limitToLast)
    if (hasLimit) {
      entries = this.applyLimits(entries);
    }

    // Convert back to object
    if (entries.length === 0) {
      return null;
    }

    const result: Record<string, unknown> = {};
    for (const entry of entries) {
      result[entry.key] = entry.value;
    }

    return result;
  }

  /**
   * Filter entries by range constraints (startAt, endAt, startAfter, endBefore, equalTo).
   */
  private filterByRange(entries: SortEntry[]): SortEntry[] {
    if (!this._queryParams) return entries;

    const {
      orderBy,
      startAt, startAtKey,
      startAfter, startAfterKey,
      endAt, endAtKey,
      endBefore, endBeforeKey,
      equalTo, equalToKey
    } = this._queryParams;

    // For orderByKey, the startAt/endAt values are compared against the key directly
    const isOrderByKey = orderBy === 'key';

    return entries.filter(entry => {
      // For orderByKey, compare against key; otherwise compare against sortValue
      const compareValue = isOrderByKey ? entry.key : entry.sortValue;
      const compareFn = isOrderByKey
        ? (a: unknown, b: unknown) => compareKeys(a as string, b as string)
        : compareValues;

      // equalTo filter - most restrictive, check first
      if (equalTo !== undefined) {
        const cmp = compareFn(compareValue, equalTo);
        if (cmp !== 0) return false;
        if (equalToKey !== undefined && !isOrderByKey) {
          const keyCmp = compareKeys(entry.key, equalToKey);
          if (keyCmp !== 0) return false;
        }
        return true;
      }

      // startAt filter (inclusive)
      if (startAt !== undefined) {
        const cmp = compareFn(compareValue, startAt);
        if (cmp < 0) return false;
        if (cmp === 0 && startAtKey !== undefined && !isOrderByKey) {
          const keyCmp = compareKeys(entry.key, startAtKey);
          if (keyCmp < 0) return false;
        }
      }

      // startAfter filter (exclusive)
      if (startAfter !== undefined) {
        const cmp = compareFn(compareValue, startAfter);
        if (cmp < 0) return false;
        if (cmp === 0) {
          if (startAfterKey !== undefined && !isOrderByKey) {
            const keyCmp = compareKeys(entry.key, startAfterKey);
            if (keyCmp <= 0) return false;
          } else {
            // startAfter without key means exclude all with same value
            return false;
          }
        }
      }

      // endAt filter (inclusive)
      if (endAt !== undefined) {
        const cmp = compareFn(compareValue, endAt);
        if (cmp > 0) return false;
        if (cmp === 0 && endAtKey !== undefined && !isOrderByKey) {
          const keyCmp = compareKeys(entry.key, endAtKey);
          if (keyCmp > 0) return false;
        }
      }

      // endBefore filter (exclusive)
      if (endBefore !== undefined) {
        const cmp = compareFn(compareValue, endBefore);
        if (cmp > 0) return false;
        if (cmp === 0) {
          if (endBeforeKey !== undefined && !isOrderByKey) {
            const keyCmp = compareKeys(entry.key, endBeforeKey);
            if (keyCmp >= 0) return false;
          } else {
            // endBefore without key means exclude all with same value
            return false;
          }
        }
      }

      return true;
    });
  }

  /**
   * Apply limit constraints (limitToFirst, limitToLast) to entries.
   * Entries are already sorted, so we just slice.
   */
  private applyLimits(entries: SortEntry[]): SortEntry[] {
    if (!this._queryParams) return entries;

    const { limitToFirst, limitToLast } = this._queryParams;

    if (limitToFirst !== undefined) {
      return entries.slice(0, limitToFirst);
    }

    if (limitToLast !== undefined) {
      return entries.slice(-limitToLast);
    }

    return entries;
  }

  /**
   * Apply a single write operation to a value.
   */
  private applyWrite(base: unknown, write: PendingWriteEntry): unknown {
    const { relativePath, value, operation } = write;

    if (operation === 'delete') {
      if (relativePath === '/') {
        return null;
      }
      return this.deleteAtPath(base, relativePath);
    }

    if (operation === 'set') {
      return value === null ? this.deleteAtPath(base, relativePath) : this.setAtPath(base, relativePath, value);
    }

    if (operation === 'update') {
      // Like the server, an update replaces each key's whole value. A key can
      // be a path ('child/count'), which leaves its siblings alone.
      const prefix = relativePath === '/' ? '' : relativePath;
      let result = base;
      for (const [key, child] of sortedUpdates(value)) {
        const childPath = normalizePath(prefix + key);
        result = child === null ? this.deleteAtPath(result, childPath) : this.setAtPath(result, childPath, child);
      }
      return result;
    }

    return base;
  }

  /**
   * Set a value at a path in an object, creating intermediate objects as needed.
   */
  private setAtPath(obj: unknown, path: string, value: unknown): unknown {
    if (path === '/') return value;

    const segments = path.split('/').filter(s => s.length > 0);
    if (segments.length === 0) return value;

    // Ensure we have an object to work with
    const result = (obj === null || obj === undefined || typeof obj !== 'object')
      ? {}
      : { ...(obj as object) };

    let current: Record<string, unknown> = result as Record<string, unknown>;
    for (let i = 0; i < segments.length - 1; i++) {
      const key = segments[i];
      if (current[key] === null || current[key] === undefined || typeof current[key] !== 'object') {
        current[key] = {};
      } else {
        current[key] = { ...(current[key] as object) };
      }
      current = current[key] as Record<string, unknown>;
    }

    const lastKey = segments[segments.length - 1];
    current[lastKey] = value;

    return result;
  }

  /**
   * Delete a value at a path in an object. Like on the server, a parent left
   * without children is gone too. Doesn't change `obj`.
   */
  private deleteAtPath(obj: unknown, path: string): unknown {
    const remove = (node: unknown, [key, ...rest]: string[]): unknown => {
      if (key === undefined) return null;
      if (node === null || typeof node !== 'object' || !(key in node)) return node ?? null;

      const result = { ...node } as Record<string, unknown>;
      const child = remove(result[key], rest);
      if (child === null) delete result[key];
      else result[key] = child;
      return Object.keys(result).some((k) => k !== '.priority') ? result : null;
    };
    return remove(obj ?? null, path.split('/').filter((segment) => segment.length > 0));
  }

  /**
   * Deep clone a value.
   */
  private deepClone(value: unknown): unknown {
    if (value === null || value === undefined) return value;
    if (typeof value !== 'object') return value;
    if (Array.isArray(value)) return value.map(v => this.deepClone(v));
    const result: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) {
      result[k] = this.deepClone(v);
    }
    return result;
  }

  /**
   * Recompute ordered children from display cache.
   */
  private recomputeOrderedChildren(): void {
    const displayCache = this.getDisplayCache();
    if (displayCache && typeof displayCache === 'object' && !Array.isArray(displayCache)) {
      this._orderedChildren = getSortedKeys(displayCache as Record<string, unknown>, this.queryParams);
    } else {
      this._orderedChildren = [];
    }
  }

  /**
   * Get a value from the display cache at a relative or absolute path.
   * If the path is outside this View's scope, returns undefined.
   */
  getCacheValue(path: string): { value: unknown; found: boolean } {
    const normalized = normalizePath(path);
    const displayCache = this.getDisplayCache();

    // Check if the requested path is within this View's scope
    if (normalized === this.path) {
      // Exact match - return full cache
      if (displayCache !== undefined && displayCache !== null) {
        return { value: displayCache, found: true };
      }
      // Even if cache is null/undefined, if we have received initial snapshot, we "found" null
      if (this._hasReceivedInitialSnapshot || this.hasLocalWrites()) {
        // Convert undefined to null (null = no data at path)
        return { value: displayCache ?? null, found: true };
      }
      return { value: undefined, found: false };
    }

    // Check if path is a descendant of this View's path
    if (normalized.startsWith(this.path + '/') || this.path === '/') {
      const relativePath = this.path === '/'
        ? normalized
        : normalized.slice(this.path.length);

      if (this._hasReceivedInitialSnapshot || this.hasLocalWrites()) {
        const extractedValue = getValueAtPath(displayCache, relativePath);
        // Convert undefined to null (null = no data at path)
        return { value: extractedValue ?? null, found: true };
      }
    }

    return { value: undefined, found: false };
  }

  /**
   * Update a child value in the SERVER cache.
   * relativePath should be relative to this View's path.
   * Called when server events (put/patch) arrive.
   */
  updateServerCacheChild(relativePath: string, value: unknown): void {
    if (relativePath === '/') {
      // Full replacement
      this.setServerCache(value);
      return;
    }

    // Extract child key from relative path
    const segments = relativePath.split('/').filter((s) => s.length > 0);
    if (segments.length === 0) return;

    if (value === null) {
      this._serverCache = this.deleteAtPath(this._serverCache, relativePath);
      this.invalidateDisplayCache();
      return;
    }

    // Ensure serverCache is an object
    if (this._serverCache === null || this._serverCache === undefined || typeof this._serverCache !== 'object') {
      this._serverCache = {};
    }

    const cache = this._serverCache as Record<string, unknown>;

    if (segments.length === 1) {
      // Direct child update
      cache[segments[0]] = value;
    } else {
      // Nested update
      setValueAtPath(cache, relativePath, value);
    }

    this.invalidateDisplayCache();
  }

  /**
   * Remove a child from the SERVER cache.
   */
  removeServerCacheChild(relativePath: string): void {
    this.updateServerCacheChild(relativePath, null);
  }

  /**
   * Check if we've received the initial snapshot.
   */
  get hasReceivedInitialSnapshot(): boolean {
    return this._hasReceivedInitialSnapshot;
  }

  /** Whether the data may be out of date until a snapshot arrives. */
  get awaitingSnapshot(): boolean {
    return this._awaitingSnapshot;
  }

  // ============================================
  // Ordered Children
  // ============================================

  /**
   * Get the ordered children keys.
   */
  get orderedChildren(): string[] {
    return [...this._orderedChildren];
  }

  /**
   * Get the previous sibling key for a given key.
   * Returns null if the key is first or not found.
   */
  getPreviousChildKey(key: string): string | null {
    const idx = this._orderedChildren.indexOf(key);
    if (idx <= 0) return null;
    return this._orderedChildren[idx - 1];
  }

  /**
   * Check if a key exists in the ordered children.
   */
  hasChild(key: string): boolean {
    return this._orderedChildren.includes(key);
  }

  // ============================================
  // Query Helpers
  // ============================================

  /**
   * Check if this View has query parameters.
   */
  hasQuery(): boolean {
    if (!this.queryParams) return false;
    return !!(
      this.queryParams.limitToFirst ||
      this.queryParams.limitToLast ||
      this.queryParams.startAt !== undefined ||
      this.queryParams.endAt !== undefined ||
      this.queryParams.equalTo !== undefined ||
      this.queryParams.orderBy ||
      this.queryParams.orderByChild
    );
  }

  /**
   * Check if this View has limit constraints.
   */
  hasLimit(): boolean {
    if (!this.queryParams) return false;
    return !!(this.queryParams.limitToFirst || this.queryParams.limitToLast);
  }

  /**
   * Check if this View loads all data (no limits, no range filters).
   * A View that loads all data can serve as a "complete" cache for child paths.
   */
  loadsAllData(): boolean {
    if (!this.queryParams) return true; // No query params = loads all data

    const hasLimit = !!(this.queryParams.limitToFirst || this.queryParams.limitToLast);
    const hasRangeFilter =
      this.queryParams.startAt !== undefined ||
      this.queryParams.endAt !== undefined ||
      this.queryParams.equalTo !== undefined ||
      this.queryParams.startAfter !== undefined ||
      this.queryParams.endBefore !== undefined;

    return !hasLimit && !hasRangeFilter;
  }

  // ============================================
  // Pending Writes (for local-first)
  // ============================================

  /**
   * Get current pending write IDs (to include in pw field).
   */
  getPendingWriteIds(): string[] {
    return this._pendingWriteData.map(w => w.requestId);
  }

  /**
   * Add a pending write with its data.
   * This is used for local-first writes - the write is applied to displayCache immediately.
   * A volatile write has no request ID ('').
   */
  addPendingWriteData(
    requestId: string,
    relativePath: string,
    value: unknown,
    operation: 'set' | 'update' | 'delete'
  ): void {
    // It replaces what volatile writes show at or below the paths it writes
    const written =
      operation === 'update'
        ? sortedUpdates(value).map(([key, child]): [string, unknown] => [joinPath(relativePath, key), child])
        : [[normalizePath(relativePath), operation === 'delete' ? null : value] as [string, unknown]];
    for (const [path, child] of written) {
      this._volatileWrites = this._volatileWrites.filter((w) => !isAtOrBelow(w.relativePath, path));
      if (requestId === '') {
        this._volatileWrites.push({
          relativePath: path,
          value: withoutNulls(child),
          time: Date.now(),
          answered: false,
        });
      }
    }
    if (requestId === '') {
      this.invalidateDisplayCache();
      return;
    }

    // An update's own nulls are deletes, which applyWrite() handles
    const stored =
      operation === 'update'
        ? Object.fromEntries(Object.entries(value as object).map(([key, child]) => [key, withoutNulls(child)]))
        : withoutNulls(value);
    this._pendingWriteData.push({ requestId, relativePath, value: stored, operation });
    this.invalidateDisplayCache();
  }

  /** Whether the display shows any local write, pending or volatile. */
  private hasLocalWrites(): boolean {
    return this._pendingWriteData.length > 0 || this._volatileWrites.length > 0;
  }

  /** Volatile writes shown over the server's value. */
  getVolatileWrites(): ReadonlyArray<Pick<VolatileWrite, 'relativePath' | 'value'>> {
    return this._volatileWrites;
  }

  /** Note that the server sent a value for a path, which replaces volatile writes there. */
  answerVolatileWrites(relativePath: string): void {
    for (const write of this._volatileWrites) {
      if (isAtOrBelow(write.relativePath, relativePath) || isAtOrBelow(relativePath, write.relativePath)) {
        write.answered = true;
      }
    }
    this.dropAnsweredVolatileWrites();
  }

  /** Show the server's value for volatile writes that it answered and that were held long enough. */
  dropAnsweredVolatileWrites(): void {
    const now = Date.now();
    const kept = this._volatileWrites.filter((w) => !w.answered || now - w.time < VOLATILE_HOLD_MS);
    if (kept.length === this._volatileWrites.length) return;
    this._volatileWrites = kept;
    this.invalidateDisplayCache();
  }

  /** Milliseconds until dropAnsweredVolatileWrites() has something to do, or null. */
  get volatileHoldLeft(): number | null {
    const answered = this._volatileWrites.filter((w) => w.answered).map((w) => w.time);
    return answered.length > 0 ? Math.max(0, Math.min(...answered) + VOLATILE_HOLD_MS - Date.now()) : null;
  }

  /**
   * Remove a pending write by request ID (on ack or nack).
   * Returns true if the write was found and removed.
   */
  removePendingWrite(requestId: string): boolean {
    const idx = this._pendingWriteData.findIndex(w => w.requestId === requestId);
    if (idx === -1) return false;
    this._pendingWriteData.splice(idx, 1);
    this.invalidateDisplayCache();
    return true;
  }

  /**
   * Remove a pending write the server has acknowledged. While waiting for a
   * snapshot, the write is moved to the server cache, so the View doesn't go
   * back to the older value until the snapshot arrives.
   */
  ackPendingWrite(requestId: string): boolean {
    if (this._awaitingSnapshot) {
      const write = this._pendingWriteData.find((w) => w.requestId === requestId);
      if (write) {
        this._serverCache = this.applyWrite(this.deepClone(this._serverCache), write);
      }
    }
    return this.removePendingWrite(requestId);
  }

  /**
   * Clear all pending writes.
   */
  clearPendingWrites(): void {
    if (this._pendingWriteData.length > 0) {
      this._pendingWriteData = [];
      this.invalidateDisplayCache();
    }
  }

  /**
   * Check if this View has pending writes.
   */
  hasPendingWrites(): boolean {
    return this._pendingWriteData.length > 0;
  }

  /**
   * Get the pending write data (for debugging/testing).
   */
  getPendingWriteData(): PendingWriteEntry[] {
    return [...this._pendingWriteData];
  }

  /**
   * Check if a specific write is pending.
   */
  isWritePending(requestId: string): boolean {
    return this._pendingWriteData.some(w => w.requestId === requestId);
  }

  // ============================================
  // Cleanup
  // ============================================

  /**
   * Keep the server cache, but expect a new snapshot to replace it.
   * Used when the connection closes.
   */
  markAwaitingSnapshot(): void {
    this._awaitingSnapshot = true;
  }

  /**
   * Clear the server cache but preserve callbacks and pending writes.
   * Used when the server no longer allows this View's data to be read.
   */
  clearServerCache(): void {
    this._serverCache = null;
    this._hasReceivedInitialSnapshot = false;
    this._awaitingSnapshot = true;
    this.invalidateDisplayCache();
    // Note: pending writes are preserved for retry on reconnect
  }

  /**
   * Clear everything - used when unsubscribing completely.
   */
  clear(): void {
    this.eventCallbacks.clear();
    this._serverCache = null;
    this._orderedChildren = [];
    this._hasReceivedInitialSnapshot = false;
    this._awaitingSnapshot = true;
    this._pendingWriteData = [];
    this._volatileWrites = [];
    this._displayCacheValid = false;
    this._displayCache = null;
  }
}
