import { EventEmitter } from "node:events";

type Listener<Args extends unknown[]> = (...args: Args) => void;

/**
 * A thin, fully-typed wrapper around Node's `EventEmitter`.
 *
 * Using composition (rather than extending `EventEmitter` directly) lets us give
 * `on`/`once`/`off`/`emit` precise signatures without fighting the loose base
 * class types. The `Record<keyof Events, unknown[]>` constraint accepts plain
 * interfaces whose values are argument tuples.
 */
export class TypedEmitter<Events extends Record<keyof Events, unknown[]>> {
  private readonly emitter = new EventEmitter();

  constructor() {
    // Workers can have many concurrent listeners; avoid noisy warnings.
    this.emitter.setMaxListeners(100);
  }

  on<E extends keyof Events & string>(
    event: E,
    listener: Listener<Events[E]>,
  ): this {
    this.emitter.on(event, listener as Listener<unknown[]>);
    return this;
  }

  once<E extends keyof Events & string>(
    event: E,
    listener: Listener<Events[E]>,
  ): this {
    this.emitter.once(event, listener as Listener<unknown[]>);
    return this;
  }

  off<E extends keyof Events & string>(
    event: E,
    listener: Listener<Events[E]>,
  ): this {
    this.emitter.off(event, listener as Listener<unknown[]>);
    return this;
  }

  protected emit<E extends keyof Events & string>(
    event: E,
    ...args: Events[E]
  ): boolean {
    // Node's EventEmitter throws when an "error" event is emitted with no
    // listener attached. That would turn a transient, recoverable error
    // (e.g. a Redis blip) into a process crash, so we guard against it and
    // surface the error via console instead of throwing.
    if (event === "error" && this.emitter.listenerCount("error") === 0) {
      const [err] = args;
      console.error("[redis-streamq] unhandled error event:", err);
      return false;
    }
    return this.emitter.emit(event, ...args);
  }

  /** Number of listeners attached for an event. */
  listenerCount<E extends keyof Events & string>(event: E): number {
    return this.emitter.listenerCount(event);
  }

  removeAllListeners(): this {
    this.emitter.removeAllListeners();
    return this;
  }
}
