import {
  AbstractComponent,
  AbstractService,
  CancellableSleep,
  CollectorComponent,
  CollectorFn,
  ErrorHandlerFn,
  EventEmittingService,
  IterableProvider,
  ProcessManager,
  QueueOptions,
  SERVICE_STARTED,
  SERVICE_START_ERROR,
  SERVICE_STOPPED,
  SERVICE_STOP_ERROR,
  ServiceEvents,
  ServiceOptions,
  getComponent,
  isA,
  isStartable,
  isStoppable,
  sleep,
  toError,
} from '@sektek/utility-belt';
import {
  EVENT_ERROR,
  EVENT_PROCESSED,
  EVENT_RECEIVED,
  Event,
  EventEndpointComponent,
  EventHandlerEvents,
  ProviderGateway,
  getEventHandlerComponent,
} from '@sektek/synaptik';
import { Message } from '@aws-sdk/client-sqs';

import {
  MESSAGE_DELETED,
  MESSAGE_DELETE_ERROR,
  SqsEventProcessorOptions,
  SqsQueueComponentOptions,
  SqsSettlerEvents,
} from './types/index.js';
import {
  SqsMessageProvider,
  SqsMessageProviderOptions,
} from './sqs-message-provider.js';
import { SqsDeleteSettler } from './sqs-delete-settler.js';
import { SqsEventProcessor } from './sqs-event-processor.js';

const DEFAULT_MAX_NUMBER_OF_MESSAGES = 10;
const DEFAULT_FREQUENCY_MS = 0;
const DEFAULT_ERROR_BACKOFF_MS = 1000;

/**
 * Options for {@link SqsGateway}. Exactly one of `client` and
 * `clientProvider`, and exactly one of `queueUrl` and `queueUrlProvider`, is
 * required.
 */
export type SqsGatewayOptions = ServiceOptions &
  SqsQueueComponentOptions &
  SqsEventProcessorOptions &
  Pick<
    SqsMessageProviderOptions,
    | 'waitTimeSeconds'
    | 'maxNumberOfMessages'
    | 'visibilityTimeout'
    | 'messageAttributeNames'
    | 'messageSystemAttributeNames'
  > & {
    /** Handles each event. A handler that rejects leaves the message queued. */
    handler: EventEndpointComponent<Event>;
    /**
     * Settles a message once it was processed successfully. Defaults to an
     * `SqsDeleteSettler` for the same client and queue.
     *
     * The gateway adds each processed message to it, starts it with the
     * gateway when it is startable, and stops it last on `stop()` when it is
     * stoppable, so pending settlements are flushed after the in-flight
     * handlers finish. Do not also register a startable settler with a
     * `ProcessManager` that stops it before the gateway.
     */
    settler?: CollectorComponent<Message>;
    /**
     * The most handlers that run at once. Defaults to `maxNumberOfMessages`.
     */
    concurrency?: number;
    /**
     * Options of the queue between polling and handling. `maxSize` defaults to
     * `maxNumberOfMessages`, so received messages do not wait long for a free
     * handler.
     */
    queueOptions?: QueueOptions;
    /**
     * Milliseconds to pause between two polls. A long poll already waits for
     * messages, so the default is `0`.
     */
    frequency?: number;
    /**
     * Milliseconds to wait after a failed poll before polling again. Defaults
     * to `1000`.
     */
    errorBackoffMs?: number;
  };

/**
 * Events emitted by {@link SqsGateway}: the event handler events, the service
 * and gateway lifecycle events, the settler events, and the `message:*`
 * events.
 */
export type SqsGatewayEvents = EventHandlerEvents<Event> &
  ServiceEvents &
  SqsSettlerEvents & {
    /** The gateway started polling. */
    'gateway:started': () => void;
    /** The gateway stopped polling and finished the in-flight events. */
    'gateway:stopped': () => void;
    /** A message was retrieved from the queue. */
    'message:received': (message: Message) => void;
    /**
     * A message was handled successfully. Emitted after `event:processed` and
     * before the message is handed to the settler.
     */
    'message:processed': (
      message: Message,
      event: Event,
      result: unknown,
    ) => void;
    /**
     * Retrieving, converting or handling failed. A failed poll carries no
     * message. The message is not deleted.
     */
    'message:error': ErrorHandlerFn<Message>;
  };

class ConvertingMessageProvider
  extends AbstractComponent
  implements IterableProvider<Event>
{
  #provider: SqsMessageProvider;
  #processor: SqsEventProcessor;
  #onConversionError: (error: Error, message: Message) => void;
  #errorBackoffMs: number;
  #stopped = false;
  #backoff: CancellableSleep | undefined;

  constructor(
    provider: SqsMessageProvider,
    processor: SqsEventProcessor,
    onConversionError: (error: Error, message: Message) => void,
    errorBackoffMs: number,
  ) {
    super();
    this.#provider = provider;
    this.#processor = processor;
    this.#onConversionError = onConversionError;
    this.#errorBackoffMs = errorBackoffMs;
  }

  async start(): Promise<void> {
    this.#stopped = false;
    this.emit(SERVICE_STARTED);
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    this.#backoff?.cancel();
    this.emit(SERVICE_STOPPED);
  }

  async *values(): AsyncGenerator<Event> {
    for (const message of await this.#receive()) {
      if (this.#stopped) {
        return;
      }

      const event = await this.#convert(message);

      if (event) {
        yield event;
      }
    }
  }

  async #receive(): Promise<Message[]> {
    try {
      return await this.#provider.values();
    } catch {
      this.#backoff = sleep(this.#errorBackoffMs);
      await this.#backoff;
      this.#backoff = undefined;

      return [];
    }
  }

  async #convert(message: Message): Promise<Event | undefined> {
    try {
      return await this.#processor.process(message);
    } catch (err) {
      this.#onConversionError(toError(err), message);

      return undefined;
    }
  }
}

class PendingSettlements extends AbstractComponent {
  #pending = new Set<Promise<void>>();

  async track(settlement: Promise<void>): Promise<void> {
    this.#pending.add(settlement);

    try {
      await settlement;
    } finally {
      this.#pending.delete(settlement);
    }
  }

  async start(): Promise<void> {
    this.emit(SERVICE_STARTED);
  }

  async stop(): Promise<void> {
    await Promise.allSettled(this.#pending);
    this.emit(SERVICE_STOPPED);
  }
}

/**
 * A gateway that polls an SQS queue, converts each message to an Event, runs
 * the handler and deletes the message only after the handler succeeded.
 *
 * Delivery is at-least-once. A message whose conversion or handler failed is
 * not deleted and is delivered again after its visibility timeout, so handlers
 * must tolerate duplicates. Keep the visibility timeout longer than the time a
 * message waits for and spends in its handler. A failed deletion is reported
 * by the settler as `message:deleteError` and never changes the handler
 * outcome.
 *
 * The gateway wraps a `ProviderGateway` and builds an `SqsMessageProvider`,
 * an `SqsEventProcessor` and, unless `settler` is given, an
 * `SqsDeleteSettler` from its options. It manages their lifecycles with two
 * internal `ProcessManager`s, one for polling and one for settlement, which
 * register with `processManager` together with the gateway, so the components
 * it builds add no signal listeners of their own.
 *
 * For a successful message the events are `message:received`, `event:received`,
 * `event:processed`, `message:processed`, then the settler's `message:deleted`.
 * A conversion failure emits `message:error` with the message, and the rest of
 * the batch is still handled. A handler failure emits `event:error` and then
 * `message:error`. A failed poll emits `message:error` once, without a
 * message, and polling resumes after `errorBackoffMs`.
 *
 * `start()` starts the settlement manager (a startable settler) and then the
 * polling manager (the message provider, the converter and the inner gateway).
 * `stop()` stops the polling manager, which aborts the in-flight long poll and
 * finishes the events already received, and then the settlement manager,
 * which waits for pending settlements and stops the settler last. Messages received but
 * not yet queued for handling are dropped and reappear after their visibility
 * timeout.
 *
 * @example
 * ```ts
 * const gateway = new SqsGateway({
 *   client: sqsClient,
 *   queueUrl,
 *   handler: (event: Event) => console.log(event),
 * });
 * gateway.on('message:error', (error, message) => alert(message?.MessageId));
 * await gateway.start();
 * ```
 */
export class SqsGateway
  extends AbstractService
  implements EventEmittingService<SqsGatewayEvents>
{
  #provider: SqsMessageProvider;
  #processor: SqsEventProcessor;
  #source: ConvertingMessageProvider;
  #gateway: ProviderGateway;
  #settle: CollectorFn<Message>;
  #results = new WeakMap<Event, unknown>();
  #pending = new PendingSettlements();
  #polling: ProcessManager;
  #settlement: ProcessManager;
  #running = false;

  /**
   * @param opts - The gateway options.
   * @throws {Error} If neither or both of `client`/`clientProvider`, or of
   *         `queueUrl`/`queueUrlProvider`, are provided.
   */
  constructor(opts: SqsGatewayOptions) {
    const processManager =
      opts.processManager ??
      new ProcessManager({ loggerProvider: opts.loggerProvider });

    super({ ...opts, processManager });

    this.#polling = new ProcessManager({
      loggerProvider: opts.loggerProvider,
      processManager,
    });
    this.#settlement = new ProcessManager({
      loggerProvider: opts.loggerProvider,
      processManager,
    });

    const maxNumberOfMessages =
      opts.maxNumberOfMessages ?? DEFAULT_MAX_NUMBER_OF_MESSAGES;

    this.#provider = new SqsMessageProvider({
      ...opts,
      maxNumberOfMessages,
      processManager: this.#polling,
    });

    this.#processor = new SqsEventProcessor(opts);
    this.#source = new ConvertingMessageProvider(
      this.#provider,
      this.#processor,
      (error, message) => this.emit('message:error', error, message),
      opts.errorBackoffMs ?? DEFAULT_ERROR_BACKOFF_MS,
    );

    const settler = opts.settler ?? new SqsDeleteSettler(opts);

    this.#settle = getComponent(settler, 'add', { name: 'settler' });

    const handle = getEventHandlerComponent(opts.handler);

    this.#gateway = new ProviderGateway({
      loggerProvider: opts.loggerProvider,
      provider: this.#source,
      handler: async (event: Event) => {
        const result = await handle(event);
        this.#results.set(event, result);

        return result;
      },
      concurrency: opts.concurrency ?? maxNumberOfMessages,
      frequency: opts.frequency ?? DEFAULT_FREQUENCY_MS,
      queueOptions: { maxSize: maxNumberOfMessages, ...opts.queueOptions },
    });

    this.#polling.add(this.#source);
    this.#polling.add(this.#gateway);
    this.#settlement.add(this.#pending);

    if (isStartable(settler) || isStoppable(settler)) {
      this.#settlement.add(settler);
    }

    this.#forwardEvents(settler);
  }

  /**
   * Starts the settler, the message provider and the polling. Emits
   * `gateway:started` and `service:started`.
   *
   * @throws {Error} If a component fails to start, after emitting
   *         `service:startError`.
   */
  async start(): Promise<void> {
    if (this.#running) {
      return;
    }

    try {
      await this.#settlement.start();
      await this.#polling.start();
    } catch (err) {
      this.emit(SERVICE_START_ERROR, toError(err));
      throw err;
    }

    this.#running = true;
    this.emit(SERVICE_STARTED);
  }

  /**
   * Stops polling, aborts the in-flight long poll, finishes the events already
   * received, waits for pending settlements and then stops the settler. Emits
   * `gateway:stopped` and `service:stopped`.
   *
   * @throws {Error} If the gateway or the settler fails to stop, after
   *         emitting `service:stopError`.
   */
  async stop(): Promise<void> {
    if (!this.#running) {
      return;
    }

    this.#running = false;

    const failures: unknown[] = [];

    for (const lifecycle of [this.#polling, this.#settlement]) {
      try {
        await lifecycle.stop();
      } catch (err) {
        failures.push(err);
      }
    }

    if (failures.length > 0) {
      this.emit(SERVICE_STOP_ERROR, toError(failures[0]));
      throw failures[0];
    }

    this.emit(SERVICE_STOPPED);
  }

  #forwardEvents(settler: unknown) {
    this.#provider.on('message:received', message =>
      this.emit('message:received', message),
    );
    this.#provider.on('message:error', error =>
      this.emit('message:error', error),
    );
    this.#gateway.on('gateway:started', () => this.emit('gateway:started'));
    this.#gateway.on('gateway:stopped', () => this.emit('gateway:stopped'));
    this.#gateway.on(EVENT_RECEIVED, event => this.emit(EVENT_RECEIVED, event));
    this.#gateway.on(EVENT_PROCESSED, event => this.#onProcessed(event));
    this.#gateway.on(EVENT_ERROR, (error, event) =>
      this.#onError(error, event),
    );

    if (isA<EventEmittingService<SqsSettlerEvents>>(settler, 'on')) {
      settler.on(MESSAGE_DELETED, message =>
        this.emit(MESSAGE_DELETED, message),
      );
      settler.on(MESSAGE_DELETE_ERROR, (error, message) =>
        this.emit(MESSAGE_DELETE_ERROR, error, message),
      );
    }
  }

  #onProcessed(event: Event) {
    const result = this.#results.get(event);
    const message = this.#processor.getMessage(event);

    this.#results.delete(event);
    this.emit(EVENT_PROCESSED, event, result);

    if (!message) {
      return;
    }

    this.emit('message:processed', message, event, result);

    this.#settleMessage(message);
  }

  async #settleMessage(message: Message): Promise<void> {
    await this.#pending.track(this.#addToSettler(message));
  }

  async #addToSettler(message: Message): Promise<void> {
    try {
      await this.#settle(message);
    } catch (err) {
      this.logger().error('failed to settle message', {
        error: err,
        messageId: message.MessageId,
      });
    }
  }

  #onError(error: Error, event?: Event) {
    this.emit(EVENT_ERROR, error, event);

    if (event) {
      this.emit('message:error', error, this.#processor.getMessage(event));
    }
  }
}
