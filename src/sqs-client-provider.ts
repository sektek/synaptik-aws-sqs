import {
  AbstractService,
  Provider,
  SERVICE_STOPPED,
  SERVICE_STOP_ERROR,
  ServiceOptions,
} from '@sektek/utility-belt';
import { SQSClient, SQSClientConfig } from '@aws-sdk/client-sqs';

/**
 * Options for {@link SqsClientProvider}. Exactly one of `client` and
 * `clientConfig` is required.
 */
export type SqsClientProviderOptions = ServiceOptions & {
  /** An existing client. The provider never destroys it. */
  client?: SQSClient;
  /** Configuration to create the client from. The provider owns that client. */
  clientConfig?: SQSClientConfig;
};

/**
 * Provides a single `SQSClient`, either one it was given or one it creates
 * lazily from an explicit configuration. Nothing is read from the environment
 * beyond what the AWS SDK does for the configuration it is handed.
 *
 * On `stop()` the provider destroys a client it created, never one it was
 * given, and `get()` rejects afterwards.
 */
export class SqsClientProvider
  extends AbstractService
  implements Provider<SQSClient>
{
  #client: SQSClient | undefined;
  #clientConfig: SQSClientConfig | undefined;
  #owned: boolean;
  #running = true;

  /**
   * @param opts - The provider options.
   * @throws {Error} If neither or both of `client` and `clientConfig` are set.
   */
  constructor(opts: SqsClientProviderOptions) {
    super(opts);

    if (opts.client && opts.clientConfig) {
      throw new Error('Only one of client or clientConfig may be provided');
    }

    if (!opts.client && !opts.clientConfig) {
      throw new Error('Either client or clientConfig must be provided');
    }

    this.#client = opts.client;
    this.#clientConfig = opts.clientConfig;
    this.#owned = !opts.client;
  }

  /**
   * Returns the client, creating it on the first call if it was configured.
   *
   * @returns The same client on every call.
   * @throws {Error} If the provider has been stopped.
   */
  async get(): Promise<SQSClient> {
    if (!this.#running) {
      throw new Error('SqsClientProvider is stopped');
    }

    this.#client ??= new SQSClient(this.#clientConfig!);

    return this.#client;
  }

  /**
   * Stops the provider, destroying the client only if the provider created it.
   */
  async stop(): Promise<void> {
    this.#running = false;

    try {
      if (this.#owned) {
        this.#client?.destroy();
      }

      this.#client = undefined;
      this.emit(SERVICE_STOPPED);
    } catch (error) {
      this.emit(SERVICE_STOP_ERROR, error);

      throw error;
    }
  }
}
