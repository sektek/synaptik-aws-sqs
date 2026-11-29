import {
  AbstractEventComponent,
  EventComponentOptions,
} from '@sektek/synaptik';
import {
  SQSClient,
  SendMessageCommand,
  SendMessageCommandInput,
} from '@aws-sdk/client-sqs';

import {
  SqsComponentOptions,
  SqsTransport,
  SqsTransportEvents,
} from './types/index.js';
import { getClientProvider } from './sqs-options.js';

/**
 * Options for {@link SqsSendTransport}. Exactly one of `client` and
 * `clientProvider` is required. The queue URL arrives on each request, so there
 * is no queue option.
 */
export type SqsSendTransportOptions =
  EventComponentOptions<SqsTransportEvents> & SqsComponentOptions;

/**
 * Sends each message immediately with `SendMessage` and waits for the AWS
 * response.
 *
 * Emits `message:sent` with the SDK result once AWS confirms the message, and
 * `message:error` when the send fails. It never emits `message:queued`.
 */
export class SqsSendTransport
  extends AbstractEventComponent<SqsTransportEvents>
  implements SqsTransport
{
  #clientProvider: () => SQSClient | PromiseLike<SQSClient>;

  /**
   * @param opts - The transport options.
   * @throws {Error} If neither or both of `client` and `clientProvider` are set.
   */
  constructor(opts: SqsSendTransportOptions) {
    super(opts);
    this.#clientProvider = getClientProvider(opts);
  }

  /**
   * Sends the message and waits for AWS to confirm it.
   *
   * @param request - The message to send.
   * @returns A promise that resolves once AWS has confirmed the message.
   * @throws {Error} When the send fails, after emitting `message:error`.
   */
  async send(request: SendMessageCommandInput): Promise<void> {
    try {
      const client = await this.#clientProvider();
      const result = await client.send(new SendMessageCommand(request));

      this.emit('message:sent', request, result);
    } catch (error) {
      this.emit('message:error', error, request);

      throw error;
    }
  }
}
