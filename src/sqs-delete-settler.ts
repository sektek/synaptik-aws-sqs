import { DeleteMessageCommand, Message, SQSClient } from '@aws-sdk/client-sqs';
import { AbstractEventComponent } from '@sektek/synaptik';
import { ProviderFn } from '@sektek/utility-belt';

import {
  MESSAGE_DELETED,
  MESSAGE_DELETE_ERROR,
  SqsQueueComponentOptions,
  SqsSettler,
} from './types/index.js';
import { getClientProvider, getQueueUrlProvider } from './sqs-options.js';

/**
 * Options for {@link SqsDeleteSettler}. Exactly one of `client` and
 * `clientProvider`, and exactly one of `queueUrl` and `queueUrlProvider`, must
 * be provided.
 */
export type SqsDeleteSettlerOptions = SqsQueueComponentOptions;

/**
 * Settles a message by deleting it from the queue immediately.
 *
 * Emits `message:deleted` once a message is deleted, and
 * `message:deleteError` when the deletion fails.
 */
export class SqsDeleteSettler
  extends AbstractEventComponent
  implements SqsSettler
{
  #clientProvider: ProviderFn<SQSClient>;
  #queueUrlProvider: ProviderFn<string>;

  /**
   * @param opts - The settler options.
   * @throws {Error} If neither or both of `client` and `clientProvider`, or of
   *   `queueUrl` and `queueUrlProvider`, are provided.
   */
  constructor(opts: SqsDeleteSettlerOptions) {
    super(opts);
    this.#clientProvider = getClientProvider(opts);
    this.#queueUrlProvider = getQueueUrlProvider(opts);
  }

  /**
   * Deletes the message from the queue using its receipt handle.
   *
   * @param message - The message to delete.
   * @returns A promise that resolves once the message is deleted.
   * @throws {Error} When the deletion fails, after emitting `message:deleteError`.
   */
  async add(message: Message): Promise<void> {
    try {
      const client = await this.#clientProvider();
      const queueUrl = await this.#queueUrlProvider();
      await client.send(
        new DeleteMessageCommand({
          QueueUrl: queueUrl,
          ReceiptHandle: message.ReceiptHandle,
        }),
      );
    } catch (error) {
      this.emit(MESSAGE_DELETE_ERROR, error, message);
      throw error;
    }

    this.emit(MESSAGE_DELETED, message);
  }
}
