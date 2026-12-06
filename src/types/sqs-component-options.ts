import { EventComponentOptions } from '@sektek/synaptik';
import { ProviderComponent } from '@sektek/utility-belt';
import { SQSClient } from '@aws-sdk/client-sqs';

/**
 * Options shared by the components that talk to SQS. Exactly one of `client`
 * and `clientProvider` is required; passing `client` is the same as passing
 * `clientProvider: () => client`.
 */
export type SqsComponentOptions = EventComponentOptions & {
  /** The AWS client to use. Mutually exclusive with `clientProvider`. */
  client?: SQSClient;
  /** Resolves the AWS client to use. Mutually exclusive with `client`. */
  clientProvider?: ProviderComponent<SQSClient>;
};

/**
 * The queue URL options. Exactly one of `queueUrl` and `queueUrlProvider` is
 * required; passing `queueUrl` is the same as passing
 * `queueUrlProvider: () => queueUrl`.
 *
 * @template A - The argument the queue URL provider receives.
 */
export type SqsQueueUrlOptions<A = void> = {
  /** The queue URL (not the ARN). Mutually exclusive with `queueUrlProvider`. */
  queueUrl?: string;
  /** Resolves the queue URL (not the ARN). Mutually exclusive with `queueUrl`. */
  queueUrlProvider?: ProviderComponent<string, A>;
};

/**
 * Options for the components that work on a single queue.
 */
export type SqsQueueComponentOptions = SqsComponentOptions & SqsQueueUrlOptions;
