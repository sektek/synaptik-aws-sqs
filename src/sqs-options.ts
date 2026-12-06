import { ProviderFn, getComponent } from '@sektek/utility-belt';
import { SQSClient } from '@aws-sdk/client-sqs';

import { SqsComponentOptions, SqsQueueUrlOptions } from './types/index.js';

/**
 * Resolves the `client` or `clientProvider` option to a provider function.
 *
 * @param opts - The component options.
 * @returns A provider function for the AWS client.
 * @throws {Error} If neither or both of `client` and `clientProvider` are set.
 */
export const getClientProvider = (
  opts: SqsComponentOptions,
): ProviderFn<SQSClient> => {
  if (opts.client && opts.clientProvider) {
    throw new Error('Only one of client or clientProvider may be provided');
  }

  if (opts.client) {
    const client = opts.client;

    return () => client;
  }

  if (opts.clientProvider) {
    return getComponent(opts.clientProvider, 'get', {
      name: 'clientProvider',
    });
  }

  throw new Error('Either client or clientProvider must be provided');
};

/**
 * Resolves the `queueUrl` or `queueUrlProvider` option to a provider function.
 *
 * @template A - The argument the queue URL provider receives.
 * @param opts - The component options.
 * @returns A provider function for the queue URL.
 * @throws {Error} If neither or both of `queueUrl` and `queueUrlProvider` are set.
 */
export const getQueueUrlProvider = <A = void>(
  opts: SqsQueueUrlOptions<A>,
): ProviderFn<string, A> => {
  if (opts.queueUrl !== undefined && opts.queueUrlProvider) {
    throw new Error('Only one of queueUrl or queueUrlProvider may be provided');
  }

  if (opts.queueUrl !== undefined) {
    const queueUrl = opts.queueUrl;

    return () => queueUrl;
  }

  if (opts.queueUrlProvider) {
    return getComponent(opts.queueUrlProvider, 'get', {
      name: 'queueUrlProvider',
    });
  }

  throw new Error('Either queueUrl or queueUrlProvider must be provided');
};
