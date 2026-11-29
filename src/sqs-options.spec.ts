import { SQSClient } from '@aws-sdk/client-sqs';
import { expect } from 'chai';

import { getClientProvider, getQueueUrlProvider } from './sqs-options.js';

const QUEUE_URL = 'http://localhost:9324/000000000000/test-queue';

describe('sqs-options', function () {
  describe('getClientProvider', function () {
    let client: SQSClient;

    beforeEach(function () {
      client = new SQSClient({ region: 'elasticmq' });
    });

    afterEach(function () {
      client.destroy();
    });

    it('should resolve the client option', async function () {
      expect(await getClientProvider({ client })()).to.equal(client);
    });

    it('should resolve a clientProvider function', async function () {
      expect(
        await getClientProvider({ clientProvider: () => client })(),
      ).to.equal(client);
    });

    it('should resolve a clientProvider object', async function () {
      const clientProvider = { get: async () => client };

      expect(await getClientProvider({ clientProvider })()).to.equal(client);
    });

    it('should throw if neither is provided', function () {
      expect(() => getClientProvider({})).to.throw(
        'Either client or clientProvider must be provided',
      );
    });

    it('should throw if both are provided', function () {
      expect(() =>
        getClientProvider({ client, clientProvider: () => client }),
      ).to.throw('Only one of client or clientProvider may be provided');
    });
  });

  describe('getQueueUrlProvider', function () {
    it('should resolve the queueUrl option', async function () {
      expect(await getQueueUrlProvider({ queueUrl: QUEUE_URL })()).to.equal(
        QUEUE_URL,
      );
    });

    it('should resolve a queueUrlProvider function', async function () {
      expect(
        await getQueueUrlProvider({ queueUrlProvider: () => QUEUE_URL })(),
      ).to.equal(QUEUE_URL);
    });

    it('should resolve a queueUrlProvider object', async function () {
      const queueUrlProvider = { get: async () => QUEUE_URL };

      expect(await getQueueUrlProvider({ queueUrlProvider })()).to.equal(
        QUEUE_URL,
      );
    });

    it('should throw if neither is provided', function () {
      expect(() => getQueueUrlProvider({})).to.throw(
        'Either queueUrl or queueUrlProvider must be provided',
      );
    });

    it('should throw if both are provided', function () {
      expect(() =>
        getQueueUrlProvider({
          queueUrl: QUEUE_URL,
          queueUrlProvider: () => QUEUE_URL,
        }),
      ).to.throw('Only one of queueUrl or queueUrlProvider may be provided');
    });
  });
});
