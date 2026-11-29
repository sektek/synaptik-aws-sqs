import { ListQueuesCommand, SQSClient } from '@aws-sdk/client-sqs';
import {
  ProcessManager,
  SERVICE_STOPPED,
  SERVICE_STOP_ERROR,
} from '@sektek/utility-belt';
import { expect, use } from 'chai';
import chaiAsPromised from 'chai-as-promised';

import { SqsClientProvider } from './sqs-client-provider.js';

use(chaiAsPromised);

const CLIENT_CONFIG = {
  endpoint: process.env.SQS_ENDPOINT ?? 'http://localhost:9324',
  region: 'elasticmq',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
};

describe('SqsClientProvider', function () {
  let processManager: ProcessManager;
  let destroyed: SQSClient[];

  const trackDestroy = (client: SQSClient) => {
    const destroy = client.destroy.bind(client);

    client.destroy = () => {
      destroyed.push(client);
      destroy();
    };

    return client;
  };

  beforeEach(function () {
    processManager = new ProcessManager({});
    destroyed = [];
  });

  describe('constructor', function () {
    it('should throw if neither client nor clientConfig is provided', function () {
      expect(() => new SqsClientProvider({ processManager })).to.throw(
        'Either client or clientConfig must be provided',
      );
    });

    it('should throw if both are provided', function () {
      const client = new SQSClient(CLIENT_CONFIG);

      expect(
        () =>
          new SqsClientProvider({
            client,
            clientConfig: CLIENT_CONFIG,
            processManager,
          }),
      ).to.throw('Only one of client or clientConfig may be provided');

      client.destroy();
    });
  });

  describe('get', function () {
    it('should return the given client', async function () {
      const client = new SQSClient(CLIENT_CONFIG);
      const provider = new SqsClientProvider({ client, processManager });

      expect(await provider.get()).to.equal(client);

      client.destroy();
    });

    it('should create one client for many calls', async function () {
      const provider = new SqsClientProvider({
        clientConfig: CLIENT_CONFIG,
        processManager,
      });
      const [first, second, third] = await Promise.all([
        provider.get(),
        provider.get(),
        provider.get(),
      ]);

      expect(first).to.be.instanceOf(SQSClient);
      expect(second).to.equal(first);
      expect(third).to.equal(first);
      expect(await provider.get()).to.equal(first);

      await provider.stop();
    });

    it('should list queues on ElasticMQ with a configured client', async function () {
      const provider = new SqsClientProvider({
        clientConfig: CLIENT_CONFIG,
        processManager,
      });
      const client = await provider.get();
      const result = await client.send(new ListQueuesCommand({}));

      expect(result.$metadata.httpStatusCode).to.equal(200);

      await provider.stop();
    });
  });

  describe('stop', function () {
    it('should not destroy a given client', async function () {
      const client = trackDestroy(new SQSClient(CLIENT_CONFIG));
      const provider = new SqsClientProvider({ client, processManager });

      await provider.stop();

      expect(destroyed).to.be.empty;

      client.destroy();
    });

    it('should destroy a client it created', async function () {
      const provider = new SqsClientProvider({
        clientConfig: CLIENT_CONFIG,
        processManager,
      });
      const client = trackDestroy(await provider.get());

      await provider.stop();

      expect(destroyed).to.deep.equal([client]);
    });

    it('should reject get after stop', async function () {
      const provider = new SqsClientProvider({
        clientConfig: CLIENT_CONFIG,
        processManager,
      });

      await provider.stop();

      await expect(provider.get()).to.be.rejectedWith(
        'SqsClientProvider is stopped',
      );
    });

    it('should emit service:stopped', async function () {
      const provider = new SqsClientProvider({
        clientConfig: CLIENT_CONFIG,
        processManager,
      });
      let stopped = 0;

      provider.on(SERVICE_STOPPED, () => stopped++);
      await provider.stop();

      expect(stopped).to.equal(1);
    });

    it('should emit service:stopError and rethrow if destroy fails', async function () {
      const provider = new SqsClientProvider({
        clientConfig: CLIENT_CONFIG,
        processManager,
      });
      const client = await provider.get();
      const failure = new Error('destroy failed');
      const errors: unknown[] = [];

      client.destroy = () => {
        throw failure;
      };
      provider.on(SERVICE_STOP_ERROR, error => errors.push(error));

      await expect(provider.stop()).to.be.rejectedWith(failure);
      expect(errors).to.deep.equal([failure]);
    });
  });
});
