import {
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  SQSClient,
  SendMessageCommand,
  SetQueueAttributesCommand,
} from '@aws-sdk/client-sqs';
import { ProcessManager, sleep } from '@sektek/utility-belt';
import { expect, use } from 'chai';
import { Event } from '@sektek/synaptik';
import chaiAsPromised from 'chai-as-promised';

import { SqsGateway, SqsGatewayOptions } from './sqs-gateway.js';
import { ElasticMqQueues } from '../test/elasticmq-queues.js';
import { SqsBatchDeleteSettler } from './sqs-batch-delete-settler.js';

use(chaiAsPromised);

const waitFor = async (condition: () => boolean, timeoutMs = 5000) => {
  const deadline = Date.now() + timeoutMs;

  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('Timed out waiting for condition');
    }

    await sleep(2);
  }
};

const eventFor = (id: string): Event => ({ id, type: 'test', data: { id } });

describe('SqsGateway', function () {
  let queues: ElasticMqQueues;
  let queueUrl: string;
  let processManager: ProcessManager;
  let gateways: SqsGateway[];
  let log: string[];
  let handled: Event[];

  const newGateway = (opts: Partial<SqsGatewayOptions> = {}) => {
    const gateway = new SqsGateway({
      client: queues.client,
      queueUrl,
      waitTimeSeconds: 1,
      errorBackoffMs: 10,
      queueOptions: { sleepDuration: 2, sleepDurationAdd: 2 },
      processManager,
      handler: (event: Event) => {
        log.push('handler');
        handled.push(event);
      },
      ...opts,
    });

    for (const name of [
      'message:received',
      'event:received',
      'event:processed',
      'event:error',
      'message:processed',
      'message:error',
      'message:deleted',
      'message:deleteError',
    ] as const) {
      gateway.on(name, () => log.push(name));
    }

    gateways.push(gateway);

    return gateway;
  };

  const send = async (body: string) => {
    await queues.client.send(
      new SendMessageCommand({ QueueUrl: queueUrl, MessageBody: body }),
    );
  };

  const sendEvent = (id: string) => send(JSON.stringify(eventFor(id)));

  const counts = async () => {
    const { Attributes = {} } = await queues.client.send(
      new GetQueueAttributesCommand({
        QueueUrl: queueUrl,
        AttributeNames: [
          'ApproximateNumberOfMessages',
          'ApproximateNumberOfMessagesNotVisible',
        ],
      }),
    );

    return {
      visible: Number(Attributes.ApproximateNumberOfMessages),
      inFlight: Number(Attributes.ApproximateNumberOfMessagesNotVisible),
    };
  };

  beforeEach(async function () {
    queues = new ElasticMqQueues();
    queueUrl = await queues.createQueue();
    processManager = new ProcessManager({});
    gateways = [];
    log = [];
    handled = [];
  });

  afterEach(async function () {
    await Promise.allSettled(gateways.map(gateway => gateway.stop()));
    await processManager.stop();
    await queues.close();
  });

  describe('successful message', function () {
    it('should emit the events once each, in order, and delete the message', async function () {
      const gateway = newGateway();
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => log.includes('message:deleted'));
      await sleep(30);

      expect(log).to.deep.equal([
        'message:received',
        'event:received',
        'handler',
        'event:processed',
        'message:processed',
        'message:deleted',
      ]);
      expect(handled).to.deep.equal([eventFor('a')]);
      expect(await counts()).to.deep.equal({ visible: 0, inFlight: 0 });
    });

    it('should still delete the message when a processed listener throws', async function () {
      const gateway = newGateway();
      gateway.on('message:processed', () => {
        throw new Error('listener failed');
      });
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => log.includes('message:deleted'));
      await sleep(30);

      expect(log).to.not.include('event:error');
      expect(log).to.not.include('message:error');
      expect(await counts()).to.deep.equal({ visible: 0, inFlight: 0 });
    });

    it('should pass the message, event and result to message:processed', async function () {
      const gateway = newGateway({ handler: () => 'result' });
      const seen: unknown[][] = [];
      gateway.on('message:processed', (...args) => seen.push(args));
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => seen.length === 1);

      const [message, event, result] = seen[0];

      expect(message).to.have.property('Body', JSON.stringify(eventFor('a')));
      expect(event).to.deep.equal(eventFor('a'));
      expect(result).to.equal('result');
    });

    it('should settle only after message:processed', async function () {
      const gateway = newGateway({
        settler: () => {
          log.push('settle');
        },
      });
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => log.includes('settle'));

      expect(log.slice(-2)).to.deep.equal(['message:processed', 'settle']);
    });

    it('should handle more messages than one batch', async function () {
      const gateway = newGateway({ maxNumberOfMessages: 2, concurrency: 2 });
      await gateway.start();

      for (let i = 0; i < 5; i++) {
        await sendEvent(`e${i}`);
      }

      await waitFor(
        () => log.filter(l => l === 'message:deleted').length === 5,
      );

      expect(handled.map(e => e.id).sort()).to.deep.equal([
        'e0',
        'e1',
        'e2',
        'e3',
        'e4',
      ]);
    });
  });

  describe('event type', function () {
    it('should hand the handler the events its deserializer produced', async function () {
      type OrderEvent = Event & { type: 'order' };
      const orders: OrderEvent[] = [];
      const gateway = new SqsGateway<OrderEvent>({
        client: queues.client,
        queueUrl,
        waitTimeSeconds: 1,
        processManager,
        deserializer: body => ({ ...JSON.parse(body), type: 'order' }),
        handler: (event: OrderEvent) => {
          orders.push(event);
        },
      });
      gateways.push(gateway);
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => orders.length === 1);

      expect(orders[0].type).to.equal('order');
    });
  });

  describe('conversion failure', function () {
    it('should emit message:error and still handle the rest of the batch', async function () {
      const gateway = newGateway();
      const errors: Array<{ error: Error; body?: string }> = [];
      gateway.on('message:error', (error, message) =>
        errors.push({ error, body: message?.Body }),
      );

      await send(JSON.stringify(eventFor('a')));
      await send('not json');
      await send(JSON.stringify(eventFor('b')));
      await gateway.start();
      await waitFor(
        () => log.filter(l => l === 'message:deleted').length === 2,
      );
      await sleep(30);

      expect(handled.map(e => e.id).sort()).to.deep.equal(['a', 'b']);
      expect(errors).to.have.length(1);
      expect(errors[0].body).to.equal('not json');
      expect(errors[0].error.message).to.include('Failed to deserialize');
      expect(log.filter(l => l === 'event:error')).to.have.length(0);
      expect(await counts()).to.deep.equal({ visible: 0, inFlight: 1 });
    });
  });

  describe('handler failure', function () {
    it('should emit event:error then message:error, not delete, and redeliver', async function () {
      await queues.client.send(
        new SetQueueAttributesCommand({
          QueueUrl: queueUrl,
          Attributes: { VisibilityTimeout: '1' },
        }),
      );

      let attempts = 0;
      const gateway = newGateway({
        handler: (event: Event) => {
          log.push('handler');
          attempts++;

          if (attempts === 1) {
            throw new Error('boom');
          }

          handled.push(event);
        },
      });
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => log.includes('message:error'));
      await sleep(30);

      expect(log).to.deep.equal([
        'message:received',
        'event:received',
        'handler',
        'event:error',
        'message:error',
      ]);

      await waitFor(() => log.includes('message:deleted'), 4000);

      expect(handled).to.deep.equal([eventFor('a')]);
      expect(log.slice(5)).to.deep.equal([
        'message:received',
        'event:received',
        'handler',
        'event:processed',
        'message:processed',
        'message:deleted',
      ]);
    });
  });

  describe('deletion failure', function () {
    it('should be reported by the settler without changing the outcome', async function () {
      const failing = new Proxy(queues.client, {
        get: (target, prop) =>
          prop === 'send'
            ? (command: unknown, options?: unknown) =>
                command instanceof DeleteMessageCommand
                  ? Promise.reject(new Error('delete failed'))
                  : (target.send as (c: unknown, o?: unknown) => unknown)(
                      command,
                      options,
                    )
            : Reflect.get(target, prop),
      }) as SQSClient;
      const gateway = newGateway({ client: failing });
      const deleteErrors: unknown[] = [];
      gateway.on('message:deleteError', error => deleteErrors.push(error));
      await gateway.start();
      await sendEvent('a');
      await sendEvent('b');
      await waitFor(() => deleteErrors.length === 2);

      expect(handled.map(e => e.id).sort()).to.deep.equal(['a', 'b']);
      expect(log.filter(l => l === 'message:processed')).to.have.length(2);
      expect(log.filter(l => l === 'message:error')).to.have.length(0);
      expect(log.filter(l => l === 'event:error')).to.have.length(0);
      expect(log.filter(l => l === 'message:deleteError')).to.have.length(2);
    });
  });

  describe('fetch failure', function () {
    it('should emit message:error once, without a message, then event:error', async function () {
      const gateway = newGateway({
        queueUrl: `${queueUrl}-missing`,
        errorBackoffMs: 5000,
      });
      const errors: unknown[][] = [];
      gateway.on('message:error', (...args) => errors.push(args));
      await gateway.start();
      await waitFor(() => errors.length > 0);
      await sleep(100);

      expect(errors).to.have.length(1);
      expect(errors[0][1]).to.be.undefined;
      expect(log).to.deep.equal(['message:error', 'event:error']);

      const started = Date.now();
      await gateway.stop();

      expect(Date.now() - started).to.be.lessThan(1000);
    });
  });

  describe('stop', function () {
    it('should finish in-flight messages and flush pending deletes', async function () {
      const settler = new SqsBatchDeleteSettler({
        client: queues.client,
        queueUrl,
        visibilityTimeoutSeconds: 60,
        flushIntervalMs: 60_000,
        processManager,
      });
      let release!: () => void;
      const released = new Promise<void>(resolve => (release = resolve));
      let entered = 0;
      const gateway = newGateway({
        settler,
        handler: async (event: Event) => {
          entered++;
          await released;
          handled.push(event);
        },
      });
      await gateway.start();

      for (const id of ['a', 'b', 'c']) {
        await sendEvent(id);
      }

      await waitFor(() => entered === 3);

      const stopping = gateway.stop();
      await sleep(20);

      expect(log).to.not.include('message:deleted');

      release();
      await stopping;

      expect(handled).to.have.length(3);
      expect(log.filter(l => l === 'message:processed')).to.have.length(3);
      expect(log.filter(l => l === 'message:deleted')).to.have.length(3);
      expect(await counts()).to.deep.equal({ visible: 0, inFlight: 0 });
    });

    it('should be started and stopped once by the ProcessManager', async function () {
      const gateway = newGateway();
      const lifecycle: string[] = [];

      for (const name of ['service:started', 'service:stopped'] as const) {
        gateway.on(name, () => lifecycle.push(name));
      }

      await processManager.start();
      await processManager.stop();

      expect(lifecycle).to.deep.equal(['service:started', 'service:stopped']);
    });

    it('should emit the lifecycle events and tolerate repeated calls', async function () {
      const gateway = newGateway();
      const lifecycle: string[] = [];

      for (const name of [
        'service:started',
        'service:stopped',
        'gateway:started',
        'gateway:stopped',
      ] as const) {
        gateway.on(name, () => lifecycle.push(name));
      }

      await gateway.start();
      await gateway.start();
      await gateway.stop();
      await gateway.stop();

      expect(lifecycle).to.deep.equal([
        'gateway:started',
        'service:started',
        'gateway:stopped',
        'service:stopped',
      ]);
    });
  });

  describe('options', function () {
    it('should accept a clientProvider', async function () {
      const gateway = newGateway({
        client: undefined,
        clientProvider: () => queues.client,
      });
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => log.includes('message:deleted'));

      expect(handled).to.deep.equal([eventFor('a')]);
    });

    it('should accept a queueUrlProvider', async function () {
      const gateway = newGateway({
        queueUrl: undefined,
        queueUrlProvider: () => queueUrl,
      });
      await gateway.start();
      await sendEvent('a');
      await waitFor(() => log.includes('message:deleted'));

      expect(handled).to.deep.equal([eventFor('a')]);
    });

    it('should reject neither or both of client and clientProvider', function () {
      expect(() => newGateway({ client: undefined })).to.throw(
        'Either client or clientProvider must be provided',
      );
      expect(() =>
        newGateway({ clientProvider: () => queues.client }),
      ).to.throw('Only one of client or clientProvider may be provided');
    });

    it('should reject neither or both of queueUrl and queueUrlProvider', function () {
      expect(() => newGateway({ queueUrl: undefined })).to.throw(
        'Either queueUrl or queueUrlProvider must be provided',
      );
      expect(() => newGateway({ queueUrlProvider: () => queueUrl })).to.throw(
        'Only one of queueUrl or queueUrlProvider may be provided',
      );
    });
  });
});
