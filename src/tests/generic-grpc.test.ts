import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import * as grpc from '@grpc/grpc-js';
import {
  createGenericClient,
  defineService,
  GenericDynamicClient,
  GenericGrpcServer,
  rawBufferCodec,
  unaryMethod,
  utf8Codec,
  type GenericServiceClient,
} from '../index.js';
import { EchoService, echoServiceHandlers } from '../examples/echoService.js';

const BinaryEchoService = defineService('demo.v1.BinaryEchoService', {
  upper: unaryMethod<string, string>({
    codecs: {
      request: utf8Codec(),
      response: utf8Codec(),
    },
  }),
  reverseBytes: unaryMethod<Buffer, Buffer>({
    codecs: {
      request: rawBufferCodec(),
      response: rawBufferCodec(),
    },
  }),
});

describe('Generic gRPC service calls', () => {
  let server: GenericGrpcServer;
  let address: string;
  let client: GenericServiceClient<typeof EchoService.methods>;
  let binaryClient: GenericServiceClient<typeof BinaryEchoService.methods>;
  let dynamicClient: GenericDynamicClient;

  before(async () => {
    server = new GenericGrpcServer();
    server.addService(EchoService, echoServiceHandlers);
    server.addService(BinaryEchoService, {
      upper: (text) => text.toUpperCase(),
      reverseBytes: (buf) => Buffer.from(buf).reverse(),
    });

    const port = await server.listen('127.0.0.1:0');
    address = `127.0.0.1:${port}`;
    client = createGenericClient(EchoService, address);
    binaryClient = createGenericClient(BinaryEchoService, address);
    dynamicClient = new GenericDynamicClient(address);
  });

  after(async () => {
    client.close();
    binaryClient.close();
    dynamicClient.close();
    await server.close();
  });

  it('handles unary calls with metadata', async () => {
    const metadata = new grpc.Metadata();
    metadata.set('x-request-id', 'trace-123');

    let serverHeader: grpc.MetadataValue | undefined;
    const reply = await client.echo(
      { message: 'hello' },
      {
        metadata,
        onMetadata: (md) => {
          serverHeader = md.get('x-handled-by')[0];
        },
      },
    );

    assert.equal(reply.message, 'hello');
    assert.equal(reply.requestId, 'trace-123');
    assert.equal(serverHeader, 'generic-grpc-server');
  });

  it('propagates GrpcStatusError codes on unary failure', async () => {
    await assert.rejects(
      () => client.echo({ message: '   ' }),
      (err: grpc.ServiceError) => {
        assert.equal(err.code, grpc.status.INVALID_ARGUMENT);
        assert.match(err.details, /must not be empty/);
        return true;
      },
    );
  });

  it('handles server-streaming calls', async () => {
    const values: number[] = [];
    for await (const tick of client.countdown({ from: 4 })) {
      values.push(tick.remaining);
    }
    assert.deepEqual(values, [4, 3, 2, 1, 0]);
  });

  it('supports early termination of server-streaming calls', async () => {
    const values: number[] = [];
    for await (const tick of client.countdown({ from: 100, delayMs: 5 })) {
      values.push(tick.remaining);
      if (values.length === 2) {
        break;
      }
    }
    assert.deepEqual(values, [100, 99]);
  });

  it('handles client-streaming calls', async () => {
    async function* samples() {
      yield { value: 5 };
      yield { value: 15 };
      yield { value: 25 };
    }

    const summary = await client.summarizeMetrics(samples());
    assert.deepEqual(summary, {
      count: 3,
      sum: 45,
      average: 15,
    });
  });

  it('handles bidirectional-streaming calls', async () => {
    async function* frames() {
      yield { sender: 'u1', text: 'first' };
      yield { sender: 'u1', text: 'second' };
    }

    const received: Array<{ sender: string; text: string }> = [];
    for await (const reply of client.chat(frames())) {
      received.push(reply);
    }

    assert.deepEqual(received, [
      { sender: 'server', text: '[ack u1] first' },
      { sender: 'server', text: '[ack u1] second' },
    ]);
  });

  it('supports schema-less calls via GenericDynamicClient', async () => {
    const unary = await dynamicClient.unary<
      { message: string },
      { message: string }
    >('/demo.v1.EchoService/echo', { message: 'dynamic' });
    assert.equal(unary.message, 'dynamic');

    const streamValues: number[] = [];
    for await (const tick of dynamicClient.serverStream<
      { from: number },
      { remaining: number }
    >('/demo.v1.EchoService/countdown', { from: 2 })) {
      streamValues.push(tick.remaining);
    }
    assert.deepEqual(streamValues, [2, 1, 0]);
  });

  it('supports custom codecs per method', async () => {
    const upper = await binaryClient.upper('generic grpc');
    assert.equal(upper, 'GENERIC GRPC');

    const reversed = await binaryClient.reverseBytes(Buffer.from([1, 2, 3, 4]));
    assert.deepEqual(reversed, Buffer.from([4, 3, 2, 1]));
  });
});
