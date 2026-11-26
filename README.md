# grpc-generic-service


-- Not tested ...

A Node.js + TypeScript project for defining and invoking **generic, strongly-typed gRPC services** over `@grpc/grpc-js` across all four gRPC call patterns—without requiring `.proto` code generation.

## Features

- **Declarative generic service definitions** (`defineService`, `unaryMethod`, `serverStreamMethod`, `clientStreamMethod`, `bidiStreamMethod`) generating native `@grpc/grpc-js` `ServiceDefinition` objects.
- **Pluggable codecs** (`jsonCodec`, `utf8Codec`, `rawBufferCodec`, or custom `GrpcCodec<T>` implementations such as protobuf/msgpack).
- **Type-safe server wrapper** (`GenericGrpcServer`) using `Promise` and `AsyncIterable` handlers with `AbortSignal` cancellation, metadata helpers, backpressure handling, and `GrpcStatusError` propagation.
- **Two client APIs**:
  - `createGenericClient(service, address)` — infers exact request/response/stream signatures directly from your service definition.
  - `GenericDynamicClient` — calls arbitrary gRPC method paths dynamically (`unary`, `serverStream`, `clientStream`, `bidiStream`).

## Project Layout

```text
src/
  codec.ts                  # GrpcCodec<T> interface & built-in JSON / UTF-8 / Buffer codecs
  errors.ts                 # GrpcStatusError and server error conversion
  service.ts                # Generic service & method definition builders
  streams.ts                # Shared backpressure-aware stream write helper
  server.ts                 # GenericGrpcServer wrapper
  client.ts                 # GenericDynamicClient & createGenericClient proxy
  index.ts                  # Public exports
  examples/
    echoService.ts          # Example service covering all 4 gRPC call patterns
    demo.ts                 # End-to-end runnable demo
  tests/
    generic-grpc.test.ts    # Integration tests using node:test
```

## Quick Start

```bash
npm install
npm run typecheck
npm run build
npm test
```

Run the interactive demo directly with `tsx`:

```bash
npm run dev
```

## Defining and Calling a Generic Service

```ts
import {
  defineService,
  unaryMethod,
  serverStreamMethod,
  GenericGrpcServer,
  createGenericClient,
} from './src/index.js';

const MathService = defineService('math.v1.MathService', {
  add: unaryMethod<{ a: number; b: number }, { sum: number }>(),
  range: serverStreamMethod<{ count: number }, { value: number }>(),
});

const server = new GenericGrpcServer();
server.addService(MathService, {
  add: async ({ a, b }) => ({ sum: a + b }),
  async *range({ count }) {
    for (let i = 0; i < count; i++) {
      yield { value: i };
    }
  },
});

const port = await server.listen('127.0.0.1:0');
const client = createGenericClient(MathService, `127.0.0.1:${port}`);

const { sum } = await client.add({ a: 2, b: 3 });
for await (const item of client.range({ count: 3 })) {
  console.log(item.value);
}

client.close();
await server.close();
```
