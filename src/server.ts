import * as grpc from '@grpc/grpc-js';
import { toGrpcServerError } from './errors.js';
import type {
  GenericMethodSpec,
  GenericServiceDefinition,
  MethodSpecMap,
} from './service.js';
import { writeWithBackpressure } from './streams.js';

/**
 * Execution context passed to every generic gRPC server handler.
 */
export interface ServerCallContext {
  readonly metadata: grpc.Metadata;
  readonly signal: AbortSignal;
  getPeer(): string;
  sendMetadata(responseMetadata: grpc.Metadata): void;
}

export type UnaryHandler<Req, Res> = (
  request: Req,
  context: ServerCallContext,
) => Promise<Res> | Res;

export type ServerStreamHandler<Req, Res> = (
  request: Req,
  context: ServerCallContext,
) => AsyncIterable<Res>;

export type ClientStreamHandler<Req, Res> = (
  requests: AsyncIterable<Req>,
  context: ServerCallContext,
) => Promise<Res> | Res;

export type BidiStreamHandler<Req, Res> = (
  requests: AsyncIterable<Req>,
  context: ServerCallContext,
) => AsyncIterable<Res>;

/**
 * Infers the exact handler function signature for each method in a `GenericServiceDefinition`.
 */
export type GenericServiceImplementation<TMethods extends MethodSpecMap> = {
  [K in keyof TMethods]: TMethods[K] extends GenericMethodSpec<
    infer Req,
    infer Res,
    infer Kind
  >
    ? Kind extends 'unary'
      ? UnaryHandler<Req, Res>
      : Kind extends 'serverStream'
        ? ServerStreamHandler<Req, Res>
        : Kind extends 'clientStream'
          ? ClientStreamHandler<Req, Res>
          : Kind extends 'bidiStream'
            ? BidiStreamHandler<Req, Res>
            : never
    : never;
};

interface ServerCallSurface {
  readonly cancelled: boolean;
  readonly metadata: grpc.Metadata;
  getPeer(): string;
  sendMetadata(responseMetadata: grpc.Metadata): void;
  once(event: string, listener: (...args: unknown[]) => void): unknown;
}

function createCallContext(call: ServerCallSurface): ServerCallContext {
  const controller = new AbortController();
  const abort = () => {
    if (!controller.signal.aborted) {
      controller.abort();
    }
  };

  call.once('cancelled', abort);
  call.once('close', () => {
    if (call.cancelled) {
      abort();
    }
  });

  return {
    metadata: call.metadata,
    signal: controller.signal,
    getPeer: () => call.getPeer(),
    sendMetadata: (responseMetadata: grpc.Metadata) => {
      call.sendMetadata(responseMetadata);
    },
  };
}

/**
 * Type-safe generic gRPC server wrapper around `@grpc/grpc-js` `Server`.
 */
export class GenericGrpcServer {
  readonly rawServer: grpc.Server;
  private boundPort: number | null = null;

  constructor(options?: grpc.ServerOptions) {
    this.rawServer = new grpc.Server(options);
  }

  /**
   * Registers a generic service implementation backed by a `GenericServiceDefinition`.
   */
  addService<TMethods extends MethodSpecMap>(
    service: GenericServiceDefinition<TMethods>,
    handlers: GenericServiceImplementation<TMethods>,
  ): this {
    const implementation: grpc.UntypedServiceImplementation = {};

    for (const [methodName, spec] of Object.entries(service.methods)) {
      const handler = handlers[methodName as keyof TMethods];
      if (!handler) {
        throw new Error(
          `Missing handler for method "${methodName}" on service "${service.serviceName}".`,
        );
      }

      switch (spec.kind) {
        case 'unary':
          implementation[methodName] = this.wrapUnary(
            handler as UnaryHandler<unknown, unknown>,
          );
          break;
        case 'serverStream':
          implementation[methodName] = this.wrapServerStream(
            handler as ServerStreamHandler<unknown, unknown>,
          );
          break;
        case 'clientStream':
          implementation[methodName] = this.wrapClientStream(
            handler as ClientStreamHandler<unknown, unknown>,
          );
          break;
        case 'bidiStream':
          implementation[methodName] = this.wrapBidiStream(
            handler as BidiStreamHandler<unknown, unknown>,
          );
          break;
      }
    }

    this.rawServer.addService(service.grpcDefinition, implementation);
    return this;
  }

  /**
   * Binds the server to `address` (default `127.0.0.1:0` for ephemeral port) and starts serving.
   */
  async listen(
    address = '127.0.0.1:0',
    credentials: grpc.ServerCredentials = grpc.ServerCredentials.createInsecure(),
  ): Promise<number> {
    const port = await new Promise<number>((resolve, reject) => {
      this.rawServer.bindAsync(address, credentials, (err, boundPort) => {
        if (err) {
          reject(err);
          return;
        }
        resolve(boundPort);
      });
    });

    this.boundPort = port;
    return port;
  }

  get port(): number | null {
    return this.boundPort;
  }

  /**
   * Gracefully drains active RPCs and shuts down the server.
   */
  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.rawServer.tryShutdown((err) => {
        if (err) {
          reject(err);
          return;
        }
        resolve();
      });
    });
    this.boundPort = null;
  }

  /**
   * Immediately terminates all active connections.
   */
  forceShutdown(): void {
    this.rawServer.forceShutdown();
    this.boundPort = null;
  }

  private wrapUnary(
    handler: UnaryHandler<unknown, unknown>,
  ): grpc.handleUnaryCall<unknown, unknown> {
    return (call, callback) => {
      const ctx = createCallContext(call);
      Promise.resolve()
        .then(() => handler(call.request, ctx))
        .then(
          (response) => callback(null, response),
          (err) => callback(toGrpcServerError(err)),
        );
    };
  }

  private wrapServerStream(
    handler: ServerStreamHandler<unknown, unknown>,
  ): grpc.handleServerStreamingCall<unknown, unknown> {
    return (call) => {
      const ctx = createCallContext(call);
      void (async () => {
        try {
          for await (const chunk of handler(call.request, ctx)) {
            const wrote = await writeWithBackpressure(call, chunk, ctx.signal);
            if (!wrote) {
              return;
            }
          }
          if (!ctx.signal.aborted && !call.destroyed && !call.writableEnded) {
            call.end();
          }
        } catch (err) {
          if (!ctx.signal.aborted && !call.destroyed) {
            call.destroy(toGrpcServerError(err));
          }
        }
      })();
    };
  }

  private wrapClientStream(
    handler: ClientStreamHandler<unknown, unknown>,
  ): grpc.handleClientStreamingCall<unknown, unknown> {
    return (call, callback) => {
      const ctx = createCallContext(call);
      Promise.resolve()
        .then(() => handler(call, ctx))
        .then(
          (response) => callback(null, response),
          (err) => callback(toGrpcServerError(err)),
        );
    };
  }

  private wrapBidiStream(
    handler: BidiStreamHandler<unknown, unknown>,
  ): grpc.handleBidiStreamingCall<unknown, unknown> {
    return (call) => {
      const ctx = createCallContext(call);
      void (async () => {
        try {
          for await (const chunk of handler(call, ctx)) {
            const wrote = await writeWithBackpressure(call, chunk, ctx.signal);
            if (!wrote) {
              return;
            }
          }
          if (!ctx.signal.aborted && !call.destroyed && !call.writableEnded) {
            call.end();
          }
        } catch (err) {
          if (!ctx.signal.aborted && !call.destroyed) {
            call.destroy(toGrpcServerError(err));
          }
        }
      })();
    };
  }
}
