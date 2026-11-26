import * as grpc from '@grpc/grpc-js';
import { jsonCodec, type GrpcCodec, type MethodCodecs } from './codec.js';
import type {
  GenericMethodSpec,
  GenericServiceDefinition,
  MethodSpecMap,
} from './service.js';
import { writeWithBackpressure } from './streams.js';

/**
 * Per-call options for generic dynamic and schema-bound gRPC requests.
 */
export interface CallRequestOptions<Req = unknown, Res = unknown> {
  metadata?: grpc.Metadata;
  callOptions?: grpc.CallOptions;
  signal?: AbortSignal;
  codecs?: Partial<MethodCodecs<Req, Res>>;
  onMetadata?: (metadata: grpc.Metadata) => void;
  onStatus?: (status: grpc.StatusObject) => void;
}

export type TypedCallOptions = Omit<CallRequestOptions, 'codecs'>;

type ClientCallHandle =
  | grpc.ClientUnaryCall
  | grpc.ClientReadableStream<unknown>
  | grpc.ClientWritableStream<unknown>
  | grpc.ClientDuplexStream<unknown, unknown>;

function attachCallLifecycle(
  call: ClientCallHandle,
  options?: Pick<CallRequestOptions, 'signal' | 'onMetadata' | 'onStatus'>,
): () => void {
  if (options?.onMetadata) {
    call.once('metadata', options.onMetadata);
  }
  if (options?.onStatus) {
    call.once('status', options.onStatus);
  }

  const signal = options?.signal;
  if (!signal) {
    return () => {};
  }

  const onAbort = () => {
    call.cancel();
  };

  if (signal.aborted) {
    call.cancel();
    return () => {};
  }

  signal.addEventListener('abort', onAbort, { once: true });
  return () => {
    signal.removeEventListener('abort', onAbort);
  };
}

function resolveCallArgs<Req, Res>(options?: CallRequestOptions<Req, Res>): {
  reqCodec: GrpcCodec<Req>;
  resCodec: GrpcCodec<Res>;
  metadata: grpc.Metadata;
  callOptions: grpc.CallOptions;
} {
  return {
    reqCodec: options?.codecs?.request ?? jsonCodec<Req>(),
    resCodec: options?.codecs?.response ?? jsonCodec<Res>(),
    metadata: options?.metadata ?? new grpc.Metadata(),
    callOptions: options?.callOptions ?? {},
  };
}

async function pumpRequestsToStream<Req>(
  stream: grpc.ClientWritableStream<Req> | grpc.ClientDuplexStream<Req, unknown>,
  requests: AsyncIterable<Req> | Iterable<Req>,
  signal?: AbortSignal,
): Promise<void> {
  try {
    for await (const req of requests) {
      const wrote = await writeWithBackpressure(stream, req, signal);
      if (!wrote) {
        return;
      }
    }
    if (!signal?.aborted && !stream.destroyed && !stream.writableEnded) {
      stream.end();
    }
  } catch (err) {
    stream.cancel();
    throw err;
  }
}

/**
 * Generic, schema-less gRPC client supporting all four gRPC call patterns
 * against any gRPC method path.
 */
export class GenericDynamicClient {
  readonly rawClient: grpc.Client;

  constructor(
    address: string,
    credentials: grpc.ChannelCredentials = grpc.credentials.createInsecure(),
    options?: grpc.ClientOptions,
  ) {
    this.rawClient = new grpc.Client(address, credentials, options);
  }

  /**
   * Executes a unary gRPC call (1 request -> 1 response).
   */
  unary<Req, Res>(
    path: string,
    request: Req,
    options?: CallRequestOptions<Req, Res>,
  ): Promise<Res> {
    if (options?.signal?.aborted) {
      return Promise.reject(
        new DOMException('The operation was aborted.', 'AbortError'),
      );
    }

    const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);

    return new Promise<Res>((resolve, reject) => {
      let cleanup = () => {};
      const call = this.rawClient.makeUnaryRequest<Req, Res>(
        path,
        (value) => reqCodec.serialize(value),
        (bytes) => resCodec.deserialize(bytes),
        request,
        metadata,
        callOptions,
        (error, response) => {
          cleanup();
          if (error) {
            reject(error);
            return;
          }
          resolve(response as Res);
        },
      );
      cleanup = attachCallLifecycle(call, options);
    });
  }

  /**
   * Executes a server-streaming gRPC call (1 request -> N responses).
   */
  async *serverStream<Req, Res>(
    path: string,
    request: Req,
    options?: CallRequestOptions<Req, Res>,
  ): AsyncIterable<Res> {
    if (options?.signal?.aborted) {
      throw new DOMException('The operation was aborted.', 'AbortError');
    }

    const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);

    const call = this.rawClient.makeServerStreamRequest<Req, Res>(
      path,
      (value) => reqCodec.serialize(value),
      (bytes) => resCodec.deserialize(bytes),
      request,
      metadata,
      callOptions,
    );

    const cleanup = attachCallLifecycle(call, options);
    let completed = false;

    try {
      for await (const chunk of call) {
        yield chunk as Res;
      }
      completed = true;
    } finally {
      cleanup();
      if (!completed && !call.destroyed) {
        call.cancel();
      }
    }
  }

  /**
   * Executes a client-streaming gRPC call (N requests -> 1 response).
   */
  clientStream<Req, Res>(
    path: string,
    requests: AsyncIterable<Req> | Iterable<Req>,
    options?: CallRequestOptions<Req, Res>,
  ): Promise<Res> {
    if (options?.signal?.aborted) {
      return Promise.reject(
        new DOMException('The operation was aborted.', 'AbortError'),
      );
    }

    const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);

    return new Promise<Res>((resolve, reject) => {
      let settled = false;
      let cleanup = () => {};

      const call = this.rawClient.makeClientStreamRequest<Req, Res>(
        path,
        (value) => reqCodec.serialize(value),
        (bytes) => resCodec.deserialize(bytes),
        metadata,
        callOptions,
        (error, response) => {
          cleanup();
          if (settled) {
            return;
          }
          settled = true;
          if (error) {
            reject(error);
            return;
          }
          resolve(response as Res);
        },
      );

      cleanup = attachCallLifecycle(call, options);

      void pumpRequestsToStream(call, requests, options?.signal).catch((err) => {
        cleanup();
        if (!settled) {
          settled = true;
          reject(err);
        }
      });
    });
  }

  /**
   * Executes a bidirectional-streaming gRPC call (N requests <-> N responses).
   */
  async *bidiStream<Req, Res>(
    path: string,
    requests: AsyncIterable<Req> | Iterable<Req>,
    options?: CallRequestOptions<Req, Res>,
  ): AsyncIterable<Res> {
    if (options?.signal?.aborted) {
      throw new DOMException('The operation was aborted.', 'AbortError');
    }

    const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);

    const call = this.rawClient.makeBidiStreamRequest<Req, Res>(
      path,
      (value) => reqCodec.serialize(value),
      (bytes) => resCodec.deserialize(bytes),
      metadata,
      callOptions,
    );

    const cleanup = attachCallLifecycle(call, options);
    let completed = false;
    let pumpError: unknown = null;

    const pumpPromise = pumpRequestsToStream(call, requests, options?.signal).catch(
      (err) => {
        pumpError = err;
      },
    );

    try {
      for await (const chunk of call) {
        yield chunk as Res;
      }
      await pumpPromise;
      if (pumpError !== null) {
        throw pumpError;
      }
      completed = true;
    } finally {
      cleanup();
      if (!completed && !call.destroyed) {
        call.cancel();
      }
      await pumpPromise;
    }
  }

  /**
   * Closes the underlying gRPC channel.
   */
  close(): void {
    this.rawClient.close();
  }
}

/**
 * Maps a `GenericServiceDefinition` into a strictly-typed client interface.
 */
export type GenericServiceClient<TMethods extends MethodSpecMap> = {
  [K in keyof TMethods]: TMethods[K] extends GenericMethodSpec<
    infer Req,
    infer Res,
    infer Kind
  >
    ? Kind extends 'unary'
      ? (request: Req, options?: TypedCallOptions) => Promise<Res>
      : Kind extends 'serverStream'
        ? (request: Req, options?: TypedCallOptions) => AsyncIterable<Res>
        : Kind extends 'clientStream'
          ? (
              requests: AsyncIterable<Req> | Iterable<Req>,
              options?: TypedCallOptions,
            ) => Promise<Res>
          : Kind extends 'bidiStream'
            ? (
                requests: AsyncIterable<Req> | Iterable<Req>,
                options?: TypedCallOptions,
              ) => AsyncIterable<Res>
            : never
    : never;
} & {
  readonly rawClient: grpc.Client;
  close(): void;
};

/**
 * Creates a strongly-typed gRPC client bound to a `GenericServiceDefinition`.
 */
export function createGenericClient<TMethods extends MethodSpecMap>(
  service: GenericServiceDefinition<TMethods>,
  address: string,
  credentials: grpc.ChannelCredentials = grpc.credentials.createInsecure(),
  clientOptions?: grpc.ClientOptions,
): GenericServiceClient<TMethods> {
  const dynamicClient = new GenericDynamicClient(
    address,
    credentials,
    clientOptions,
  );

  const clientMethods: Record<string, unknown> = {
    rawClient: dynamicClient.rawClient,
    close: () => dynamicClient.close(),
  };

  for (const [methodName, spec] of Object.entries(service.methods)) {
    const rpcPath = spec.path ?? `/${service.serviceName}/${methodName}`;
    const codecs = {
      request: spec.requestCodec,
      response: spec.responseCodec,
    };

    switch (spec.kind) {
      case 'unary':
        clientMethods[methodName] = (
          request: unknown,
          options?: TypedCallOptions,
        ) =>
          dynamicClient.unary(rpcPath, request, {
            ...options,
            codecs,
          });
        break;

      case 'serverStream':
        clientMethods[methodName] = (
          request: unknown,
          options?: TypedCallOptions,
        ) =>
          dynamicClient.serverStream(rpcPath, request, {
            ...options,
            codecs,
          });
        break;

      case 'clientStream':
        clientMethods[methodName] = (
          requests: AsyncIterable<unknown> | Iterable<unknown>,
          options?: TypedCallOptions,
        ) =>
          dynamicClient.clientStream(rpcPath, requests, {
            ...options,
            codecs,
          });
        break;

      case 'bidiStream':
        clientMethods[methodName] = (
          requests: AsyncIterable<unknown> | Iterable<unknown>,
          options?: TypedCallOptions,
        ) =>
          dynamicClient.bidiStream(rpcPath, requests, {
            ...options,
            codecs,
          });
        break;
    }
  }

  return clientMethods as GenericServiceClient<TMethods>;
}
