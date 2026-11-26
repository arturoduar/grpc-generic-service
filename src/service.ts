import * as grpc from '@grpc/grpc-js';
import { jsonCodec, type GrpcCodec, type MethodCodecs } from './codec.js';

/**
 * Supported gRPC communication patterns.
 */
export type CallKind = 'unary' | 'serverStream' | 'clientStream' | 'bidiStream';

/**
 * Strongly typed specification for a single generic gRPC method.
 */
export interface GenericMethodSpec<
  Req,
  Res,
  Kind extends CallKind = CallKind,
> {
  readonly kind: Kind;
  readonly requestStream: boolean;
  readonly responseStream: boolean;
  readonly requestCodec: GrpcCodec<Req>;
  readonly responseCodec: GrpcCodec<Res>;
  /**
   * Optional custom RPC path override; defaults to `/${serviceName}/${methodName}`.
   */
  readonly path?: string;
}

export type AnyMethodSpec = GenericMethodSpec<any, any, CallKind>;

export type MethodSpecMap = Record<string, AnyMethodSpec>;

export interface MethodOptions<Req, Res> {
  codecs?: Partial<MethodCodecs<Req, Res>>;
  path?: string;
}

function createMethodSpec<Req, Res, Kind extends CallKind>(
  kind: Kind,
  requestStream: boolean,
  responseStream: boolean,
  options?: MethodOptions<Req, Res>,
): GenericMethodSpec<Req, Res, Kind> {
  return {
    kind,
    requestStream,
    responseStream,
    requestCodec: options?.codecs?.request ?? jsonCodec<Req>(),
    responseCodec: options?.codecs?.response ?? jsonCodec<Res>(),
    path: options?.path,
  };
}

/**
 * Defines a Unary RPC (1 request -> 1 response).
 */
export function unaryMethod<Req, Res>(
  options?: MethodOptions<Req, Res>,
): GenericMethodSpec<Req, Res, 'unary'> {
  return createMethodSpec('unary', false, false, options);
}

/**
 * Defines a Server-Streaming RPC (1 request -> N responses).
 */
export function serverStreamMethod<Req, Res>(
  options?: MethodOptions<Req, Res>,
): GenericMethodSpec<Req, Res, 'serverStream'> {
  return createMethodSpec('serverStream', false, true, options);
}

/**
 * Defines a Client-Streaming RPC (N requests -> 1 response).
 */
export function clientStreamMethod<Req, Res>(
  options?: MethodOptions<Req, Res>,
): GenericMethodSpec<Req, Res, 'clientStream'> {
  return createMethodSpec('clientStream', true, false, options);
}

/**
 * Defines a Bidirectional-Streaming RPC (N requests <-> N responses).
 */
export function bidiStreamMethod<Req, Res>(
  options?: MethodOptions<Req, Res>,
): GenericMethodSpec<Req, Res, 'bidiStream'> {
  return createMethodSpec('bidiStream', true, true, options);
}

/**
 * Combined service descriptor containing both type-safe method specs and
 * the native `@grpc/grpc-js` `ServiceDefinition`.
 */
export interface GenericServiceDefinition<TMethods extends MethodSpecMap> {
  readonly serviceName: string;
  readonly methods: TMethods;
  readonly grpcDefinition: grpc.ServiceDefinition;
}

/**
 * Builds a generic `@grpc/grpc-js` `ServiceDefinition` from a map of typed method specs.
 *
 * Example:
 * ```ts
 * const EchoService = defineService('demo.EchoService', {
 *   echo: unaryMethod<{ text: string }, { text: string }>(),
 *   stream: serverStreamMethod<{ count: number }, { index: number }>(),
 * });
 * ```
 */
export function defineService<TMethods extends MethodSpecMap>(
  serviceName: string,
  methods: TMethods,
): GenericServiceDefinition<TMethods> {
  const grpcDefinition: Record<string, grpc.MethodDefinition<unknown, unknown>> = {};

  for (const [methodName, spec] of Object.entries(methods)) {
    const rpcPath = spec.path ?? `/${serviceName}/${methodName}`;
    grpcDefinition[methodName] = {
      path: rpcPath,
      requestStream: spec.requestStream,
      responseStream: spec.responseStream,
      requestSerialize: (value: unknown) => spec.requestCodec.serialize(value),
      requestDeserialize: (bytes: Buffer) => spec.requestCodec.deserialize(bytes),
      responseSerialize: (value: unknown) => spec.responseCodec.serialize(value),
      responseDeserialize: (bytes: Buffer) => spec.responseCodec.deserialize(bytes),
      originalName: methodName,
    };
  }

  return {
    serviceName,
    methods,
    grpcDefinition,
  };
}
