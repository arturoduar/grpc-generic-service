import * as grpc from '@grpc/grpc-js';
import { type GrpcCodec, type MethodCodecs } from './codec.js';
/**
 * Supported gRPC communication patterns.
 */
export type CallKind = 'unary' | 'serverStream' | 'clientStream' | 'bidiStream';
/**
 * Strongly typed specification for a single generic gRPC method.
 */
export interface GenericMethodSpec<Req, Res, Kind extends CallKind = CallKind> {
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
/**
 * Defines a Unary RPC (1 request -> 1 response).
 */
export declare function unaryMethod<Req, Res>(options?: MethodOptions<Req, Res>): GenericMethodSpec<Req, Res, 'unary'>;
/**
 * Defines a Server-Streaming RPC (1 request -> N responses).
 */
export declare function serverStreamMethod<Req, Res>(options?: MethodOptions<Req, Res>): GenericMethodSpec<Req, Res, 'serverStream'>;
/**
 * Defines a Client-Streaming RPC (N requests -> 1 response).
 */
export declare function clientStreamMethod<Req, Res>(options?: MethodOptions<Req, Res>): GenericMethodSpec<Req, Res, 'clientStream'>;
/**
 * Defines a Bidirectional-Streaming RPC (N requests <-> N responses).
 */
export declare function bidiStreamMethod<Req, Res>(options?: MethodOptions<Req, Res>): GenericMethodSpec<Req, Res, 'bidiStream'>;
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
export declare function defineService<TMethods extends MethodSpecMap>(serviceName: string, methods: TMethods): GenericServiceDefinition<TMethods>;
//# sourceMappingURL=service.d.ts.map