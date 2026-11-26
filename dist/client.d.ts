import * as grpc from '@grpc/grpc-js';
import { type MethodCodecs } from './codec.js';
import type { GenericMethodSpec, GenericServiceDefinition, MethodSpecMap } from './service.js';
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
/**
 * Generic, schema-less gRPC client supporting all four gRPC call patterns
 * against any gRPC method path.
 */
export declare class GenericDynamicClient {
    readonly rawClient: grpc.Client;
    constructor(address: string, credentials?: grpc.ChannelCredentials, options?: grpc.ClientOptions);
    /**
     * Executes a unary gRPC call (1 request -> 1 response).
     */
    unary<Req, Res>(path: string, request: Req, options?: CallRequestOptions<Req, Res>): Promise<Res>;
    /**
     * Executes a server-streaming gRPC call (1 request -> N responses).
     */
    serverStream<Req, Res>(path: string, request: Req, options?: CallRequestOptions<Req, Res>): AsyncIterable<Res>;
    /**
     * Executes a client-streaming gRPC call (N requests -> 1 response).
     */
    clientStream<Req, Res>(path: string, requests: AsyncIterable<Req> | Iterable<Req>, options?: CallRequestOptions<Req, Res>): Promise<Res>;
    /**
     * Executes a bidirectional-streaming gRPC call (N requests <-> N responses).
     */
    bidiStream<Req, Res>(path: string, requests: AsyncIterable<Req> | Iterable<Req>, options?: CallRequestOptions<Req, Res>): AsyncIterable<Res>;
    /**
     * Closes the underlying gRPC channel.
     */
    close(): void;
}
/**
 * Maps a `GenericServiceDefinition` into a strictly-typed client interface.
 */
export type GenericServiceClient<TMethods extends MethodSpecMap> = {
    [K in keyof TMethods]: TMethods[K] extends GenericMethodSpec<infer Req, infer Res, infer Kind> ? Kind extends 'unary' ? (request: Req, options?: TypedCallOptions) => Promise<Res> : Kind extends 'serverStream' ? (request: Req, options?: TypedCallOptions) => AsyncIterable<Res> : Kind extends 'clientStream' ? (requests: AsyncIterable<Req> | Iterable<Req>, options?: TypedCallOptions) => Promise<Res> : Kind extends 'bidiStream' ? (requests: AsyncIterable<Req> | Iterable<Req>, options?: TypedCallOptions) => AsyncIterable<Res> : never : never;
} & {
    readonly rawClient: grpc.Client;
    close(): void;
};
/**
 * Creates a strongly-typed gRPC client bound to a `GenericServiceDefinition`.
 */
export declare function createGenericClient<TMethods extends MethodSpecMap>(service: GenericServiceDefinition<TMethods>, address: string, credentials?: grpc.ChannelCredentials, clientOptions?: grpc.ClientOptions): GenericServiceClient<TMethods>;
//# sourceMappingURL=client.d.ts.map