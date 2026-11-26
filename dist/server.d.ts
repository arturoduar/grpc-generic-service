import * as grpc from '@grpc/grpc-js';
import type { GenericMethodSpec, GenericServiceDefinition, MethodSpecMap } from './service.js';
/**
 * Execution context passed to every generic gRPC server handler.
 */
export interface ServerCallContext {
    readonly metadata: grpc.Metadata;
    readonly signal: AbortSignal;
    getPeer(): string;
    sendMetadata(responseMetadata: grpc.Metadata): void;
}
export type UnaryHandler<Req, Res> = (request: Req, context: ServerCallContext) => Promise<Res> | Res;
export type ServerStreamHandler<Req, Res> = (request: Req, context: ServerCallContext) => AsyncIterable<Res>;
export type ClientStreamHandler<Req, Res> = (requests: AsyncIterable<Req>, context: ServerCallContext) => Promise<Res> | Res;
export type BidiStreamHandler<Req, Res> = (requests: AsyncIterable<Req>, context: ServerCallContext) => AsyncIterable<Res>;
/**
 * Infers the exact handler function signature for each method in a `GenericServiceDefinition`.
 */
export type GenericServiceImplementation<TMethods extends MethodSpecMap> = {
    [K in keyof TMethods]: TMethods[K] extends GenericMethodSpec<infer Req, infer Res, infer Kind> ? Kind extends 'unary' ? UnaryHandler<Req, Res> : Kind extends 'serverStream' ? ServerStreamHandler<Req, Res> : Kind extends 'clientStream' ? ClientStreamHandler<Req, Res> : Kind extends 'bidiStream' ? BidiStreamHandler<Req, Res> : never : never;
};
/**
 * Type-safe generic gRPC server wrapper around `@grpc/grpc-js` `Server`.
 */
export declare class GenericGrpcServer {
    readonly rawServer: grpc.Server;
    private boundPort;
    constructor(options?: grpc.ServerOptions);
    /**
     * Registers a generic service implementation backed by a `GenericServiceDefinition`.
     */
    addService<TMethods extends MethodSpecMap>(service: GenericServiceDefinition<TMethods>, handlers: GenericServiceImplementation<TMethods>): this;
    /**
     * Binds the server to `address` (default `127.0.0.1:0` for ephemeral port) and starts serving.
     */
    listen(address?: string, credentials?: grpc.ServerCredentials): Promise<number>;
    get port(): number | null;
    /**
     * Gracefully drains active RPCs and shuts down the server.
     */
    close(): Promise<void>;
    /**
     * Immediately terminates all active connections.
     */
    forceShutdown(): void;
    private wrapUnary;
    private wrapServerStream;
    private wrapClientStream;
    private wrapBidiStream;
}
//# sourceMappingURL=server.d.ts.map