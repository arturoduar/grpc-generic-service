/**
 * Generic binary codec used by gRPC MethodDefinition serializers and deserializers.
 */
export interface GrpcCodec<T> {
    serialize(value: T): Buffer;
    deserialize(bytes: Buffer): T;
}
/**
 * Pair of codecs for a single RPC method's request and response payloads.
 */
export interface MethodCodecs<Req, Res> {
    request: GrpcCodec<Req>;
    response: GrpcCodec<Res>;
}
/**
 * Default JSON-over-UTF8 codec suitable for schema-less or TypeScript-first gRPC services.
 */
export declare function jsonCodec<T>(): GrpcCodec<T>;
/**
 * Pass-through codec for raw binary Buffer payloads (e.g. custom protobuf or opaque bytes).
 */
export declare function rawBufferCodec(): GrpcCodec<Buffer>;
/**
 * Plain UTF-8 string codec.
 */
export declare function utf8Codec(): GrpcCodec<string>;
//# sourceMappingURL=codec.d.ts.map