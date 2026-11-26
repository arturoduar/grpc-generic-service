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
export function jsonCodec<T>(): GrpcCodec<T> {
  return {
    serialize(value: T): Buffer {
      const encoded = JSON.stringify(value ?? null);
      return Buffer.from(encoded, 'utf8');
    },
    deserialize(bytes: Buffer): T {
      const raw = bytes.toString('utf8');
      return JSON.parse(raw) as T;
    },
  };
}

/**
 * Pass-through codec for raw binary Buffer payloads (e.g. custom protobuf or opaque bytes).
 */
export function rawBufferCodec(): GrpcCodec<Buffer> {
  return {
    serialize(value: Buffer): Buffer {
      return Buffer.isBuffer(value) ? value : Buffer.from(value);
    },
    deserialize(bytes: Buffer): Buffer {
      return bytes;
    },
  };
}

/**
 * Plain UTF-8 string codec.
 */
export function utf8Codec(): GrpcCodec<string> {
  return {
    serialize(value: string): Buffer {
      return Buffer.from(value, 'utf8');
    },
    deserialize(bytes: Buffer): string {
      return bytes.toString('utf8');
    },
  };
}
