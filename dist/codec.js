/**
 * Default JSON-over-UTF8 codec suitable for schema-less or TypeScript-first gRPC services.
 */
export function jsonCodec() {
    return {
        serialize(value) {
            const encoded = JSON.stringify(value ?? null);
            return Buffer.from(encoded, 'utf8');
        },
        deserialize(bytes) {
            const raw = bytes.toString('utf8');
            return JSON.parse(raw);
        },
    };
}
/**
 * Pass-through codec for raw binary Buffer payloads (e.g. custom protobuf or opaque bytes).
 */
export function rawBufferCodec() {
    return {
        serialize(value) {
            return Buffer.isBuffer(value) ? value : Buffer.from(value);
        },
        deserialize(bytes) {
            return bytes;
        },
    };
}
/**
 * Plain UTF-8 string codec.
 */
export function utf8Codec() {
    return {
        serialize(value) {
            return Buffer.from(value, 'utf8');
        },
        deserialize(bytes) {
            return bytes.toString('utf8');
        },
    };
}
//# sourceMappingURL=codec.js.map