import { jsonCodec } from './codec.js';
function createMethodSpec(kind, requestStream, responseStream, options) {
    return {
        kind,
        requestStream,
        responseStream,
        requestCodec: options?.codecs?.request ?? jsonCodec(),
        responseCodec: options?.codecs?.response ?? jsonCodec(),
        path: options?.path,
    };
}
/**
 * Defines a Unary RPC (1 request -> 1 response).
 */
export function unaryMethod(options) {
    return createMethodSpec('unary', false, false, options);
}
/**
 * Defines a Server-Streaming RPC (1 request -> N responses).
 */
export function serverStreamMethod(options) {
    return createMethodSpec('serverStream', false, true, options);
}
/**
 * Defines a Client-Streaming RPC (N requests -> 1 response).
 */
export function clientStreamMethod(options) {
    return createMethodSpec('clientStream', true, false, options);
}
/**
 * Defines a Bidirectional-Streaming RPC (N requests <-> N responses).
 */
export function bidiStreamMethod(options) {
    return createMethodSpec('bidiStream', true, true, options);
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
export function defineService(serviceName, methods) {
    const grpcDefinition = {};
    for (const [methodName, spec] of Object.entries(methods)) {
        const rpcPath = spec.path ?? `/${serviceName}/${methodName}`;
        grpcDefinition[methodName] = {
            path: rpcPath,
            requestStream: spec.requestStream,
            responseStream: spec.responseStream,
            requestSerialize: (value) => spec.requestCodec.serialize(value),
            requestDeserialize: (bytes) => spec.requestCodec.deserialize(bytes),
            responseSerialize: (value) => spec.responseCodec.serialize(value),
            responseDeserialize: (bytes) => spec.responseCodec.deserialize(bytes),
            originalName: methodName,
        };
    }
    return {
        serviceName,
        methods,
        grpcDefinition,
    };
}
//# sourceMappingURL=service.js.map