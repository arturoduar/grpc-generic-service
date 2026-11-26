import * as grpc from '@grpc/grpc-js';
import { jsonCodec } from './codec.js';
import { writeWithBackpressure } from './streams.js';
function attachCallLifecycle(call, options) {
    if (options?.onMetadata) {
        call.once('metadata', options.onMetadata);
    }
    if (options?.onStatus) {
        call.once('status', options.onStatus);
    }
    const signal = options?.signal;
    if (!signal) {
        return () => { };
    }
    const onAbort = () => {
        call.cancel();
    };
    if (signal.aborted) {
        call.cancel();
        return () => { };
    }
    signal.addEventListener('abort', onAbort, { once: true });
    return () => {
        signal.removeEventListener('abort', onAbort);
    };
}
function resolveCallArgs(options) {
    return {
        reqCodec: options?.codecs?.request ?? jsonCodec(),
        resCodec: options?.codecs?.response ?? jsonCodec(),
        metadata: options?.metadata ?? new grpc.Metadata(),
        callOptions: options?.callOptions ?? {},
    };
}
async function pumpRequestsToStream(stream, requests, signal) {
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
    }
    catch (err) {
        stream.cancel();
        throw err;
    }
}
/**
 * Generic, schema-less gRPC client supporting all four gRPC call patterns
 * against any gRPC method path.
 */
export class GenericDynamicClient {
    rawClient;
    constructor(address, credentials = grpc.credentials.createInsecure(), options) {
        this.rawClient = new grpc.Client(address, credentials, options);
    }
    /**
     * Executes a unary gRPC call (1 request -> 1 response).
     */
    unary(path, request, options) {
        if (options?.signal?.aborted) {
            return Promise.reject(new DOMException('The operation was aborted.', 'AbortError'));
        }
        const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);
        return new Promise((resolve, reject) => {
            let cleanup = () => { };
            const call = this.rawClient.makeUnaryRequest(path, (value) => reqCodec.serialize(value), (bytes) => resCodec.deserialize(bytes), request, metadata, callOptions, (error, response) => {
                cleanup();
                if (error) {
                    reject(error);
                    return;
                }
                resolve(response);
            });
            cleanup = attachCallLifecycle(call, options);
        });
    }
    /**
     * Executes a server-streaming gRPC call (1 request -> N responses).
     */
    async *serverStream(path, request, options) {
        if (options?.signal?.aborted) {
            throw new DOMException('The operation was aborted.', 'AbortError');
        }
        const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);
        const call = this.rawClient.makeServerStreamRequest(path, (value) => reqCodec.serialize(value), (bytes) => resCodec.deserialize(bytes), request, metadata, callOptions);
        const cleanup = attachCallLifecycle(call, options);
        let completed = false;
        try {
            for await (const chunk of call) {
                yield chunk;
            }
            completed = true;
        }
        finally {
            cleanup();
            if (!completed && !call.destroyed) {
                call.cancel();
            }
        }
    }
    /**
     * Executes a client-streaming gRPC call (N requests -> 1 response).
     */
    clientStream(path, requests, options) {
        if (options?.signal?.aborted) {
            return Promise.reject(new DOMException('The operation was aborted.', 'AbortError'));
        }
        const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);
        return new Promise((resolve, reject) => {
            let settled = false;
            let cleanup = () => { };
            const call = this.rawClient.makeClientStreamRequest(path, (value) => reqCodec.serialize(value), (bytes) => resCodec.deserialize(bytes), metadata, callOptions, (error, response) => {
                cleanup();
                if (settled) {
                    return;
                }
                settled = true;
                if (error) {
                    reject(error);
                    return;
                }
                resolve(response);
            });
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
    async *bidiStream(path, requests, options) {
        if (options?.signal?.aborted) {
            throw new DOMException('The operation was aborted.', 'AbortError');
        }
        const { reqCodec, resCodec, metadata, callOptions } = resolveCallArgs(options);
        const call = this.rawClient.makeBidiStreamRequest(path, (value) => reqCodec.serialize(value), (bytes) => resCodec.deserialize(bytes), metadata, callOptions);
        const cleanup = attachCallLifecycle(call, options);
        let completed = false;
        let pumpError = null;
        const pumpPromise = pumpRequestsToStream(call, requests, options?.signal).catch((err) => {
            pumpError = err;
        });
        try {
            for await (const chunk of call) {
                yield chunk;
            }
            await pumpPromise;
            if (pumpError !== null) {
                throw pumpError;
            }
            completed = true;
        }
        finally {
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
    close() {
        this.rawClient.close();
    }
}
/**
 * Creates a strongly-typed gRPC client bound to a `GenericServiceDefinition`.
 */
export function createGenericClient(service, address, credentials = grpc.credentials.createInsecure(), clientOptions) {
    const dynamicClient = new GenericDynamicClient(address, credentials, clientOptions);
    const clientMethods = {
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
                clientMethods[methodName] = (request, options) => dynamicClient.unary(rpcPath, request, {
                    ...options,
                    codecs,
                });
                break;
            case 'serverStream':
                clientMethods[methodName] = (request, options) => dynamicClient.serverStream(rpcPath, request, {
                    ...options,
                    codecs,
                });
                break;
            case 'clientStream':
                clientMethods[methodName] = (requests, options) => dynamicClient.clientStream(rpcPath, requests, {
                    ...options,
                    codecs,
                });
                break;
            case 'bidiStream':
                clientMethods[methodName] = (requests, options) => dynamicClient.bidiStream(rpcPath, requests, {
                    ...options,
                    codecs,
                });
                break;
        }
    }
    return clientMethods;
}
//# sourceMappingURL=client.js.map