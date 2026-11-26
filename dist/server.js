import * as grpc from '@grpc/grpc-js';
import { toGrpcServerError } from './errors.js';
import { writeWithBackpressure } from './streams.js';
function createCallContext(call) {
    const controller = new AbortController();
    const abort = () => {
        if (!controller.signal.aborted) {
            controller.abort();
        }
    };
    call.once('cancelled', abort);
    call.once('close', () => {
        if (call.cancelled) {
            abort();
        }
    });
    return {
        metadata: call.metadata,
        signal: controller.signal,
        getPeer: () => call.getPeer(),
        sendMetadata: (responseMetadata) => {
            call.sendMetadata(responseMetadata);
        },
    };
}
/**
 * Type-safe generic gRPC server wrapper around `@grpc/grpc-js` `Server`.
 */
export class GenericGrpcServer {
    rawServer;
    boundPort = null;
    constructor(options) {
        this.rawServer = new grpc.Server(options);
    }
    /**
     * Registers a generic service implementation backed by a `GenericServiceDefinition`.
     */
    addService(service, handlers) {
        const implementation = {};
        for (const [methodName, spec] of Object.entries(service.methods)) {
            const handler = handlers[methodName];
            if (!handler) {
                throw new Error(`Missing handler for method "${methodName}" on service "${service.serviceName}".`);
            }
            switch (spec.kind) {
                case 'unary':
                    implementation[methodName] = this.wrapUnary(handler);
                    break;
                case 'serverStream':
                    implementation[methodName] = this.wrapServerStream(handler);
                    break;
                case 'clientStream':
                    implementation[methodName] = this.wrapClientStream(handler);
                    break;
                case 'bidiStream':
                    implementation[methodName] = this.wrapBidiStream(handler);
                    break;
            }
        }
        this.rawServer.addService(service.grpcDefinition, implementation);
        return this;
    }
    /**
     * Binds the server to `address` (default `127.0.0.1:0` for ephemeral port) and starts serving.
     */
    async listen(address = '127.0.0.1:0', credentials = grpc.ServerCredentials.createInsecure()) {
        const port = await new Promise((resolve, reject) => {
            this.rawServer.bindAsync(address, credentials, (err, boundPort) => {
                if (err) {
                    reject(err);
                    return;
                }
                resolve(boundPort);
            });
        });
        this.boundPort = port;
        return port;
    }
    get port() {
        return this.boundPort;
    }
    /**
     * Gracefully drains active RPCs and shuts down the server.
     */
    async close() {
        await new Promise((resolve, reject) => {
            this.rawServer.tryShutdown((err) => {
                if (err) {
                    reject(err);
                    return;
                }
                resolve();
            });
        });
        this.boundPort = null;
    }
    /**
     * Immediately terminates all active connections.
     */
    forceShutdown() {
        this.rawServer.forceShutdown();
        this.boundPort = null;
    }
    wrapUnary(handler) {
        return (call, callback) => {
            const ctx = createCallContext(call);
            Promise.resolve()
                .then(() => handler(call.request, ctx))
                .then((response) => callback(null, response), (err) => callback(toGrpcServerError(err)));
        };
    }
    wrapServerStream(handler) {
        return (call) => {
            const ctx = createCallContext(call);
            void (async () => {
                try {
                    for await (const chunk of handler(call.request, ctx)) {
                        const wrote = await writeWithBackpressure(call, chunk, ctx.signal);
                        if (!wrote) {
                            return;
                        }
                    }
                    if (!ctx.signal.aborted && !call.destroyed && !call.writableEnded) {
                        call.end();
                    }
                }
                catch (err) {
                    if (!ctx.signal.aborted && !call.destroyed) {
                        call.destroy(toGrpcServerError(err));
                    }
                }
            })();
        };
    }
    wrapClientStream(handler) {
        return (call, callback) => {
            const ctx = createCallContext(call);
            Promise.resolve()
                .then(() => handler(call, ctx))
                .then((response) => callback(null, response), (err) => callback(toGrpcServerError(err)));
        };
    }
    wrapBidiStream(handler) {
        return (call) => {
            const ctx = createCallContext(call);
            void (async () => {
                try {
                    for await (const chunk of handler(call, ctx)) {
                        const wrote = await writeWithBackpressure(call, chunk, ctx.signal);
                        if (!wrote) {
                            return;
                        }
                    }
                    if (!ctx.signal.aborted && !call.destroyed && !call.writableEnded) {
                        call.end();
                    }
                }
                catch (err) {
                    if (!ctx.signal.aborted && !call.destroyed) {
                        call.destroy(toGrpcServerError(err));
                    }
                }
            })();
        };
    }
}
//# sourceMappingURL=server.js.map