import * as grpc from '@grpc/grpc-js';
import { bidiStreamMethod, clientStreamMethod, defineService, GrpcStatusError, serverStreamMethod, unaryMethod, } from '../index.js';
/**
 * Generic gRPC service definition demonstrating all four RPC call types
 * without a `.proto` file.
 */
export const EchoService = defineService('demo.v1.EchoService', {
    echo: unaryMethod(),
    countdown: serverStreamMethod(),
    summarizeMetrics: clientStreamMethod(),
    chat: bidiStreamMethod(),
});
export const echoServiceHandlers = {
    async echo(request, ctx) {
        if (!request.message.trim()) {
            throw new GrpcStatusError(grpc.status.INVALID_ARGUMENT, 'message must not be empty');
        }
        const reqIdValues = ctx.metadata.get('x-request-id');
        const requestId = typeof reqIdValues[0] === 'string' ? reqIdValues[0] : undefined;
        const responseMetadata = new grpc.Metadata();
        responseMetadata.set('x-handled-by', 'generic-grpc-server');
        ctx.sendMetadata(responseMetadata);
        return {
            message: request.message,
            receivedAt: new Date().toISOString(),
            ...(requestId !== undefined ? { requestId } : {}),
        };
    },
    async *countdown(request, ctx) {
        if (request.from < 0) {
            throw new GrpcStatusError(grpc.status.INVALID_ARGUMENT, 'from must be non-negative');
        }
        const delayMs = request.delayMs ?? 0;
        for (let remaining = request.from; remaining >= 0; remaining--) {
            if (ctx.signal.aborted) {
                return;
            }
            yield { remaining };
            if (delayMs > 0 && remaining > 0) {
                await new Promise((resolve) => setTimeout(resolve, delayMs));
            }
        }
    },
    async summarizeMetrics(requests) {
        let count = 0;
        let sum = 0;
        for await (const sample of requests) {
            count += 1;
            sum += sample.value;
        }
        return {
            count,
            sum,
            average: count === 0 ? 0 : sum / count,
        };
    },
    async *chat(requests, ctx) {
        for await (const frame of requests) {
            if (ctx.signal.aborted) {
                return;
            }
            yield {
                sender: 'server',
                text: `[ack ${frame.sender}] ${frame.text}`,
            };
        }
    },
};
//# sourceMappingURL=echoService.js.map