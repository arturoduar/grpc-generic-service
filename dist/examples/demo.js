import * as grpc from '@grpc/grpc-js';
import { createGenericClient, GenericDynamicClient, GenericGrpcServer, } from '../index.js';
import { EchoService, echoServiceHandlers } from './echoService.js';
async function main() {
    const server = new GenericGrpcServer();
    server.addService(EchoService, echoServiceHandlers);
    const port = await server.listen('127.0.0.1:0');
    const address = `127.0.0.1:${port}`;
    console.log(`Generic gRPC server listening on ${address}`);
    const client = createGenericClient(EchoService, address);
    const dynamicClient = new GenericDynamicClient(address);
    try {
        // 1. Unary RPC (schema-bound client)
        const metadata = new grpc.Metadata();
        metadata.set('x-request-id', 'req-42');
        const unaryRes = await client.echo({ message: 'Hello generic gRPC!' }, { metadata });
        console.log('Unary result:', unaryRes);
        // 2. Server-Streaming RPC
        const ticks = [];
        for await (const tick of client.countdown({ from: 3, delayMs: 10 })) {
            ticks.push(tick.remaining);
        }
        console.log('Server stream ticks:', ticks);
        // 3. Client-Streaming RPC
        async function* generateSamples() {
            for (const value of [10, 20, 30, 40]) {
                yield { value };
            }
        }
        const summary = await client.summarizeMetrics(generateSamples());
        console.log('Client stream summary:', summary);
        // 4. Bidirectional-Streaming RPC
        async function* generateChat() {
            yield { sender: 'alice', text: 'ping' };
            yield { sender: 'alice', text: 'pong' };
        }
        const replies = [];
        for await (const frame of client.chat(generateChat())) {
            replies.push(`${frame.sender}: ${frame.text}`);
        }
        console.log('Bidi stream replies:', replies);
        // 5. Completely dynamic call by path (no service definition required)
        const dynamicRes = await dynamicClient.unary('/demo.v1.EchoService/echo', { message: 'Called dynamically!' });
        console.log('Dynamic unary result:', dynamicRes);
    }
    finally {
        client.close();
        dynamicClient.close();
        await server.close();
    }
}
void main();
//# sourceMappingURL=demo.js.map