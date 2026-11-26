import { type GenericServiceImplementation } from '../index.js';
export interface EchoRequest {
    message: string;
}
export interface EchoReply {
    message: string;
    receivedAt: string;
    requestId?: string;
}
export interface CountdownRequest {
    from: number;
    delayMs?: number;
}
export interface CountdownTick {
    remaining: number;
}
export interface MetricSample {
    value: number;
}
export interface MetricSummary {
    count: number;
    sum: number;
    average: number;
}
export interface ChatFrame {
    sender: string;
    text: string;
}
/**
 * Generic gRPC service definition demonstrating all four RPC call types
 * without a `.proto` file.
 */
export declare const EchoService: import("../service.js").GenericServiceDefinition<{
    echo: import("../service.js").GenericMethodSpec<EchoRequest, EchoReply, "unary">;
    countdown: import("../service.js").GenericMethodSpec<CountdownRequest, CountdownTick, "serverStream">;
    summarizeMetrics: import("../service.js").GenericMethodSpec<MetricSample, MetricSummary, "clientStream">;
    chat: import("../service.js").GenericMethodSpec<ChatFrame, ChatFrame, "bidiStream">;
}>;
export declare const echoServiceHandlers: GenericServiceImplementation<typeof EchoService.methods>;
//# sourceMappingURL=echoService.d.ts.map