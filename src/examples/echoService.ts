import * as grpc from '@grpc/grpc-js';
import {
  bidiStreamMethod,
  clientStreamMethod,
  defineService,
  GrpcStatusError,
  serverStreamMethod,
  unaryMethod,
  type GenericServiceImplementation,
} from '../index.js';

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
export const EchoService = defineService('demo.v1.EchoService', {
  echo: unaryMethod<EchoRequest, EchoReply>(),
  countdown: serverStreamMethod<CountdownRequest, CountdownTick>(),
  summarizeMetrics: clientStreamMethod<MetricSample, MetricSummary>(),
  chat: bidiStreamMethod<ChatFrame, ChatFrame>(),
});

export const echoServiceHandlers: GenericServiceImplementation<
  typeof EchoService.methods
> = {
  async echo(request, ctx) {
    if (!request.message.trim()) {
      throw new GrpcStatusError(
        grpc.status.INVALID_ARGUMENT,
        'message must not be empty',
      );
    }

    const reqIdValues = ctx.metadata.get('x-request-id');
    const requestId =
      typeof reqIdValues[0] === 'string' ? reqIdValues[0] : undefined;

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
      throw new GrpcStatusError(
        grpc.status.INVALID_ARGUMENT,
        'from must be non-negative',
      );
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
