import * as grpc from '@grpc/grpc-js';
/**
 * Application-level gRPC error carrying a standard gRPC status code and optional metadata.
 */
export declare class GrpcStatusError extends Error {
    readonly code: grpc.status;
    readonly metadata?: grpc.Metadata;
    constructor(code: grpc.status, message: string, metadata?: grpc.Metadata);
}
/**
 * Converts any thrown value into a `grpc.ServiceError` compatible with both
 * unary callbacks and stream `destroy(err)`.
 */
export declare function toGrpcServerError(error: unknown): grpc.ServiceError;
//# sourceMappingURL=errors.d.ts.map