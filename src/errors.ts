import * as grpc from '@grpc/grpc-js';

/**
 * Application-level gRPC error carrying a standard gRPC status code and optional metadata.
 */
export class GrpcStatusError extends Error {
  readonly code: grpc.status;
  readonly metadata?: grpc.Metadata;

  constructor(code: grpc.status, message: string, metadata?: grpc.Metadata) {
    super(message);
    this.name = 'GrpcStatusError';
    this.code = code;
    this.metadata = metadata;
  }
}

/**
 * Converts any thrown value into a `grpc.ServiceError` compatible with both
 * unary callbacks and stream `destroy(err)`.
 */
export function toGrpcServerError(error: unknown): grpc.ServiceError {
  if (error instanceof GrpcStatusError) {
    return Object.assign(new Error(error.message), {
      name: 'ServiceError',
      code: error.code,
      details: error.message,
      metadata: error.metadata ?? new grpc.Metadata(),
    });
  }

  if (isGrpcLikeError(error)) {
    const details = error.details ?? error.message ?? 'gRPC error';
    return Object.assign(error instanceof Error ? error : new Error(details), {
      code: error.code,
      details,
      metadata: error.metadata ?? new grpc.Metadata(),
    });
  }

  const message = error instanceof Error ? error.message : String(error);
  return Object.assign(new Error(message), {
    name: 'ServiceError',
    code: grpc.status.INTERNAL,
    details: message,
    metadata: new grpc.Metadata(),
  });
}

interface GrpcLikeError {
  code: grpc.status;
  message?: string;
  details?: string;
  metadata?: grpc.Metadata;
}

function isGrpcLikeError(value: unknown): value is GrpcLikeError {
  return (
    typeof value === 'object' &&
    value !== null &&
    'code' in value &&
    typeof (value as { code: unknown }).code === 'number'
  );
}
