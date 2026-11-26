export interface BackpressureWritableStream<T> {
  readonly destroyed: boolean;
  readonly writableEnded: boolean;
  write(chunk: T): boolean;
  once(event: string, listener: (...args: unknown[]) => void): this;
  removeListener(event: string, listener: (...args: unknown[]) => void): this;
}

function waitForDrainOrClose<T>(stream: BackpressureWritableStream<T>): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    const cleanup = () => {
      stream.removeListener('drain', onDrain);
      stream.removeListener('close', onClosed);
      stream.removeListener('finish', onClosed);
      stream.removeListener('error', onClosed);
    };
    const onDrain = () => {
      cleanup();
      resolve(!stream.destroyed && !stream.writableEnded);
    };
    const onClosed = () => {
      cleanup();
      resolve(false);
    };

    stream.once('drain', onDrain);
    stream.once('close', onClosed);
    stream.once('finish', onClosed);
    stream.once('error', onClosed);
  });
}

/**
 * Writes a single message to a gRPC writable/duplex stream while respecting backpressure
 * and abort signals. Returns `false` if the stream closed or was aborted.
 */
export async function writeWithBackpressure<T>(
  stream: BackpressureWritableStream<T>,
  chunk: T,
  signal?: AbortSignal,
): Promise<boolean> {
  if (signal?.aborted || stream.destroyed || stream.writableEnded) {
    return false;
  }

  const canContinue = stream.write(chunk);
  if (canContinue) {
    return true;
  }

  return waitForDrainOrClose(stream);
}
