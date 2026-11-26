export interface BackpressureWritableStream<T> {
    readonly destroyed: boolean;
    readonly writableEnded: boolean;
    write(chunk: T): boolean;
    once(event: string, listener: (...args: unknown[]) => void): this;
    removeListener(event: string, listener: (...args: unknown[]) => void): this;
}
/**
 * Writes a single message to a gRPC writable/duplex stream while respecting backpressure
 * and abort signals. Returns `false` if the stream closed or was aborted.
 */
export declare function writeWithBackpressure<T>(stream: BackpressureWritableStream<T>, chunk: T, signal?: AbortSignal): Promise<boolean>;
//# sourceMappingURL=streams.d.ts.map