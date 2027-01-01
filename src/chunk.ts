import { Env } from "..";
import { InternalError } from "./errors";
import { Chunk } from "./registry/r2";

// 5MiB
export const MINIMUM_CHUNK = 1024 * 1024 * 5;

// 5GiB
export const MAXIMUM_CHUNK = MINIMUM_CHUNK * 1024;

// 100MB
export const MAXIMUM_CHUNK_UPLOAD_SIZE = 1000 * 1000 * 100;

export const getHelperR2Path = (id: string): string => {
  return `${id}-helper`;
};

export async function getChunkBlob(env: Env, chunk: Chunk): Promise<Blob | null> {
  switch (chunk.type) {
    case "multi-part-chunk":
      // not necessary, this is a correct chunk always.
      return null;
    case "small-chunk":
    case "multi-part-chunk-no-same-size": {
      const res = await env.REGISTRY.get(chunk.r2Path);
      if (res === null) {
        throw new InternalError();
      }

      // I wish we could somehow return this as stream, but we can't as 'combine'
      // below wouldn't work
      const blob = await res.blob();
      return blob;
    }
  }
}

/**
 * limit creates a FixedLengthStream that manually reads and writes from streamInput to avoid piping.
 * We can't pipeTo because it's disallowed on TransformStream.
 *
 * This is just a hint for workerd, the passed reader is expected to be handled by the caller to make sure it's of the same size as limitBytes
 *
 */
export function limit(streamInput: ReadableStream, limitBytes: number): ReadableStream {
  if (streamInput instanceof FixedLengthStream) return streamInput;
  const stream = new FixedLengthStream(limitBytes, {});

  const w = stream.writable.getWriter();
  const copy = async () => {
    const r = streamInput.getReader();
    let written = 0;
    while (true) {
      const { done, value } = await r.read();
      if (done) break;
      await w.write(value);
      written += value.length;
      if (written >= limitBytes) break;
    }

    r.releaseLock();
    await w.close();
  };

  // Pass a failed read on to the consumer, which would otherwise wait forever for the remaining bytes.
  copy().catch((err: unknown) => w.abort(err).catch(() => {}));

  return stream.readable;
}

export async function* split(
  stream: ReadableStream,
  size: number,
  maxSize: number,
): AsyncGenerator<[ReadableStream, number]> {
  let leftOver: Uint8Array | undefined = undefined;
  while (size > maxSize) {
    size -= maxSize;
    // Unlike a TransformStream, this only accepts a write once the consumer reads, so nothing piles up in memory.
    const identity = new FixedLengthStream(maxSize);
    // The way we split is creating another stream that we write to that we know we will only write maxSize.
    // The leftovers will be written on the next write when we know they don't surpass maxSize.
    const writer = identity.writable.getWriter();
    const chunkTask = (async () => {
      const reader = stream.getReader();
      let writtenUntilNow = 0;
      // write the previous leftovers
      if (leftOver) {
        await writer.write(leftOver);
        writtenUntilNow += (leftOver as Uint8Array).length;
        leftOver = undefined;
      }

      // While we don't surpass maxSize or reader is not closed, keep writing
      while (!leftOver) {
        const { value, done } = await reader.read();
        if (done) break;
        const v = value as Uint8Array;
        let toWrite = v.slice(0, Math.min(maxSize, v.length));
        // So we're about to write this slice that would surpass maxSize.
        // Let's split it and carry it as leftovers for next iteration
        if (v.length + writtenUntilNow > maxSize) {
          const diff = v.length + writtenUntilNow - maxSize;
          toWrite = v.slice(0, v.length - diff);
          leftOver = v.slice(v.length - diff);
        }

        if (toWrite.length) {
          writtenUntilNow += toWrite.length;
          await writer.write(toWrite);
        }
      }

      // release everything
      reader.releaseLock();
      await writer.close();
    })();
    // Pass a failed read on to the consumer. `await chunkTask` below still throws it if the consumer goes on.
    chunkTask.catch((err: unknown) => writer.abort(err).catch(() => {}));
    yield [identity.readable, maxSize];
    await chunkTask;
  }

  const lastIdentity = new FixedLengthStream(size);
  // Flush the leftovers and the rest of the reader
  const writer = lastIdentity.writable.getWriter();
  const t = (async () => {
    let remaining = size;
    const write = async (value: Uint8Array) => {
      remaining -= value.length;
      // A consumer that stops reading after `size` bytes would leave the extra write waiting forever.
      if (remaining < 0) throw new Error("The stream is longer than its declared size");
      await writer.write(value);
    };

    if (leftOver) {
      await write(leftOver);
    }

    // Not `stream.values()`: a failed read there leaves an unhandled rejection behind.
    const reader = stream.getReader();
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      await write(value as Uint8Array);
    }

    reader.releaseLock();
    await writer.close();
  })();
  t.catch((err: unknown) => {
    console.log("Error on last identity", err);
    return writer.abort(err).catch(() => {});
  });

  yield [lastIdentity.readable, size];
  await t;
  await stream.getReader().closed;
}
