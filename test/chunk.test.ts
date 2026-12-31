import { expect, test } from "vite-plus/test";
import { limit, split } from "../src/chunk";

// Sends one chunk per size, then fails.
function failingSource(...sizes: number[]): ReadableStream {
  return new ReadableStream({
    pull(controller) {
      const size = sizes.shift();
      if (size) controller.enqueue(new Uint8Array(size));
      else controller.error(new Error("source failed"));
    },
  });
}

async function readAll(source: ReadableStream, size: number, maxSize: number): Promise<number[]> {
  const sizes: number[] = [];
  for await (const [chunk] of split(source, size, maxSize)) {
    sizes.push((await new Response(chunk).arrayBuffer()).byteLength);
  }
  return sizes;
}

test("limit() passes a failed read on to the consumer", async () => {
  const source = failingSource(4);

  await expect(new Response(limit(source, 10)).arrayBuffer()).rejects.toThrow("source failed");
});

test("split() splits the source into chunks of at most maxSize", async () => {
  const source = new ReadableStream({
    start(controller) {
      for (let i = 0; i < 5; i++) controller.enqueue(new Uint8Array(5));
      controller.close();
    },
  });

  await expect(readAll(source, 25, 10)).resolves.toEqual([10, 10, 5]);
});

test("split() passes a failed read in a full chunk on to the consumer", async () => {
  await expect(readAll(failingSource(4), 25, 10)).rejects.toThrow("source failed");
});

test("split() passes a failed read in the last chunk on to the consumer", async () => {
  await expect(readAll(failingSource(6, 6), 15, 10)).rejects.toThrow("source failed");
});
