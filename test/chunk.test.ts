import { expect, test } from "vite-plus/test";
import { limit } from "../src/chunk";

test("limit() passes a failed read on to the consumer", async () => {
  const source = new ReadableStream({
    start(controller) {
      controller.enqueue(new Uint8Array(4));
    },
    pull(controller) {
      controller.error(new Error("source failed"));
    },
  });

  await expect(new Response(limit(source, 10)).arrayBuffer()).rejects.toThrow("source failed");
});
