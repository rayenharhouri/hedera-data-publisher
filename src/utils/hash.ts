import { createHash } from "crypto";
import { finished } from "stream/promises";
import type { Readable } from "stream";

export async function sha256Stream(readable: Readable): Promise<string> {
  const hash = createHash("sha256");
  readable.on("data", (chunk) => {
    hash.update(chunk as Buffer);
  });
  await finished(readable);
  return hash.digest("hex");
}

export function sha256String(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}
