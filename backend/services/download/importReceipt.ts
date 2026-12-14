import { createHash } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import * as v from "valibot";
import { isPathInsideRoot, resolveDownloadRoot } from "../downloadPaths.ts";

const receiptSchema = v.object({
  file: v.string(),
  device: v.number(),
  inode: v.number(),
  size: v.number(),
});

async function readImport(file: string) {
  const [library, resolved] = await Promise.all([
    fs.realpath(resolveDownloadRoot()),
    fs.realpath(file),
  ]);
  if (!isPathInsideRoot(resolved, library)) return null;
  const handle = await fs.open(resolved, "r");
  try {
    const info = await handle.stat();
    if (
      !info.isFile() ||
      info.size === 0 ||
      (await handle.read(Buffer.alloc(1), 0, 1, 0)).bytesRead !== 1
    )
      return null;
    return { file: resolved, device: info.dev, inode: info.ino, size: info.size };
  } finally {
    await handle.close();
  }
}

// Store an import by the shared handover so a later job can release the
// download even after a restart. The hold lasts until the last consumer.
export async function rememberImport(directory: string, file: string) {
  const receipt = await readImport(file);
  if (!receipt) return;
  const key = createHash("sha256").update(receipt.file).digest("hex");
  await fs.writeFile(path.join(directory, `.aurral-import-${key}.json`), JSON.stringify(receipt));
}

export async function canRemoveCompletedDownload(directory: string, rejected: boolean) {
  const entries = await fs.readdir(directory).catch(() => null);
  if (!entries) return false;
  const receipts = entries.filter((entry) => /^\.aurral-import-[a-f0-9]{64}\.json$/.test(entry));
  if (receipts.length === 0) return rejected;
  for (const entry of receipts) {
    try {
      const saved = v.parse(
        receiptSchema,
        JSON.parse(await fs.readFile(path.join(directory, entry), "utf8")),
      );
      const current = await readImport(saved.file);
      if (
        current?.file === saved.file &&
        current.device === saved.device &&
        current.inode === saved.inode &&
        current.size === saved.size
      )
        return true;
    } catch {
      // An unreadable or outdated receipt cannot authorize deletion.
    }
  }
  return false;
}
