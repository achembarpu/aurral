import { readFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { isRecord } from "../../../lib/isRecord.ts";

const slateSize = 18;
const selectionSize = 5;
const inferenceTimeoutMs = 30_000;
const focusPrompt = "Tracks for a coherent next play. Favor sound and genre fit.";

function compact(value: string) {
  return value.replace(/\s+/gu, " ").trim().slice(0, 120);
}

async function postRanking(url: string, key: string, body: string) {
  const signal = AbortSignal.timeout(inferenceTimeoutMs);
  let backoff = 250;
  for (;;) {
    try {
      return await fetch(url, {
        method: "POST",
        headers: { Authorization: "Bearer " + key, "Content-Type": "application/json" },
        body,
        redirect: "error",
        signal,
      });
    } catch (error) {
      // A refused connection could not have admitted the request.
      if (
        !(error instanceof TypeError) ||
        !isRecord(error.cause) ||
        error.cause.code !== "ECONNREFUSED"
      )
        throw error;
      await delay(backoff, undefined, { signal });
      backoff = Math.min(backoff * 2, 1_000);
    }
  }
}

type Candidate = {
  artistName: string;
  trackName: string;
  albumName: string | null;
  releaseYear: string | null;
};

function readRanking(reply: unknown, count: number): number[] | null {
  if (!isRecord(reply) || !Array.isArray(reply.results) || reply.results.length !== selectionSize)
    return null;
  const indices = reply.results.map((result: unknown) => (isRecord(result) ? result.index : null));
  const valid = indices.every(
    (index): index is number =>
      typeof index === "number" && Number.isInteger(index) && index >= 0 && index < count,
  );
  return valid && new Set(indices).size === selectionSize ? indices : null;
}

export async function rankFocusTracks<T extends Candidate>(
  tracks: T[],
  direction: string,
): Promise<T[]> {
  const endpoint = process.env.AURRAL_INFERENCE_URL;
  const keyFile = process.env.AURRAL_INFERENCE_API_KEY_FILE;
  if (!endpoint || !keyFile || tracks.length < selectionSize) return tracks;

  try {
    const url = new URL(endpoint);
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) return tracks;
    const base = url.href.replace(/\/+$/u, "");
    const key = (await readFile(keyFile, "utf8")).trim();
    if (key.length < 32) return tracks;
    const slate = tracks.slice(0, slateSize);
    const cards = slate.map((track) =>
      Object.entries({
        Artist: track.artistName,
        Track: track.trackName,
        Album: track.albumName,
        Year: track.releaseYear,
      })
        .flatMap(([label, value]) => (value ? [label + ": " + compact(value)] : []))
        .join("; "),
    );
    const response = await postRanking(
      base + "/v1/rerank",
      key,
      JSON.stringify({
        query: focusPrompt + " " + direction,
        documents: cards,
        top_n: selectionSize,
      }),
    );
    if (!response.ok) return tracks;
    const order = readRanking(await response.json(), slate.length);
    if (!order) return tracks;
    const ranked = order.flatMap((index) => {
      const track = slate[index];
      return track ? [track] : [];
    });
    if (ranked.length !== selectionSize) return tracks;
    const selected = new Set(order);
    return [...ranked, ...tracks.filter((_, index) => !selected.has(index))];
  } catch {
    return tracks;
  }
}
