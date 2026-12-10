import { readFile } from "node:fs/promises";
import { isRecord } from "../../../lib/isRecord.ts";

const candidateIds = "ABCDEFGHIJKLMNOPQR";
const selectionSize = 5;
const model = "gemma-4-e2b-it";
const prefix =
  "You sequence music in a personalized radio session. Judge only the supplied track evidence. " +
  "Prioritize the distinctive sound and the requested direction, then choose coherent variety. " +
  "Follow explicit exclusions. Return exactly five distinct candidate letters in best-first order.";
let registered: string | undefined;
let registering: Promise<void> | undefined;

function musicRankingRequest(direction: string, cards: readonly string[]) {
  const ids = candidateIds.slice(0, cards.length);
  return {
    model,
    messages: [
      { role: "system", content: prefix },
      {
        role: "user",
        content: [
          "Original request: " + direction,
          "Applied filters: none",
          ...cards.map((card, index) => ids[index] + ": " + card),
          "Return exactly five distinct candidate IDs as a JSON list, best fit first.",
        ].join("\n"),
      },
    ],
    grammar:
      String.raw`root ::= "[" id "," id "," id "," id "," id "]"` +
      "\n" +
      String.raw`id ::= "\"" [A-${ids.at(-1)}] "\""`,
    temperature: 0,
    top_k: 1,
    max_tokens: 28,
  };
}

function compact(value: string) {
  return value.replace(/\s+/gu, " ").trim().slice(0, 120);
}

type Candidate = {
  artistName: string;
  trackName: string;
  albumName: string | null;
  releaseYear: string | null;
};

function readRanking(completion: unknown, count: number): string[] | null {
  if (!isRecord(completion) || !Array.isArray(completion.choices)) return null;
  const first: unknown = completion.choices[0];
  if (!isRecord(first) || !isRecord(first.message)) return null;
  if (typeof first.message.content !== "string") return null;
  const result: unknown = JSON.parse(first.message.content);
  const ids = candidateIds.slice(0, count);
  if (!Array.isArray(result) || result.length !== selectionSize) return null;
  const letters = result.filter(
    (id): id is string => typeof id === "string" && id.length === 1 && ids.includes(id),
  );
  return new Set(letters).size === selectionSize ? letters : null;
}

function registerPrefix(
  base: string,
  send: (route: string, method: string, payload: unknown) => Promise<Response>,
) {
  if (registered === base || registering) return;
  registering = send("/v1/chat/prefixes", "PUT", { prefixes: [prefix] })
    .then((response) => {
      if (response.ok) registered = base;
    })
    .catch(() => undefined)
    .finally(() => {
      registering = undefined;
    });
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
    const send = (route: string, method: string, payload: unknown) =>
      fetch(base + route, {
        method,
        headers: { Authorization: "Bearer " + key, "Content-Type": "application/json" },
        body: JSON.stringify(payload),
        redirect: "error",
        signal: AbortSignal.timeout(2500),
      });
    registerPrefix(base, send);

    const slate = tracks.slice(0, candidateIds.length);
    const cards = slate.map((track) =>
      [track.artistName, track.trackName, track.albumName, track.releaseYear]
        .filter((value): value is string => Boolean(value))
        .map(compact)
        .join(" | "),
    );
    const response = await send(
      "/v1/chat/completions",
      "POST",
      musicRankingRequest(direction, cards),
    );
    if (!response.ok) return tracks;
    const letters = readRanking(await response.json(), slate.length);
    if (!letters) return tracks;
    const ranks = new Map(letters.map((letter, rank) => [candidateIds.indexOf(letter), rank]));
    return tracks
      .map((track, index) => ({ track, rank: ranks.get(index) ?? index + selectionSize }))
      .sort((a, b) => a.rank - b.rank)
      .map(({ track }) => track);
  } catch {
    return tracks;
  }
}
