import { createHash } from "node:crypto";
import { constants, type BigIntStats } from "node:fs";
import { open, realpath, type FileHandle } from "node:fs/promises";
import path from "node:path";
import { db } from "../config/db-sqlite.ts";
import { audioContentType } from "./audioFileStream.ts";
import { resolveDownloadRoot } from "./downloadPaths.ts";
import { isPathWithin, readOnlyFolderPaths } from "./libraryFolders.ts";
import { getLibraryIndexLastModified } from "./libraryQueryService.ts";
import { logger } from "./logger.ts";
import { readWrittenPlaylistFiles, sanitizePlaylistFileName } from "./playlists/playlistFiles.ts";
import {
  getSubsonicPlaylist,
  getSubsonicPlaylists,
  resolveStreamPath,
} from "./subsonicLibraryService.ts";

type User = Parameters<typeof getSubsonicPlaylists>[0];
export type LibrarySyncScope = "all" | "playlists";
type Media = { digest: string; size: number; file: string; stamp: string };
type Playlist = { digest: string; size: number; data: Uint8Array; playlist: string };
type Snapshot = { text: string; digest: string; assets: Map<string, Media | Playlist> };
type CatalogState = {
  revision: string;
  ready?: Promise<void>;
  snapshot?: Snapshot;
  previous?: Snapshot;
  failed?: boolean;
};
type AddAsset = (kind: "A" | "P", name: string, item: Media | Playlist) => void;

const indexedPaths = db.prepare<[], { path: string }>(
  "SELECT DISTINCT path FROM library_media_files WHERE available = 1 AND source IN ('aurral', 'readonly', 'flow')",
);
const digestForFile = db.prepare<[string, string], { digest: string }>(
  "SELECT digest FROM offline_media_digests WHERE path = ? AND fingerprint = ?",
);
const storeDigest = db.prepare<[string, string, string]>(
  `INSERT INTO offline_media_digests (path, fingerprint, digest) VALUES (?, ?, ?)
   ON CONFLICT(path) DO UPDATE SET fingerprint = excluded.fingerprint, digest = excluded.digest`,
);
const pruneDigests = db.prepare(
  `DELETE FROM offline_media_digests WHERE path NOT IN (
    SELECT path FROM library_media_files
    UNION SELECT final_path FROM download_jobs WHERE status = 'done' AND final_path IS NOT NULL
  )`,
);
const catalogs = new Map<string, CatalogState>();
let building = false;

const sha256 = (data: string | Uint8Array) => createHash("sha256").update(data).digest("hex");
const fingerprint = (stat: BigIntStats) =>
  [stat.dev, stat.ino, stat.size, stat.mtimeNs, stat.ctimeNs].join(":");
const playlistDirectory = "_sonix_playlists";
const catalogLimit = 16 * 1024 * 1024;
const cacheHeaders = { "Cache-Control": "private, no-store" };

function portableComponent(component: string) {
  const cleaned = component
    .normalize("NFC")
    .replace(/[^\P{Cc}]/gu, "_")
    .replace(/[<>:"/\\|?*]/g, "_")
    .replace(/^\.+/, "_")
    .replace(/[ .]+$/, "");
  const name = cleaned || "_";
  if (Buffer.byteLength(name) <= 235) return name;
  const ext = path.extname(name).slice(0, 10);
  let short = "";
  for (const letter of name.slice(0, name.length - ext.length)) {
    if (Buffer.byteLength(short + letter) > 206) break;
    short += letter;
  }
  return `${short}-${sha256(name).slice(0, 12)}${ext}`;
}

function reserveName(candidate: string, names: Set<string>) {
  const key = (name: string) => name.normalize("NFC").toLowerCase();
  const ext = path.posix.extname(candidate);
  let name = candidate;
  for (let serial = 2; names.has(key(name)); serial++) {
    name = `${candidate.slice(0, candidate.length - ext.length)} (${serial})${ext}`;
  }
  names.add(key(name));
  if (Buffer.byteLength(name) > 1024) throw new Error("Offline path is too long");
  return name;
}

function relativeMediaPath(file: string, root: string, mediaRoots: string[]) {
  const source = mediaRoots.find((folder) => isPathWithin(folder, file));
  if (!source || file === source) return null;
  const parts = path.relative(source, file).split(path.sep).map(portableComponent);
  if (source !== root) {
    parts.unshift(
      "_external",
      portableComponent(path.basename(source)) + "-" + sha256(source).slice(0, 8),
    );
  }
  if (parts[0]?.toLowerCase() === playlistDirectory) parts.unshift("_audio");
  return parts.join("/");
}

async function mediaWithDigest(file: string, realRoots: string[]): Promise<Media | null> {
  const resolved = await realpath(file).catch(() => null);
  if (!resolved || !realRoots.some((root) => isPathWithin(root, resolved))) return null;
  const handle = await open(resolved, constants.O_RDONLY | constants.O_NOFOLLOW).catch(() => null);
  if (!handle) return null;
  try {
    const info = await handle.stat({ bigint: true });
    if (!info.isFile() || info.size === 0n || info.size > 0xffffffffn) return null;
    const stamp = fingerprint(info);
    let digest = digestForFile.get(file, stamp)?.digest;
    if (!digest) {
      const hash = createHash("sha256");
      for await (const chunk of handle.createReadStream({ autoClose: false })) {
        if (!Buffer.isBuffer(chunk)) throw new Error("Offline file returned nonbinary data");
        hash.update(chunk);
      }
      if (fingerprint(await handle.stat({ bigint: true })) !== stamp) return null;
      digest = hash.digest("hex");
      storeDigest.run(file, stamp, digest);
    }
    return { file, stamp, digest, size: Number(info.size) };
  } finally {
    await handle.close();
  }
}

function syncSelection(
  user: User,
  scope: LibrarySyncScope,
  listed: ReturnType<typeof getSubsonicPlaylists>,
) {
  const wanted = new Set(scope === "all" ? indexedPaths.all().map(({ path: file }) => file) : []);
  const playlists = listed.flatMap((item) => {
    const playlist = getSubsonicPlaylist(item.id, user);
    if (!playlist) return [];
    const files = playlist.entry.flatMap(({ id }) => {
      const file = resolveStreamPath(id, user);
      if (!file || !path.isAbsolute(file)) return [];
      wanted.add(file);
      return [file];
    });
    return [{ id: item.id, name: item.name, files }];
  });
  return { wanted, playlists };
}

function addPlaylistAssets(
  playlists: ReturnType<typeof syncSelection>["playlists"],
  byFile: Map<string, string>,
  names: Set<string>,
  add: AddAsset,
) {
  const writtenNames = readWrittenPlaylistFiles();
  for (const playlist of playlists) {
    const trackPaths = playlist.files.flatMap((file) => {
      const name = byFile.get(file);
      return name ? [`../${name}`] : [];
    });
    if (playlist.files.length && !trackPaths.length) continue;
    const id = playlist.id.slice(playlist.id.indexOf(":") + 1);
    let fileName =
      writtenNames[decodeURIComponent(id)] || sanitizePlaylistFileName(playlist.name) + ".m3u";
    if (path.extname(fileName).toLowerCase() !== ".m3u") fileName += ".m3u";
    const name = reserveName(`${playlistDirectory}/${portableComponent(fileName)}`, names);
    const data = Buffer.from(["#EXTM3U", ...trackPaths, ""].join("\n"));
    add("P", name, { playlist: playlist.id, data, size: data.length, digest: sha256(data) });
  }
}

async function buildSnapshot(
  user: User,
  scope: LibrarySyncScope,
  listed: ReturnType<typeof getSubsonicPlaylists>,
  root: string,
  mediaRoots: string[],
): Promise<Snapshot> {
  const realRoots = (
    await Promise.all(mediaRoots.map((folder) => realpath(folder).catch(() => null)))
  ).filter((folder): folder is string => folder !== null);
  if (!realRoots.length) throw new Error("Offline storage is unavailable");
  const assets = new Map<string, Media | Playlist>();
  const names = new Set<string>();
  const byFile = new Map<string, string>();
  const byDigest = new Map<string, string>();
  const { wanted, playlists } = syncSelection(user, scope, listed);
  const rows: { key: Buffer; digest: string; size: number }[] = [];
  const add: AddAsset = (kind, name, item) => {
    assets.set(item.digest, assets.get(item.digest) ?? item);
    rows.push({ key: Buffer.from(`${kind}\t${name}`), digest: item.digest, size: item.size });
  };
  for (const file of [...wanted].sort()) {
    if (!path.isAbsolute(file)) continue;
    const relative = relativeMediaPath(file, root, mediaRoots);
    if (!relative) continue;
    const item = await mediaWithDigest(file, realRoots);
    if (!item) continue;
    const stored = byDigest.get(item.digest);
    const name = stored ?? reserveName(relative, names);
    byFile.set(file, name);
    if (!stored) {
      byDigest.set(item.digest, name);
      add("A", name, item);
    }
  }
  addPlaylistAssets(playlists, byFile, names, add);
  if (wanted.size && !byFile.size) throw new Error("Indexed offline files are unavailable");
  rows.sort((a, b) => Buffer.compare(a.key, b.key));
  const text = rows
    .map(({ key, digest, size }) => `${key.toString()}\t${digest}\t${size}\n`)
    .join("");
  if (Buffer.byteLength(text) > catalogLimit)
    throw new Error("Offline catalog exceeds the size limit");
  if (scope === "all") pruneDigests.run();
  return { text, digest: sha256(text), assets };
}

const catalogKey = (user: User, scope: LibrarySyncScope) => `${user?.id}:${scope}`;

export function prepareLibrarySyncCatalog(user: User, scope: LibrarySyncScope) {
  const key = catalogKey(user, scope);
  const root = path.resolve(resolveDownloadRoot());
  const roots = [...new Set([root, ...readOnlyFolderPaths()])];
  const playlists = getSubsonicPlaylists(user);
  const revision = JSON.stringify([
    roots,
    getLibraryIndexLastModified(),
    playlists.map(({ id, changed, songCount, name }) => [id, changed, songCount, name]),
  ]);
  const state = catalogs.get(key);
  if (state?.revision === revision) {
    catalogs.delete(key);
    // Keep serving verified assets from the prior snapshot if refreshing fails.
    if (state.failed) state.revision = "";
    catalogs.set(key, state);
    return state;
  }
  if (building) return null;
  const next: CatalogState = { revision, previous: state?.snapshot ?? state?.previous };
  catalogs.delete(key);
  catalogs.set(key, next);
  if (catalogs.size > 4) {
    const earliest = catalogs.keys().next().value;
    if (earliest !== undefined) catalogs.delete(earliest);
  }
  building = true;
  next.ready = buildSnapshot(user, scope, playlists, root, roots).then(
    (snapshot) => {
      next.snapshot = snapshot;
      building = false;
    },
    (error: unknown) => {
      logger.warn("subsonic", "Library Sync catalog preparation failed", { error });
      next.failed = true;
      building = false;
    },
  );
  return next;
}

export function librarySyncCatalog(user: User, scope: LibrarySyncScope, ifNoneMatch?: string) {
  const state = prepareLibrarySyncCatalog(user, scope);
  if (state?.snapshot) {
    const { text, digest } = state.snapshot;
    const headers = { ...cacheHeaders, ETag: `"${digest}"` };
    return ifNoneMatch === headers.ETag
      ? new Response(null, { status: 304, headers })
      : new Response(text, {
          headers: {
            ...headers,
            "Content-Type": "text/tab-separated-values; charset=utf-8",
            "Content-Length": String(Buffer.byteLength(text)),
          },
        });
  }
  if (state?.failed) {
    return new Response("Library Sync could not prepare the catalog", {
      status: 503,
      headers: cacheHeaders,
    });
  }
  return new Response(null, { status: 202, headers: { ...cacheHeaders, "Retry-After": "2" } });
}

const availableMedia = db.prepare<[string], { path: string }>(
  "SELECT path FROM library_media_files WHERE path = ? AND available = 1 AND source IN ('aurral', 'readonly', 'flow') LIMIT 1",
);

function bounds(range: string | undefined, size: number) {
  const match = /^bytes=(\d+)-(\d*)$/.exec(range ?? "");
  const start = Number(match?.[1]);
  const end = match?.[2] ? Math.min(Number(match[2]), size - 1) : size - 1;
  return Number.isSafeInteger(start) && Number.isSafeInteger(end) && start < size && end >= start
    ? { start, end }
    : null;
}

function assetVisible(item: Media | Playlist, user: User) {
  if ("playlist" in item) return Boolean(getSubsonicPlaylist(item.playlist, user));
  return (
    Boolean(availableMedia.get(item.file)) ||
    getSubsonicPlaylists(user).some(({ id }) =>
      getSubsonicPlaylist(id, user)?.entry.some(
        (song) => resolveStreamPath(song.id, user) === item.file,
      ),
    )
  );
}

function assetResponse(item: Media | Playlist, range?: string, ifRange?: string) {
  const { digest } = item;
  const headers = new Headers({
    ...cacheHeaders,
    "Accept-Ranges": "bytes",
    ETag: `"${digest}"`,
    "Repr-Digest": `sha-256=:${Buffer.from(digest, "hex").toString("base64")}:`,
    "Content-Type":
      "data" in item ? "audio/x-mpegurl" : audioContentType(path.extname(item.file).slice(1)),
  });
  const selectedRange = !ifRange || ifRange === headers.get("ETag") ? range : undefined;
  const partial = selectedRange ? bounds(selectedRange, item.size) : null;
  if (selectedRange && !partial) return null;
  const { start, end } = partial ?? { start: 0, end: item.size - 1 };
  if (partial) headers.set("Content-Range", `bytes ${start}-${end}/${item.size}`);
  headers.set("Content-Length", String(end - start + 1));
  return { headers, status: partial ? 206 : 200, start, end };
}

function fileBody(handle: FileHandle, start: number, end: number) {
  const input = handle.createReadStream({ start, end, highWaterMark: 32768 });
  const iterator: AsyncIterator<unknown, unknown> = input[Symbol.asyncIterator]();
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      const { done, value } = await iterator.next();
      if (done) {
        controller.close();
      } else if (Buffer.isBuffer(value)) {
        controller.enqueue(value);
      } else {
        input.destroy();
        throw new Error("Offline file returned nonbinary data");
      }
    },
    cancel() {
      input.destroy();
    },
  });
}

export async function librarySyncFile(
  user: User,
  digest: string,
  range?: string,
  ifRange?: string,
): Promise<Response> {
  const keys = [catalogKey(user, "playlists"), catalogKey(user, "all")];
  const item = /^[a-f0-9]{64}$/.test(digest)
    ? keys
        .map((key) => {
          const catalog = catalogs.get(key);
          return catalog?.snapshot?.assets.get(digest) ?? catalog?.previous?.assets.get(digest);
        })
        .find(Boolean)
    : undefined;
  if (!item || !assetVisible(item, user)) {
    return new Response(null, { status: 404, headers: cacheHeaders });
  }
  const response = assetResponse(item, range, ifRange);
  if (!response) {
    return new Response(null, {
      status: 416,
      headers: { ...cacheHeaders, "Content-Range": `bytes */${item.size}` },
    });
  }
  const { start, end, headers, status } = response;
  if ("data" in item)
    return new Response(Buffer.from(item.data.subarray(start, end + 1)), { status, headers });

  const resolved = await realpath(item.file).catch(() => null);
  const handle = resolved
    ? await open(resolved, constants.O_RDONLY | constants.O_NOFOLLOW).catch(() => null)
    : null;
  if (handle) {
    const info = await handle.stat({ bigint: true }).catch(() => null);
    if (info?.isFile() && fingerprint(info) === item.stamp) {
      return new Response(fileBody(handle, start, end), { status, headers });
    }
    await handle.close();
  }
  for (const key of keys) catalogs.delete(key);
  return new Response(null, { status: 409, headers: cacheHeaders });
}
