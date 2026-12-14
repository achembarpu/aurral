import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterAll, test } from "vite-plus/test";
import { cleanupIsolatedState, setupIsolatedBackend } from "../helpers/backendTestHarness.ts";

const [state, { userOps }, { resolveUserFromApiKey }, store, playlist, sync, { default: api }] =
  await setupIsolatedBackend(
    "subsonic-offline-sync",
    () => import("../../backend/db/helpers/index.ts"),
    () => import("../../backend/services/auth.ts"),
    () => import("../../backend/services/libraryMediaStore.ts"),
    () => import("../../backend/services/subsonicLibraryService.ts"),
    () => import("../../backend/services/subsonicLibrarySync.ts"),
    () => import("../../backend/routes/subsonic.ts"),
  );
afterAll(() => cleanupIsolatedState(state));

function createAccount(name: string, role: "admin" | "user") {
  userOps.createUser(name, "unused", role);
  const account = userOps.getUserByUsername(name);
  assert.ok(account);
  const key = randomBytes(32).toString("hex");
  assert.ok(userOps.setApiKey(account.id, key));
  const user = resolveUserFromApiKey(key);
  assert.ok(user);
  return { user, key };
}

test("offline snapshots share audio across playlists and guard exact resumed bytes", async () => {
  const owner = createAccount("Owner", "admin");
  const listener = createAccount("Listener", "user");
  const music = path.join(state.baseDir, "downloads", "Artist", "Album");
  process.env.LIBRARY_FOLDER = path.join(state.baseDir, "downloads");
  const file = path.join(music, "Track.flac");
  const original = Buffer.from("1234567890");
  await mkdir(music, { recursive: true });
  await writeFile(file, original);
  const artist = store.upsertLibraryArtist({ identityKey: "test-artist", name: "Artist" });
  const album = store.upsertLibraryAlbum({
    identityKey: "test-album",
    title: "Album",
    artistId: artist.id,
    albumArtist: "Artist",
  });
  const track = store.upsertLibraryTrack({
    identityKey: "test-track",
    title: "Track",
    artistName: "Artist",
  });
  store.linkLibraryAlbumTrack({ albumId: album.id, trackId: track.id, trackNumber: 1 });
  store.upsertLibraryMediaFile({
    trackId: track.id,
    albumId: album.id,
    source: "aurral",
    path: file,
    format: "flac",
    size: original.length,
    available: true,
  });
  for (const name of ["Monday", "Tuesday"]) {
    assert.ok(
      await playlist.createSubsonicPlaylist(owner.user, {
        name,
        songIds: [store.subsonicId("song", "test-track")],
      }),
    );
  }
  const catalog = "/rest/getLibrarySync.view?scope=playlists";
  const request = (url: string, account = owner, headers: HeadersInit = {}) =>
    api.request(url, { headers: { Authorization: `Bearer ${account.key}`, ...headers } });
  assert.equal((await api.request(`${catalog}&apiKey=${owner.key}`)).status, 401);
  assert.equal((await request(catalog)).status, 202);
  await sync.prepareLibrarySyncCatalog(owner.user, "playlists")?.ready;
  const response = await request(catalog);
  assert.equal(response.status, 200);
  const manifest = await response.text();
  const rows = manifest
    .trimEnd()
    .split("\n")
    .map((row) => row.split("\t"));
  const digest = createHash("sha256").update(original).digest("hex");
  assert.deepEqual(rows[0], ["A", "Artist/Album/Track.flac", digest, "10"]);
  assert.deepEqual(
    rows.slice(1).map((row) => row[1]),
    ["_sonix_playlists/Monday.m3u", "_sonix_playlists/Tuesday.m3u"],
  );
  const etag = response.headers.get("etag") ?? "";
  assert.equal(etag, `"${createHash("sha256").update(manifest).digest("hex")}"`);
  assert.equal((await request(catalog, owner, { "If-None-Match": etag })).status, 304);
  const url = (key: string) => `/rest/getLibrarySyncFile.view?sha256=${key}`;
  const partial = await request(url(digest), owner, {
    Range: "bytes=4-",
    "If-Range": `"${digest}"`,
  });
  assert.equal(partial.status, 206);
  assert.equal(partial.headers.get("content-range"), "bytes 4-9/10");
  assert.equal(
    partial.headers.get("repr-digest"),
    `sha-256=:${Buffer.from(digest, "hex").toString("base64")}:`,
  );
  assert.equal(await partial.text(), "567890");
  const playlistURL = url(rows[1]?.[2] ?? "");
  assert.equal(await (await request(playlistURL)).text(), "#EXTM3U\n../Artist/Album/Track.flac\n");
  assert.ok(
    await playlist.createSubsonicPlaylist(owner.user, {
      name: "Wednesday",
      songIds: [store.subsonicId("song", "test-track")],
    }),
  );
  assert.equal((await request(catalog)).status, 202);
  assert.equal(await (await request(url(digest))).text(), original.toString());
  await sync.prepareLibrarySyncCatalog(owner.user, "playlists")?.ready;
  await sync.prepareLibrarySyncCatalog(listener.user, "all")?.ready;
  assert.equal((await request(playlistURL, listener)).status, 404);
  await writeFile(file, "abcdefghij");
  assert.equal((await request(url(digest), owner, { Range: "bytes=4-" })).status, 409);
  userOps.setApiKey(owner.user.id, randomBytes(32).toString("hex"));
  assert.equal((await request(catalog)).status, 401);
});
