import fs from "node:fs/promises";
import path from "node:path";
import * as v from "valibot";
import { asAppError } from "../../lib/errors.ts";
import { UUID_REGEX } from "../../lib/uuid.ts";
import { trackSearchArtist } from "./downloadJobs/trackSearchQueries.ts";
import {
  DownloadFailedError,
  DownloadUnlistedError,
  DownloadRejectedError,
  DownloadSourceError,
  type AlbumQuery,
  type DownloadSource,
  type ResolvedTrack,
  type Upgrade,
} from "./download/downloadSource.ts";
import { getDownloadClient, getUsenetClient } from "./download/downloadClientSettings.ts";
import { createSearchResultCache } from "./downloadJobs/searchResultCache.ts";
import {
  buildUsenetAliasQueries,
  buildUsenetCoreTrackQuery,
  buildUsenetSearchQueries,
  isAudioFile,
  isPlausibleUsenetCandidate,
  isProwlarrMusicQuery,
  newznabQueryText,
  rankUsenetReleases,
  selectRankedUsenetCandidates,
  selectUsenetAlbumCandidates,
  type UsenetRelease,
  type UsenetSearchContext,
} from "./downloadJobs/usenetReleaseSearch.ts";
import { logger } from "./logger.ts";
import { getPathMappings, resolveLocalPath } from "./pathMappings.ts";
import { mergeSearchResults } from "./pipelineHelpers.ts";
import { prowlarrClient } from "./prowlarrClient.ts";
import {
  getIsrcRecordingAliases,
  getRecordingReleases,
  getSingleSourceAlbum,
  searchTracks,
} from "./providers/metadataProvider.ts";
import {
  classifyAdvertisedQuality,
  orderAdvertisedQualityCandidates,
} from "./qualityProfileModel.ts";
import { getQualityProfile } from "./qualityProfile.ts";
import { releaseIdentity } from "./tidarrClient.ts";
import { isUsenetClientKey, type NzbSourceId } from "./usenetClientCommon.ts";
import { sameVersion } from "./releaseManifest.ts";
import { bestArtistSimilarity, titleSimilarity } from "./trackMatching/nativeMatcher.ts";

const MIN_CANDIDATES = 2;
const MAX_CANDIDATES = 5;
const MAX_ALTERNATE_ALBUM_QUERIES = 3;
const CATALOGUE_SEARCH_DURATION_GAP_MS = 5000;
const VINYL_LISTING = /(?:^|[\s._-])(?:lp|vinyl)(?=$|[\s._-])/iu;
const SCENE_WEB_FLAC =
  /(?:^|[\s._-])(16|24|32)[-/](44\.1|48|88\.2|96|176\.4|192|352\.8|384)[\s._-]+web[\s._-]+flac(?=$|[\s._-])/iu;
const MANUAL_RESULTS = 100;
const SKIPPED_FOLDERS = new Set(["__macosx", ".sync", ".ds_store"]);

const searchResults = createSearchResultCache<UsenetRelease>();

const releaseData = v.object({
  guid: v.nullish(v.string()),
  title: v.string(),
  downloadUrl: v.pipe(v.string(), v.minLength(1)),
  indexerId: v.nullish(v.number()),
  indexer: v.nullish(v.string()),
  score: v.optional(v.number()),
});

type HistoryItem = {
  Status?: string | null;
  status?: string | null;
  FinalDir?: string | null;
  DestDir?: string;
  storage?: string | null;
  path?: string | null;
  folder?: string | null;
  dir?: string | null;
};

const failure = (error: unknown) => asAppError(error)?.message || String(error);

const releaseKey = (release: UsenetRelease) =>
  [release.guid, release.downloadUrl, release.indexerId, release.title]
    .map((entry) =>
      String(entry || "")
        .trim()
        .toLowerCase(),
    )
    .join("\0");

function historyState(item: HistoryItem) {
  const status = String(item.Status || item.status || "").toUpperCase();
  if (["SUCCESS", "WARNING", "COMPLETED"].some((state) => status.startsWith(state)))
    return "success";
  if (["FAILED", "FAILURE", "DELETED"].some((state) => status.startsWith(state))) return "failed";
  return "pending";
}

const missingDownloadPath = (error: unknown) => {
  const code = asAppError(error)?.code;
  if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
  return null;
};

async function audioFilesUnder(root: string, depth = 0): Promise<string[]> {
  if (depth > 7) return [];
  const entries =
    (await fs.readdir(root, { withFileTypes: true }).catch(missingDownloadPath)) ?? [];
  const files = entries
    .filter((entry) => entry.isFile() && isAudioFile(entry.name))
    .map((entry) => path.join(root, entry.name));
  for (const entry of entries) {
    if (entry.isDirectory() && !SKIPPED_FOLDERS.has(entry.name.toLowerCase()))
      files.push(...(await audioFilesUnder(path.join(root, entry.name), depth + 1)));
  }
  return files;
}

// The audio files of a finished download, each with its place under the
// download's folder, so the discs of an album keep their own folders.
export async function downloadedAudioFiles(item: HistoryItem, clientKey: string) {
  const mappings = getPathMappings(clientKey);
  const roots = new Set(
    [item.FinalDir, item.DestDir, item.storage, item.path, item.folder, item.dir]
      .map((value) => String(value || "").trim())
      .filter(Boolean)
      .map((value) => path.resolve(resolveLocalPath(value, mappings))),
  );
  const found = new Map<string, string>();
  for (const root of roots) {
    const stat = await fs.stat(root).catch(missingDownloadPath);
    if (stat?.isFile() && isAudioFile(root)) found.set(root, path.basename(root));
    if (!stat?.isDirectory()) continue;
    for (const file of await audioFilesUnder(root))
      if (!found.has(file)) found.set(file, path.relative(root, file));
  }
  return [...found].map(([file, name]) => ({ file, name }));
}

// Like qBittorrent, Aurral links the files into the folder it gave the
// download, or copies them across disks, and the client lets go of its copy.
async function handOver(item: HistoryItem, clientKey: string, directory: string) {
  const files = await downloadedAudioFiles(item, clientKey);
  // Missing mounts and bad path mappings also give an empty handover.
  if (!files.length && clientKey === "sabnzbd" && item.storage) {
    const storage = resolveLocalPath(item.storage, getPathMappings(clientKey));
    if (await fs.stat(storage).catch(missingDownloadPath))
      throw new DownloadRejectedError("Usenet download completed without audio files");
  }
  for (const { file, name } of files) {
    const target = path.join(directory, name);
    await fs.mkdir(path.dirname(target), { recursive: true });
    await fs.link(file, target).catch(async (error: unknown) => {
      if (asAppError(error)?.code !== "EEXIST") await fs.copyFile(file, target);
    });
  }
  return files.length;
}

function pendingDownload(id: string) {
  const at = id.indexOf(":");
  const key = id.slice(0, at);
  const nzbId = id.slice(at + 1);
  if (at < 1 || !nzbId || !(key === "tidarr" || isUsenetClientKey(key)))
    throw new DownloadSourceError("this isn't one of its downloads");
  return { client: getUsenetClient(key), nzbId };
}

function sourceAlbumForSingle(track: ResolvedTrack, recordingMbid: string) {
  const { albumMbid } = track;
  if (!albumMbid || !UUID_REGEX.test(albumMbid)) return null;
  return getSingleSourceAlbum(albumMbid, recordingMbid).catch(() => null);
}

async function officialRecordingPlacements(recordingMbid: string) {
  const lookup = await getRecordingReleases(recordingMbid).catch(() => null);
  return (lookup?.placements ?? [])
    .filter((placement) => placement.status === "Official" && placement.tracks.length > 0)
    .sort(
      (left, right) =>
        Number(left.secondaryTypes.includes("Compilation")) -
          Number(right.secondaryTypes.includes("Compilation")) ||
        (left.firstReleaseDate || left.releaseDate || "9999").localeCompare(
          right.firstReleaseDate || right.releaseDate || "9999",
        ),
    );
}

async function* recordingReleasePlacements(recordingMbid: string) {
  yield* await officialRecordingPlacements(recordingMbid);
  const aliases = await getIsrcRecordingAliases(recordingMbid).catch(() => []);
  for (const alias of aliases) {
    yield* await officialRecordingPlacements(alias);
  }
}

async function findCatalogueTrack(track: ResolvedTrack, artist: string) {
  const { trackName, durationMs } = track;
  if (!trackName || !durationMs) return null;
  const artistMbid = track.artistName?.trim() === artist ? track.artistMbid : null;
  const results = await searchTracks(trackName, { artistName: artist }).catch(() => []);
  const matches = new Map(
    results
      .filter(
        (hit) =>
          UUID_REGEX.test(hit.recordingId) &&
          (!artistMbid || artistMbid === hit.artistId) &&
          bestArtistSimilarity(artist, hit.artistName) === 1 &&
          titleSimilarity(trackName, hit.title) === 1 &&
          sameVersion(trackName, hit.title) &&
          hit.durationMs != null &&
          Math.abs(hit.durationMs - durationMs) <= CATALOGUE_SEARCH_DURATION_GAP_MS,
      )
      .map((hit) => [hit.recordingId, hit]),
  );
  return matches.size === 1 ? (matches.values().next().value ?? null) : null;
}

async function alternateAlbumContext(track: ResolvedTrack, artist: string) {
  const discovered = track.trackMbid ? null : await findCatalogueTrack(track, artist);
  const recordingMbid = track.trackMbid || discovered?.recordingId;
  if (!recordingMbid || !UUID_REGEX.test(recordingMbid)) return null;
  const catalogueAlbum =
    discovered?.albumId && discovered.albumTitle
      ? { id: discovered.albumId, title: discovered.albumTitle }
      : null;
  return { recordingMbid, catalogueAlbum };
}

async function* otherOfficialAlbumTitles(
  track: ResolvedTrack,
  recordingMbid: string,
  catalogueAlbum: { id: string; title: string } | null,
) {
  const groups = new Set([track.albumMbid?.toLowerCase()]);
  const titles = new Set(["", newznabQueryText(track.albumName).toLowerCase()]);
  const source = catalogueAlbum ?? (await sourceAlbumForSingle(track, recordingMbid));
  if (source && !titles.has(newznabQueryText(source.title).toLowerCase())) {
    groups.add(source.id);
    titles.add(newznabQueryText(source.title).toLowerCase());
    yield source.title;
  }
  for await (const placement of recordingReleasePlacements(recordingMbid)) {
    if (groups.has(placement.releaseGroupMbid)) continue;
    const title = placement.releaseGroupTitle || placement.releaseTitle;
    if (!title) continue;
    const queryTitle = newznabQueryText(title).toLowerCase();
    if (titles.has(queryTitle)) continue;
    groups.add(placement.releaseGroupMbid);
    titles.add(queryTitle);
    yield title;
  }
}

function completeAlbumDuration(album: AlbumQuery, track: ResolvedTrack | null) {
  const tracks = album.tracks;
  if (!tracks.length || (track && !album.releaseMbid)) return 0;
  if (tracks.some((entry) => !entry.durationMs)) return 0;
  return tracks.reduce((sum, entry) => sum + (entry.durationMs || 0), 0);
}

function nzbSource(id: NzbSourceId) {
  const tidarr = id === "tidarr";
  const label = tidarr ? "Tidarr" : "Usenet";
  const searchLabel = tidarr ? "Tidarr" : "Prowlarr";
  const Failed = tidarr ? DownloadSourceError : DownloadFailedError;

  async function search(
    album: AlbumQuery,
    {
      upgrade,
      track,
      denied,
    }: { upgrade: Upgrade; track: ResolvedTrack | null; denied: ReadonlySet<string> },
  ) {
    const albumGrab = !track;
    const context: UsenetSearchContext = track
      ? { ...track, releaseTracks: album.tracks }
      : {
          artistName: album.artist,
          albumName: album.title,
          albumTrackCount: album.tracks.length || null,
          releaseTracks: album.tracks,
        };
    const indexers = tidarr
      ? []
      : (await prowlarrClient.getEnabledUsenetIndexers().catch(() => [])).filter(
          (indexer) => indexer.musicSearch,
        );
    const run = (query: string) => {
      if (tidarr) return getDownloadClient("tidarr").search(query);
      if (isProwlarrMusicQuery(query)) {
        return prowlarrClient.search(query, { type: "music", indexers });
      }
      return prowlarrClient.search(query);
    };
    const quality = {
      profile: getQualityProfile(),
      currentTier: upgrade?.currentTier ?? null,
      upgrade: upgrade !== null,
      readName: (entry: { raw: { release: UsenetRelease } }) => entry.raw.release.title,
      readAdvertised: (entry: { raw: { release: UsenetRelease } }) => {
        const parts = SCENE_WEB_FLAC.exec(entry.raw.release.title || "");
        return parts ? { bitDepth: Number(parts[1]), sampleRate: Number(parts[2]) * 1000 } : null;
      },
    };
    // A release is the exact tracklist, so an album with another track count cannot fill it.
    const trackCount = albumGrab ? album.tracks.length : 0;
    const allowed = (release: UsenetRelease) =>
      !denied.has(releaseIdentity(release.guid)) &&
      (!trackCount || release.tracks == null || release.tracks === trackCount);
    const found: UsenetRelease[] = [];
    const seen = new Set<string>();
    let lastError = "";
    // Tidarr lists an album once per quality, and every listing downloads as the same item.
    const identityOf = (release: UsenetRelease) =>
      releaseIdentity(release.guid) || releaseKey(release);
    const ordered = (request = context, excluded?: ReadonlySet<string>) => {
      const identities = new Set(excluded);
      const ranked = rankUsenetReleases(found, request).filter(
        (entry) => entry.releaseAdmissible && (!albumGrab || entry.resolvedAlbumName),
      );
      if (request !== context) {
        // A vinyl archive can contain one file per side instead of individual tracks.
        ranked.sort(
          (left, right) =>
            Number(VINYL_LISTING.test(left.raw.file)) - Number(VINYL_LISTING.test(right.raw.file)),
        );
      }
      return orderAdvertisedQualityCandidates(ranked, quality).filter((entry) => {
        const identity = identityOf(entry.raw.release);
        if (identities.has(identity)) return false;
        identities.add(identity);
        return true;
      });
    };
    const fetchQueryReleases = async (query: string) => {
      const key = `${id}\0${query}`;
      const cached = searchResults.get(key);
      if (cached) return cached;
      try {
        const fetched = await run(query);
        searchResults.set(key, fetched);
        return fetched;
      } catch (error) {
        lastError = failure(error);
        logger.warn("usenet", `${searchLabel} search failed`, { query, error: lastError });
        return [];
      }
    };
    const collect = async (query: string) => {
      const releases = await fetchQueryReleases(query);
      mergeSearchResults(found, seen, releases.filter(allowed), releaseKey);
    };
    async function searchCandidates(queries: string[]) {
      const duration = completeAlbumDuration(album, track);
      const plausibleCount = (ranked: ReturnType<typeof ordered>) =>
        tidarr
          ? ranked.length
          : ranked.filter((candidate) => isPlausibleUsenetCandidate(candidate, duration)).length;
      for (const query of queries) {
        if (plausibleCount(ordered()) >= MIN_CANDIDATES) break;
        await collect(query);
      }
      let ranked = ordered();
      if (tidarr) return ranked;
      const retries = new Set([
        track ? buildUsenetCoreTrackQuery(context) : null,
        ...buildUsenetAliasQueries(context, albumGrab),
      ]);
      for (const query of retries) {
        if (plausibleCount(ranked) > 0 || lastError) break;
        if (!query || queries.includes(query)) continue;
        await collect(query);
        ranked = ordered();
      }
      return ranked;
    }
    async function searchOtherAlbums(request: ResolvedTrack, excluded: ReadonlySet<string>) {
      const performer = trackSearchArtist(request);
      const artist = newznabQueryText(performer);
      if (!artist) return [];
      const lookup = await alternateAlbumContext(request, performer);
      if (!lookup) return [];
      let searches = 0;
      for await (const title of otherOfficialAlbumTitles(
        request,
        lookup.recordingMbid,
        lookup.catalogueAlbum,
      )) {
        searches += 1;
        await collect(`${artist} ${newznabQueryText(title)}`);
        const matches = ordered(
          {
            ...context,
            albumName: title,
            releaseYear: null,
            albumTrackCount: null,
            releaseTracks: undefined,
          },
          excluded,
        ).filter((entry) => entry.resolvedAlbumName);
        if (matches.length || lastError) return matches;
        if (searches >= MAX_ALTERNATE_ALBUM_QUERIES) break;
      }
      return [];
    }
    async function selectCandidates() {
      const ranked = await searchCandidates(
        buildUsenetSearchQueries(context, { musicSearch: indexers.length > 0, albumGrab }),
      );
      if (tidarr) return selectRankedUsenetCandidates(ranked, MAX_CANDIDATES);
      const primary = selectUsenetAlbumCandidates(
        ranked,
        MAX_CANDIDATES,
        completeAlbumDuration(album, track),
      );
      if (!track || primary.length >= MIN_CANDIDATES || lastError) return primary;
      const excluded = new Set(primary.map(({ raw }) => identityOf(raw.release)));
      const alternate = await searchOtherAlbums(track, excluded);
      const albums = selectUsenetAlbumCandidates(alternate, MAX_CANDIDATES - primary.length, 0);
      return primary.some((entry) => entry.resolvedAlbumName)
        ? primary.concat(albums)
        : albums.concat(primary);
    }
    const candidates = await selectCandidates();
    if (candidates.length === 0 && lastError && found.length === 0)
      throw new DownloadSourceError(`${searchLabel} search failed: ${lastError}`);
    return candidates.map(({ raw, score, resolvedAlbumName }) =>
      albumResult(raw.release, resolvedAlbumName, album.artist || context.artistName, score),
    );
  }

  return {
    id,
    staging: id,
    manualInput: { label: "Search text", placeholder: "Artist and album" },
    albums: {
      search,
      async manualSearch(album, track, input?: string) {
        const query = input || buildUsenetSearchQueries(track)[0];
        if (!query) throw new DownloadSourceError("Type a search text for this track");
        const releases = tidarr
          ? await getDownloadClient("tidarr").search(query)
          : await prowlarrClient.search(query, { limit: MANUAL_RESULTS });
        return releases.map((release) =>
          albumResult(release, null, album.artist || track.artistName, 0),
        );
      },
      async download({ result, directory }) {
        const parsed = v.safeParse(releaseData, result.data);
        if (!parsed.success) throw new DownloadSourceError("No Usenet release URL available");
        const release = parsed.output;
        const indexerClient = tidarr
          ? null
          : prowlarrClient.getIndexerDownloadClient(release.indexerId);
        const client = tidarr ? getDownloadClient("tidarr") : getUsenetClient(indexerClient);
        if (indexerClient && !client.isConfigured())
          throw new DownloadSourceError(`${client.name} is not set up`);
        try {
          const nzb = tidarr
            ? await getDownloadClient("tidarr").fetchNzb(release.guid)
            : await prowlarrClient.downloadNzb(release.downloadUrl, release);
          const { nzbId } = await client.appendNzb({
            name: release.title,
            content: nzb,
            dupeKey: `aurral-${path.basename(directory)}`,
            dupeScore: release.score ?? 0,
          });
          return { pending: `${client.key}:${nzbId}` };
        } catch (error) {
          logger.warn("usenet", "Usenet release could not be sent to the download client", {
            client: client.key,
            releaseTitle: release.title,
            error: failure(error),
          });
          throw new DownloadSourceError(failure(error));
        }
      },
    },
    // A queued, paused, slow, or post-processing download keeps waiting like
    // it would in Lidarr. One that left both the queue and the history is
    // gone, read twice because a download moves from one to the other.
    async status({ id: pendingId, directory }) {
      const { client, nzbId } = pendingDownload(pendingId);
      let item: HistoryItem | null = await client.getHistoryItem(nzbId);
      if (!item) {
        if (await client.getQueueItem(nzbId)) return { done: false };
        item = await client.getHistoryItem(nzbId);
        if (!item)
          throw new DownloadUnlistedError(`The ${label} download left the download client`);
      }
      const state = historyState(item);
      if (state === "pending") return { done: false };
      if (state === "failed")
        throw new Failed(`${label} download failed: ${item.Status || item.status || "failed"}`);
      const files = await handOver(item, client.key, directory);
      if (client.key !== "sabnzbd") {
        await client
          .deleteHistoryItem(nzbId, { deleteFiles: true, historyItem: item })
          .catch((error: unknown) =>
            logger.warn("usenet", `Could not remove the ${client.key} history item`, {
              nzbId,
              reason: failure(error),
            }),
          );
      }
      if (files === 0)
        throw new DownloadSourceError(`${label} download completed without audio files`);
      return { done: true };
    },
    // A download is in flight while its client's queue lists it. One that
    // left the queue finished, failed or is post-processing, and `status`
    // tells which. A client that can't be listed names none of its downloads.
    async inFlight(ids) {
      const clientKey = (id: string) => id.slice(0, Math.max(0, id.indexOf(":")));
      const byClient = Map.groupBy(
        ids.filter((id) => clientKey(id) === "tidarr" || isUsenetClientKey(clientKey(id))),
        clientKey,
      );
      const named = await Promise.all(
        [...byClient].map(async ([key, group]) => {
          const queued = await getUsenetClient(key)
            .queued()
            .catch(() => new Map<string, number | null>());
          return group.flatMap((id) => {
            const nzbId = id.slice(key.length + 1);
            return queued.has(nzbId) ? [[id, queued.get(nzbId) ?? null] as const] : [];
          });
        }),
      );
      return new Map(named.flat());
    },
    cleanupCompleted(pendingId) {
      if (!pendingId.startsWith("sabnzbd:")) return undefined;
      return async (canDelete) => {
        const { client, nzbId } = pendingDownload(pendingId);
        const item = await client.getHistoryItem(nzbId);
        if (item && historyState(item) === "success") {
          if (
            !(await client.deleteHistoryItem(nzbId, {
              deleteFiles: true,
              historyItem: item,
              canDelete,
            }))
          ) {
            throw new Error("SABnzbd did not confirm removal of the completed download");
          }
        }
      };
    },
    // Cancellation without a verified import or an explicit rejection keeps
    // completed SABnzbd downloads available for recovery.
    // Removal counts only once the client confirms it or no longer lists it.
    async discard(pendingId) {
      const { client, nzbId } = pendingDownload(pendingId);
      if (!client.isConfigured()) throw new Error(`${client.name} is not configured`);
      if (!(await client.deleteQueueItem(nzbId)) && (await client.getQueueItem(nzbId)))
        throw new Error(`${client.name} did not confirm item removal`);
      if (
        client.key !== "sabnzbd" &&
        !(await client.deleteHistoryItem(nzbId, { deleteFiles: true })) &&
        (await client.getHistoryItem(nzbId))
      )
        throw new Error(`${client.name} did not confirm item removal`);
    },
  } satisfies DownloadSource;
}

type UsenetAlbumResult = {
  id: string;
  title: string;
  artist: string;
  trackCount: number | null;
  size?: number | null;
  indexer?: string | null;
  format?: string | null;
  qualityTier?: string | null;
  data: {
    guid: string | null;
    title: string;
    downloadUrl: string;
    indexerId: number | null;
    indexer: string | null;
    score: number;
  };
};

function tierFormatName(tier: string | null) {
  return tier ? (tier.split("-")[0]?.toUpperCase() ?? null) : null;
}

function releaseDataPayload(release: UsenetRelease, title: string, score: number) {
  return {
    guid: release.guid ?? null,
    title,
    downloadUrl: release.downloadUrl ?? "",
    indexerId: release.indexerId ?? null,
    indexer: release.indexer ?? null,
    score,
  };
}

function albumResult(
  release: UsenetRelease,
  album: string | null,
  artist: string | null | undefined,
  score: number,
): UsenetAlbumResult {
  const title = String(release.title || "").trim();
  const tier = classifyAdvertisedQuality(title);
  const data = releaseDataPayload(release, title, score);
  return {
    id: releaseIdentity(release.guid) || data.downloadUrl || title,
    title: album || title,
    artist: String(artist || "").trim() || title,
    trackCount: release.tracks ?? null,
    size: release.size ?? null,
    indexer: data.indexer,
    format: tierFormatName(tier),
    qualityTier: tier,
    data,
  };
}

export const usenetSource = nzbSource("usenet");
export const tidarrSource = nzbSource("tidarr");

const legacyStep = v.looseObject({
  phase: v.string(),
  nzbId: v.nullish(v.union([v.string(), v.number()])),
  downloadClient: v.nullish(v.string()),
  manualDownloadClient: v.nullish(v.string()),
  candidates: v.nullish(v.array(v.looseObject({ raw: v.unknown() }))),
});

// A step queued before Usenet used the download source contract searches
// again, and the download it started leaves the client.
export async function removeLegacyUsenetDownload(payload: unknown) {
  const step = v.safeParse(legacyStep, payload);
  if (!step.success || step.output.phase === "search") return false;
  const { nzbId, candidates } = step.output;
  const releases = (candidates ?? []).some(
    ({ raw }) => typeof raw === "object" && raw !== null && "release" in raw,
  );
  if (nzbId == null && !releases) return false;
  if (nzbId != null) {
    const client = getUsenetClient(
      step.output.downloadClient || step.output.manualDownloadClient || null,
    );
    for (const remove of [
      () => client.deleteQueueItem(nzbId),
      () => client.deleteHistoryItem(nzbId, { deleteFiles: true }),
    ])
      await remove().catch((error: unknown) =>
        logger.warn("usenet", "Could not remove a download started before an update", {
          nzbId,
          reason: failure(error),
        }),
      );
  }
  return true;
}
