# Upstream reconciliation, December 2026 (stage 1.5)

Base: `komu-v2.4.2508` (`9d4d4689`), extending stage 1 (`feat/upstream-2026-11`, `docs/komu-upstream-2026-11-backports.md`).
Audited upstream ranges:

- `d5215280..upstream/master` (`4081b05f`, 22 commits)
- `v2.4.2366..v2.4.2373` (`9f8cc818`, 7 hotfix/release commits)

## Picked upstream commits (adapted for single-user schema / Komu invariants)

| Upstream | Change | Notes |
|---|---|---|
| `7906096f` #2556 | Fast known-extension lookup in `ImageResponse.findFileNameStartingWith` | Avoids O(N) directory scans on cover lookups; `clearCachedImage` hardened to delete all matching variants (`<name>.*`) under ADR-0084 cover invalidation |
| `a4c19855` #2526 | Single-group-per-manga query in `HasDuplicateChaptersForMangaDataLoader` | Uses `count() > countDistinct()` with existing `inList` and `>= 0f` filter; no migration |
| `513310b2` #2460 | Virtual ZIP path resolution in `EpubFile.resolveZipPath` | Eliminates `File.canonicalPath` host filesystem syscalls for EPUB entries |
| `1dabd040` #2554 | Keep cached covers on backup restore unless manga is new or thumbnail URL changed | Evaluated inside the restore transaction; respects `keepLocalManga` and `null`. With `#2417` reconciled, only a new manga (id reuse) is cleared (`clearThumbnail` + post-commit invalidation); a changed URL bumps `thumbnailUrlLastFetched` and `Manga.supersedeThumbnail`, so the cover is refreshed, not deleted |
| `f3887782` #2417 | Keep the old cover until the new one has been downloaded | Reconciled with ADR-0084 instead of picked verbatim (upstream's `ImageResponse.refreshCachedImage` writes outside the publication gate). A details refresh never deletes a cover: an unchanged URL touches neither the cover nor `thumbnailUrlLastFetched` (Komu: upstream bumps it); a changed URL records it and calls `Manga.supersedeThumbnail`: under the gate stripe, now and again after commit, it bumps the generation and `CoverCacheWriter.markStale` dates both cached copies to the epoch (no delete), so a copy written in the same second as the change, or published by a fetch of the old URL before the commit, is still stale; it also drops the previous URL's refresh backoff. A cover older than `thumbnailUrlLastFetched` is refreshed on its next request by `CoverCacheWriter.refreshedIfStale`: identical bytes make it current, other bytes replace it through `CoverCacheWriter.save` (gate stripe + generation; a file of another format is removed in the same locked step); an error, non-200 or non-image body keeps and serves the cached file, with exponential backoff per manga, shared by both caches (1 min to 1 h, in memory, expired entries evicted first). A stale temporary copy promoted to the library cache keeps its date (`CoverCacheWriter.Cover.staleModified`), so it is refreshed once the source answers. Full-size verification ignores stale cached files (never a reference for the new URL). Applied to library and temporary caches, `MangaList.insertOrUpdate` (Komu: upstream still clears there) and backup restore. A `StubSource` (uninstalled extension) serves a current cached cover without a request; a stale one is refreshed with upstream's cache-miss request (shared client, stored URL) and kept on failure, so a restore before the extension is installed still brings its new cover |
| `9b8023cd` #2509 | Opaque 32-byte URL-safe token storage in `TemporaryFileStorage` (`v2.4.2372`) | Preserves `.tachibk` suffix and `Content-Disposition` filename; path confinement verified |
| `2f6ee936` #2566 | `org.bouncycastle:bcprov-jdk18on` `1.86 -> 1.87` | Verified Java 17 max major <= 61 |
| `d4acb739` #2562 | `ch.qos.logback:logback-classic` `1.6.6 -> 1.6.8` | Verified Java 17 max major <= 61 |
| `c360d6ce` #2563 | `io.github.oshai:kotlin-logging-jvm` `8.0.4 -> 8.0.7` | Verified Java 17 max major <= 61 |
| `e32afd22` #2565, `1b761e7c` #2426 | `dex2jar` `2.4.38 -> 2.4.39` + `org.ow2.asm:asm` `9.9.1 -> 9.11.1` | All ASM modules aligned to `9.11.1`; verified Java 17 max major <= 61 and dex2jar APK translation |
| `736597b3` #2547 | `io.mockk:mockk` `1.14.11 -> 1.14.12` | Test-only dependency |

## Skipped / Deferred upstream commits

| Upstream | Status | Rationale |
|---|---|---|
| `5f34c331` #2544, `4081b05f` #2575 | SKIP | Desktop KCEF DevTools boundary implementation; advertising `MULTI_PROFILE`/`CUSTOM_REQUEST_HEADERS` on iOS without `WKWebViewProvider`/ABI 8 support would crash extensions; `Looper` broad `catch(Throwable)` also deferred to avoid swallowing fatal JVM errors |
| `66132e45` #2559 | DEFER | Tied to upstream's in-place `android-jar:1.0.0` mutation (`8d4db059`); Komu pins `android-jar-1.0.0-7488b5cd` for reproducible builds |
| `586b0879` | SKIP | `android-jar-stable` blob differs from pinned `7488b5cd`; keep pinned build inputs |
| `d59ac816` #2514 | SKIP | Desktop KCEF remote WebView JPEG streaming only |
| `7d21825a` #2401, `f3d028b8` #2513 | SKIP | Komu embedded uses loopback-only + `EmbeddedSessionCapability` (no BasicAuth/login form/CORS) |
| `2f624178` #2573 (`apksig 9.5.2`) | DEFER | `compileOnly` in `AndroidCompat`, not packaged in fat JAR, outside active extension install path |
| `d40c7e2f` #2567 (`kotlinx-serialization 1.13.0`) | DEFER | Moves with Kotlin 2.4.21; Komu is on Kotlin 2.4.10 and Keiyoushi builds against 1.11 |
| `e4a7bc9b` #2548 (`jackson 3.3.0`) | DEFER | Javalin 7.2.4 pins Jackson 3.2.x |
| `6c851139` #2549 (`polyglot 25.5.5.0.3`) | DEFER | High Java 17 / OpenJ9 risk without qualification |
| `0829b842` / `438b0dcb` #2564, `94b913b1` #2545, `2a2e9444` #2569, `26c4db60`, `9f8cc818` | SKIP | Desktop Zulu 25 bundler, Gradle 9.9.2 wrapper, README client list, upstream release metadata |

## Komu-only additions

- `GET /api/v1/komu/sources/known` (`app.komu.sources.KnownSources`): every
  source the server can name for the user's manga, as `{id, name, lang,
  displayName, isInstalled, extPkgName, isNsfw}` with string ids, sorted by
  name, language, id. It reads `SourceTable` (with `ExtensionTable`; includes
  installed extensions whose JAR fails to load, which `/api/v1/source/list`
  skips) and, only for source ids a `MangaTable` row refers to and no installed
  record names, `ExtensionStoreSourceTable` (with `ExtensionStoreEntryTable`),
  so the answer never carries a repository's thousands of other listings.
  Blank names and names equal to the bare id are not names: such a record
  falls back to its store listing, or is omitted. The local source's
  `displayName` is its plain name. `isInstalled` is `ExtensionTable.isInstalled`, not a
  load attempt, so listing never loads extension JARs. Read-only: upstream
  `/api/v1/source/list` and GraphQL `SourceType` are unchanged; an older server
  answers 404. Behind the embedded capability handler like every route.
- `BackupSourceHandler.backup` names a source missing from `SourceTable`, or
  recorded there without a usable name, after its extension-store listing
  (`KnownSources.storeNames`) instead of `""`.

## Schema

No migration. The ledger stays at **71**.
