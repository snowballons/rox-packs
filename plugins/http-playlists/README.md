# Rox HTTP & Playlists Plugin (Rust)

Native source plugin for the Rox music player. It plays direct HTTP/HTTPS
audio files and M3U playlists. The plugin hands rox container bytes, and rox
decodes them with its own decoder.

## Install from a release

1. Download `snowballons-http-playlists.roxp` from the GitHub Releases page
   and install it in Rox with **Install** on the Plugins page, or from the
   add-ons listing at <https://rox.snowballons.com>.
2. Or download the archive for your platform:

   | Platform | Archive | Binary in `bin/` |
   | --- | --- | --- |
   | Linux x86_64 | `http-playlists-linux-x86_64.tar.gz` | `http-playlists` |
   | Linux aarch64 | `http-playlists-linux-aarch64.tar.gz` | `http-playlists-linux-aarch64` |
   | Windows x86_64 | `http-playlists-windows-x86_64.zip` | `http-playlists.exe` |
   | macOS x86_64 | `http-playlists-macos-x86_64.tar.gz` | `http-playlists-macos-x86_64` |
   | macOS aarch64 | `http-playlists-macos-aarch64.tar.gz` | `http-playlists-macos-aarch64` |

3. Extract the `snowballons-http-playlists` folder.
4. Place it at the Rox plugin path for this OS:
   - Linux: `~/.local/share/rox/plugins/snowballons-http-playlists`
   - macOS: `~/Library/Application Support/rox/plugins/snowballons-http-playlists`
   - Windows: `%APPDATA%\rox\plugins\snowballons-http-playlists`
   - The folder name must match the manifest id `snowballons-http-playlists`.
   - Keep the binary in `bin/` executable (`chmod +x` on Unix).
5. In Rox: Settings > Plugins > switch the plugin on and approve the trust
   card.

The Linux builds are static musl binaries, so they also work inside the Flatpak
sandbox.

## Build locally

From the `rox-packs` root:

```bash
./build-plugin.sh http-playlists
```

That runs `cargo build --release --offline` for the `http-playlists` crate and
copies the binary to `plugins/http-playlists/bin/http-playlists`.

GitHub Actions builds and publishes all five release archives and
`snowballons-http-playlists.roxp` from tags that start with
`http-playlists-v` (for example `http-playlists-v0.1.0`). The tag must match
the version in `crates/http-playlists/Cargo.toml` and
`plugins/http-playlists/plugin.json`. Tags that start with `v` (for example
`v2.0.1`) still release the podcast plugin.

## Use

Add a source from the plugin's menu in Rox:

- **Add URL or Playlist** with a direct HTTP/HTTPS audio link or an M3U
  playlist link.
- **Add Local Playlist** with an `.m3u` or `.m3u8` file from the **Playlist
  Folder** set in the plugin settings. The action lists the playlist files
  in that folder. Local playlists keep HTTP and HTTPS entries and skip other
  entries. Rox refreshes them from the file on sync.
- A direct file becomes a track at the top level.
- A playlist becomes a collection node. Its entries become tracks, and Rox
  refreshes it on sync.
- Adding the same URL or local file again replaces the stored source.
- **Remove** on the menu of a direct track or a playlist deletes that stored
  source. **Remove** on a track inside a playlist removes that entry from the
  stored copy. Sync reads the playlist again and can bring a playlist track
  back. Edit a local `.m3u` file to remove its entries for good.
- A playlist entry or direct track that Rox cannot decode shows an error.

Use **Open in Browser** or **Copy Link** on a track or playlist to get its URL.

## Data

All state lives under the `data_dir` Rox passes in `hello`, in
`sources.json`. Local playlist sources store the file path and their entries
there. The plugin reads the chosen Playlist Folder and writes nothing to it.
The plugin never writes inside its own folder. Use **Remove** on a track or
playlist to delete it, or edit `sources.json` while the plugin is off.

## Settings

| Setting | Description | Default |
| --- | --- | --- |
| User Agent | HTTP `User-Agent` header sent for playlist and audio requests | `RoxHttpPlaylistsPlugin/0.1.0 (+https://github.com/zealsprince/rox)` |
| Playlist Folder | Folder with local `.m3u` files, picked with the folder browser | none |

## Supported containers

Only containers Rox can decode are accepted:

- MP3, raw ADTS AAC
- Ogg, including Opus
- WAV, AIFF, CAF
- MP4/M4A/M4B/M4V/MOV, Matroska/WebM
- Video files in these containers play as audio. Rox picks the audio track
  and ignores the picture.
- Unknown extensions, types, and video types are passed to Rox to sniff.

FLAC, WMA, APE, WavPack, ALAC, and other unsupported containers are rejected
with a clear error.

## Limitations

- No HLS or DASH. An M3U8 file with `#EXT-X-` tags is rejected as
  `HLS not supported`.
- Local `.m3u` files come only from the Playlist Folder setting. The plugin
  skips relative entries and non-HTTP entries in them.
- No recursive playlists. An entry that is itself an M3U URL fails on play.
- No transcoding. The plugin serves the original bytes.
- Direct file durations are unknown unless `#EXTINF` gives one; Rox reads the
  duration from the container.
- A server that ignores Range requests at a non-zero offset makes the plugin
  re-download and discard the prefix, up to 8 MiB per read. A larger offset
  ends the track with an error.
- The plugin reads audio with Range requests. It does not keep a temp file or
  full download.
- Playlists are paged at 100 tracks per page. Rox stops a sync after 2000
  pages (200,000 entries).
- Request timeouts are 8 s, under the Rox open, read, and action limits.
