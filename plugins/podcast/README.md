# Rox Podcasts Plugin (Rust)

Native source plugin for the Rox music player. It brings podcasts into the
library: browse, search, subscribe, sync, and stream episodes from Apple's
podcast directory and publisher RSS feeds.

This is the Rust rewrite of the Python plugin. It keeps the same plugin id,
show keys, and episode keys. Version 2.0.0 uses a new sync token, so Rox runs
one full resync after the upgrade.

## Install from a release

1. Download the archive for your platform from the GitHub Releases page:

   | Platform | Archive | Binary in `bin/` |
   | --- | --- | --- |
   | Linux x86_64 | `podcast-linux-x86_64.tar.gz` | `podcast` |
   | Linux aarch64 | `podcast-linux-aarch64.tar.gz` | `podcast-linux-aarch64` |
   | Windows x86_64 | `podcast-windows-x86_64.zip` | `podcast.exe` |
   | macOS x86_64 | `podcast-macos-x86_64.tar.gz` | `podcast-macos-x86_64` |
   | macOS aarch64 | `podcast-macos-aarch64.tar.gz` | `podcast-macos-aarch64` |

2. Extract the `podcast` folder.
3. Replace the old plugin folder at the Rox plugin path for this OS:
   - Linux: `~/.local/share/rox/plugins/podcast`
   - macOS: `~/Library/Application Support/rox/plugins/podcast`
   - Windows: `%APPDATA%\rox\plugins\podcast`
   - On Windows, switch the plugin off in Rox first. Windows cannot replace
     a running `.exe`.
   - The folder name must match the manifest id `podcast`.
   - Keep the binary in `bin/` executable (`chmod +x` on Unix).
4. In Rox: Settings > Plugins > switch the plugin on and approve the trust
   card. The manifest changed from the Python entry to a native entry, so Rox
   asks for approval again.
5. After the upgrade from the Python plugin, run one library resync.

The Linux builds are static musl binaries, so they also work inside the Flatpak
sandbox. The plugin does not need a host Python install.

## Build locally

From the `rox-packs` root:

```bash
./build-plugin.sh
```

That runs `cargo build --release` for the podcast crate and copies the binary
to `plugins/podcast/bin/podcast`.

GitHub Actions builds and publishes all five release archives from tags that
start with `v` (for example `v2.0.0`). The tag must match the version in
`crates/podcast/Cargo.toml` and `plugins/podcast/plugin.json`.

## Data

All state lives under the `data_dir` Rox passes in `hello`, in
`podcasts.db`. The plugin never writes inside its own folder.

## Settings

| Setting | Description | Default |
| --- | --- | --- |
| Top Charts Country | Two-letter ISO country code for charts (e.g. `us`, `gb`, `de`) | `us` |
| Max Episodes per Feed | Cap parsing at the newest N episodes | `300` |
| Include Trailers | Show trailer episodes in show listings | `false` |
| Download Folder | Folder for downloaded episodes. Empty uses the plugin data folder. | empty |
