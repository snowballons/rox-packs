# Rox Podcasts Plugin (Rust)

Native source plugin for the Rox music player. It brings podcasts into the
library: browse, search, subscribe, sync, and stream episodes from Apple's
podcast directory and publisher RSS feeds.

This is the Rust rewrite of the Python plugin. It keeps the same show keys
and episode keys. Version 2.0.0 uses a new sync token, so Rox runs one full
resync after the upgrade. Version 2.0.1 moves the manifest id to
`snowballons-podcast` for the add-ons listing.

## Install

Download `snowballons-podcast.roxp` from the [GitHub Releases page](https://github.com/snowballons/rox-packs/releases) and install it in Rox with **Install** on the Plugins page, or from the add-ons listing at <https://rox.snowballons.com>.

The package includes native builds for Linux x86_64/aarch64 (static musl),
macOS x86_64/aarch64, and Windows x86_64. The Linux builds work inside the
Flatpak sandbox, and the plugin does not need a host Python install.

If you upgraded from the older Python plugin, approve the new trust card in
Settings > Plugins and remove the old `podcast` plugin folder if it is still
listed. Then run one library resync.

## Build locally

From the `rox-packs` root:

```bash
./build-plugin.sh
```

That runs `cargo build --release` for the podcast crate and copies the binary
to `plugins/podcast/bin/podcast`.

GitHub Actions builds all five native binaries and publishes
`snowballons-podcast.roxp` from tags that start with `v` (for example
`v2.0.1`). The tag must match the version in `crates/podcast/Cargo.toml` and
`plugins/podcast/plugin.json`.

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
