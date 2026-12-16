# Rox Podcasts Plugin (Rust)

Native source plugin for the Rox music player. It brings podcasts into the
library: browse, search, subscribe, sync, and stream episodes from Apple's
podcast directory and publisher RSS feeds.

This is the Rust rewrite of the Python plugin. It keeps the same plugin id,
show keys, and episode keys. Version 2.0.0 uses a new sync token, so Rox runs
one full resync after the upgrade.

## Install

1. Build the binary for this machine (see below).
2. Remove or archive the old plugin folder at
   `~/.local/share/rox/plugins/podcast`.
3. Copy this folder to `~/.local/share/rox/plugins/podcast`.
   The folder name must match the manifest id `podcast`.
4. Keep `bin/podcast` executable (`chmod +x`).
5. In Rox: Settings > Plugins > switch the plugin on and approve the trust
   card. The manifest changed from the Python entry to a native entry, so Rox
   asks for approval again.

## Build

From the `rox-packs` root:

```bash
./build-plugin.sh
```

That runs `cargo build --release --offline` for the podcast crate and copies
the binary to `plugins/podcast/bin/podcast`.

## Data

All state lives under the `data_dir` Rox passes in `hello`, in
`podcasts.db`. The plugin never writes inside its own folder.

## Settings

| Setting | Description | Default |
| --- | --- | --- |
| Top Charts Country | Two-letter ISO country code for charts (e.g. `us`, `gb`, `de`) | `us` |
| Max Episodes per Feed | Cap parsing at the newest N episodes | `300` |
| Include Trailers | Show trailer episodes in show listings | `false` |
