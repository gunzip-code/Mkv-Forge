<div align="center">
  <img src="app/static/img/app-icon.svg" alt="MKV Forge Logo" width="96" height="96" />

  # MKV Forge

  **The friendly, self-hosted media workshop for your movie & TV library.**  
  Fix surround sound, clean up messy titles, build chapters, and manage subtitles right from your phone or computer—with zero video quality loss.

  <p>
    <a href="https://buymeacoffee.com/cranbear" target="_blank">
      <img src="https://cdn.buymeacoffee.com/buttons/v2/default-yellow.png" alt="Buy Me A Coffee" height="42" />
    </a>
  </p>
</div>

<p align="center">
  <img src="docs/screenshots/dashboard-responsive.png" alt="MKV Forge Dashboard on Desktop and Mobile" width="94%" />
</p>

---

## Why MKV Forge?

If you watch movies or TV shows on **Plex, Jellyfin, Emby, Infuse, or a TV/Soundbar**, you have probably run into these everyday headaches:

* **"Why is my surround sound playing in stereo (or silent)?"** — Many downloaded or ripped movies use **AAC 5.1**, **DTS**, or **TrueHD** audio that most TVs and soundbars cannot play natively. They need **Dolby Digital Plus (`EAC3`)** or **Dolby Digital (`AC3`)**.
* **"Why does my TV show an ugly title like `Movie.2025.1080p.WEB-DL.x265-GROUP`?"** — Media files often hide messy release tags inside their internal metadata that override your clean filenames.
* **"Why does Plex or Jellyfin pick the wrong audio language?"** — Audio and subtitle tracks are often left untagged as **`und` (Undefined)** or set to the wrong default track.
* **"I just want to add a subtitle file or drop 10 languages I don't speak"** — Without opening a complicated desktop program, re-encoding the video, or typing command-line flags.

**MKV Forge** is a modern, self-hosted web UI powered by **MKVToolNix** and **FFmpeg**. It runs on your home server or NAS and works just as smoothly on your **phone** as it does on your **desktop**. Because it **never re-encodes your video**, there is **zero video quality loss** and movies finish processing in seconds.

### How Is It Different?
* **vs. Tdarr / Unmanic:** Those are automated background transcoding pipelines. MKV Forge is a fast, hands-on workshop—no video re-encoding, no surprise changes, and you preview everything before running.
* **vs. Desktop MKVToolNix GUI (or VNC containers):** Built natively for your browser and phone—with instant `<1s` header/tag/chapter/cover-art edits, a visual chapter scene picker, and one-click surround sound conversion.

---

## Visual Tour & Features

### 1. Instant Library Health Dashboard (Web & Mobile)
See your entire collection at a glance *(shown above)*—how much storage is used by video format (`HEVC`, `H.264`, `AV1`) or resolution (`4K`, `1080p`), what audio formats, channels, and languages your library has, and which files need attention. Tap any card, chart slice, or tag (`Needs Conversion`, `Extra Metadata`, `Untagged Audio (und)`, `No Subs`) to jump straight to those files.

---

### 2. Built-In Library Explorer, File Info & Integrity Checks
Browse your folders directly in the browser without copying files back and forth:
* **List View & Cover-Art Grid View:** Check resolution, video format, audio tracks, and subtitle counts at a glance, or switch to **Grid View** to browse movies and folders as cover-art tiles.
* **Accurate Media Info:** Tap any file's info view to see what's actually inside—including **Dolby Atmos**, **DTS:X**, **HDR10+**, **Dolby Vision**, track sizes, embedded posters, and sidecar `.srt` subtitles.
* **Verify Broken Downloads:** Run a **Quick Check** (fast container scan) or **Deep Decode** check on any file or selection to catch corrupt downloads before movie night.
* **Full File Manager:** Create folders and **Rename, Copy, Move, Duplicate, or Delete** files right from your browser or phone.

<p align="center">
  <img src="docs/screenshots/library-explorer.png" alt="MKV Forge Library Explorer" width="92%" />
</p>

---

### 3. All-in-One File Editor, Instant Edits & Audio Converter
Open any `.mkv` or `.mp4` file to fix audio, subtitles, metadata, and artwork in one place:
* **Instant Edits (<1 Second):** Changing titles, languages (including regional tags like Latin American Spanish or Brazilian Portuguese), default/forced/commentary/SDH flags, chapters, tags, or cover art updates `.mkv` files **in place in under a second**—even on a 50 GB 4K movie, and even when moving a file with **Save As + Delete original**.
* **One-Click Surround Sound Fixes:** Click **`+ Add / Convert`** to add a compatible **Dolby Digital Plus (`E-AC-3`)**, **Dolby Digital (`AC-3`)**, **AAC**, **Opus**, or **FLAC** track matched to your TV, soundbar, or receiver. Keep the original track alongside it or replace it automatically.
* **Subtitles, Cover Art & Cleanup:** Toggle or reorder tracks, tap **`Smart fill all`** for clean track names, convert styled `.ass`/`.vtt` subtitles to universal `.srt`, extract embedded subtitles to sidecar `.srt` files, or add/replace embedded cover art (`cover.jpg`) and fonts with live thumbnail previews.
* **Safe Output Choices & Command Preview:** Choose **Keep Both** (leaves your original untouched), **Replace Original**, or **Save As…** (with optional move/delete original). Power users can also inspect the exact `mkvpropedit` / `mkvmerge` / `ffmpeg` commands live under **Advanced Settings** before running.

<p align="center">
  <img src="docs/screenshots/file-editor.png" alt="MKV Forge File Editor and Audio Converter" width="92%" />
</p>

---

### 4. Visual Chapter Editor & Scene Picker
Add or fix chapters on movies that don't have them—no guessing timestamps by hand:
* **Tap-to-Preview Timeline:** Tap anywhere on the movie timeline to preview frames (`-15s` / selected / `+15s`), fine-tune to the exact second, and label chapters with one-tap chips (`Intro`, `Opening`, `Intermission`, `Song`, `Credits`).
* **Scan Scenes Grid:** Generate a visual contact sheet across the whole movie (`12`, `24`, or `40` frames) and tap the scenes you want to turn into chapters.
* **Quick Skip & Text / Import:** Drop automatic chapters every 5, 10, or 15 minutes, or open **Text / Import** to edit existing chapters as plain text, copy them out, or import YouTube timestamps, OGG `.txt`, Matroska `.xml`, or `.csv` files.

<p align="center">
  <img src="docs/screenshots/chapter-generator.png" alt="MKV Forge Visual Chapter Editor, Scan Scenes Grid, and Text Import" width="92%" />
</p>

---

### 5. Built-In Speaker & Surround Sound Test Generator
Not sure if your TV, soundbar, or receiver actually plays **Dolby Digital Plus 5.1**, **Lossless 7.1**, or **AAC 5.1**? Generate a short speaker-by-speaker test clip right into your library folder and play it on your TV to verify every channel before converting your movies.

<p align="center">
  <img src="docs/screenshots/audio-test-generator.png" alt="MKV Forge Speaker and Audio Test Generator" width="92%" />
</p>

---

### 6. Personalization, Sound Profile & Batch Processing
Set up MKV Forge once to fit your home setup:
* **Batch Processing & Saved Rules:** Select an entire TV season or folder, apply a saved template (like keeping English tracks, adding Dolby Digital Plus 5.1, and stripping release tags), preview what will change on every file, and let the queue run automatically.
* **Household Sound Profile:** Pick your playback setup once (TV Speakers, HDMI ARC Soundbar, Optical Receiver, or eARC 7.1 AVR) so MKV Forge highlights only the files that actually need audio conversion.
* **Clean, Customizable Interface:** Dark, Light, or System theme with custom accent colors, adjustable text size, cover-art tiles, optional **Local Sign-In** with API keys, and automatic background cleanup.

<p align="center">
  <img src="docs/screenshots/settings.png" alt="MKV Forge Settings and Appearance Customization" width="92%" />
</p>

---

## Quick Start with Docker

No coding or manual building required—**MKV Forge** runs as a single, 100% offline Docker container (`linux/amd64` and `linux/arm64` for PCs, NAS devices, and Raspberry Pi / Apple Silicon).

### Option 1: Docker Compose (Recommended)

1. Create a `docker-compose.yml` file and point `/path/to/your/media` to your movie/TV folder:

```yaml
services:
  mkv-forge:
    image: ghcr.io/manswis/mkv-forge:latest
    container_name: mkv-forge
    restart: unless-stopped
    ports:
      - "7788:7788"
    environment:
      PUID: "1000"
      PGID: "1000"
      UMASK: "022"
      TZ: "America/Toronto"
    volumes:
      - ./data:/app/data:rw
      - /path/to/your/media:/storage:rw
```

2. Start MKV Forge:

```bash
docker compose up -d
```

3. Open **`http://localhost:7788`** (or `http://<your-server-ip>:7788`) in your browser and follow the quick 3-step welcome setup.

<details>
<summary><strong>Multiple Media Drives &amp; SSD-Friendly Temp Folder (RAM <code>tmpfs</code> / Scratch Mount)</strong></summary>

<br/>

You can mount multiple host drives or folders as separate subfolders inside `/storage`, and optionally route Stage 1 temporary audio files to **RAM (`tmpfs`)** or an **HDD scratch mount** to protect SSD lifespan:

```yaml
services:
  mkv-forge:
    image: ghcr.io/manswis/mkv-forge:latest
    container_name: mkv-forge
    restart: unless-stopped
    ports:
      - "7788:7788"
    environment:
      PUID: "1000"
      PGID: "1000"
      UMASK: "022"
      TZ: "America/Toronto"
      # Optional: unlocks "Custom Docker Scratch Mount" in Settings
      MKVFORGE_SCRATCH_DIR: "/scratch"
    volumes:
      - ./data:/app/data:rw
      # Mount multiple drives/folders as subfolders inside /storage
      - /mnt/hdd1/movies:/storage/movies:rw
      - /mnt/hdd2/tv:/storage/tv:rw
      - /mnt/nas/anime:/storage/anime:ro        # read-only also works (use Save As to a writable folder)
      # Optional: dedicated HDD or SSD mount for Stage 1 FFmpeg temp audio
      - /mnt/hdd2/mkvforge-scratch:/scratch:rw
    # Optional: keep /tmp in RAM for zero SSD & HDD wear on Stage 1 audio
    tmpfs:
      - /tmp:size=4g
```

**Good to know:**
* **Mounting subfolders:** When mounting subfolders like `/storage/movies` and `/storage/tv`, omit a separate `- /host:/storage` line—Docker creates `/storage` automatically. Always store and save files inside your mounted subfolders.
* **Protecting your SSD:** In **Settings → Processing & Performance → Stage 1 Scratch Directory**, pick **Container `/tmp`** (shows **`RAM (tmpfs) · Zero SSD wear`** when `tmpfs` is mounted), **Storage Temp Folder** (pick any subfolder inside `/storage`, automatically hidden from library scans), or **Custom Docker Scratch Mount** (`MKVFORGE_SCRATCH_DIR`).
* **Why Stage 2 stays on `/storage`:** Final MKV remuxing always stages on the destination drive so replacing files stays instant and avoids writing the full movie twice.

</details>

---

### Option 2: Docker CLI (`docker run`)

```bash
docker run -d \
  --name mkv-forge \
  --restart unless-stopped \
  -p 7788:7788 \
  -e PUID=1000 \
  -e PGID=1000 \
  -e UMASK=022 \
  -e TZ=America/Toronto \
  -v "$(pwd)/data:/app/data:rw" \
  -v "/path/to/your/media:/storage:rw" \
  ghcr.io/manswis/mkv-forge:latest
```

---

### Image Release Channels

| Channel Tag | Image Reference | When It Updates | Who Should Use It |
| :--- | :--- | :--- | :--- |
| **`:latest` (Stable)** | `ghcr.io/manswis/mkv-forge:latest`<br/>*(or `manswis/mkv-forge:latest`)* | **Only on tagged releases** (`v*.*.*`, e.g. `v1.0.2`) | Recommended for daily home server / NAS users who want tested, stable releases. |
| **`:nightly` / `:beta`** | `ghcr.io/manswis/mkv-forge:nightly`<br/>`ghcr.io/manswis/mkv-forge:beta` | **Every commit pushed to `main`** | Users who want the newest features and fixes immediately as they land on `main`. |
| **`:<version>` (Pinned)** | `ghcr.io/manswis/mkv-forge:1.0.2` | Immutable version tag | Users who prefer pinning an exact release version. |

<details>
<summary><strong>Build from Source (Local Development)</strong></summary>

```bash
git clone https://github.com/manswis/Mkv-Forge.git
cd Mkv-Forge
docker build -t mkv-forge:local .
```

</details>

---

## Configuration (Environment Variables)

Everything works out of the box with default settings. Expand the guide below only if you want to customize file permissions, network drive watching (NFS/SMB), or external USB drive sleep behavior.

<details>
<summary><strong>View Environment Variables &amp; Network / USB Drive Watch Modes</strong></summary>

<br/>

| Variable | Default | Required? | What It Does |
| :--- | :--- | :---: | :--- |
| `PUID` / `PGID` | `1000` / `1000` | Optional | Linux user & group ID so created `.mkv` files match your NAS/host permissions. |
| `UMASK` | `022` | Optional | File creation permission mask inside `/storage`. |
| `TZ` | `UTC` | Recommended | Your local timezone for logs, timestamps, and scheduled maintenance. |
| `MKVFORGE_WATCH_MODE` | `watch` | Optional | How MKV Forge detects new or modified files (`watch`, `poll`, or `off`). See table below. |
| `MKVFORGE_WATCH_DEBOUNCE_SEC` | `8` | Optional | Quiet window (seconds, `0.05`–`300`) to wait after a file finishes copying before scanning it. |
| `MKVFORGE_SCAN_INTERVAL_MIN` | `0` | Optional | Periodic background scan interval in minutes (`0` = disabled, max `10080` / 7 days). |
| `MKVFORGE_STORAGE_DIR` | `/storage` | Optional | Container path where your media library is mounted. Only change if you mount your media to a custom path other than `/storage`. |
| `MKVFORGE_DATA_DIR` | `/app/data` | Optional | Container path for the SQLite cache database (`mkvforge.db`), thumbnails, and temporary uploads. |
| `MKVFORGE_SCRATCH_DIR` | *(unset)* | Optional | Container path for a dedicated Stage 1 FFmpeg temp audio mount (unlocks **Custom Docker Scratch Mount** in Settings). |
| `MKVFORGE_LOG_LEVEL` | `INFO` | Optional | Application log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`). |

### Choosing the Right `MKVFORGE_WATCH_MODE`

| Mode | Default? | How It Works | Best For |
| :--- | :---: | :--- | :--- |
| **`watch`** | **Yes** | Listens to instant OS file events (`inotify` on Linux) with zero idle disk activity. | Local SSDs/HDDs, direct USB drives on the host, or local ZFS/RAID/Unraid arrays. |
| **`poll`** | No | Checks `/storage` every `2` seconds to detect changes over network mounts. | Remote network shares (**NFS**, **SMB/CIFS**, or **rclone**) mounted from a separate NAS. |
| **`off`** | No | Turns off background file watching completely; scans only happen when you click **Scan** or browse a folder. | External USB spinning hard drives that you want to spin down and sleep when idle. |

</details>

---

## Dashboard Integrations & API Keys

MKV Forge includes a built-in JSON API for homelab dashboards (like [Homepage](https://gethomepage.dev/), Dashy, or Heimdall).

<details>
<summary><strong>View API Key Setup &amp; Homepage (gethomepage.dev) Widget Snippet</strong></summary>

<br/>

### Generating an API Key
If **Local Sign-In** is enabled:
1. Open **Settings (⚙️) → Account & Sign-In**.
2. Under **API Keys & Integrations**, enter a name (e.g., `Homepage`) and click **+ Generate New Key**.
3. Copy the key (`mkv_...`) and pass it via `x-api-key: mkv_your_key_here` or `Authorization: Bearer mkv_your_key_here`. *(In passwordless Anonymous mode, no API key is required.)*

### Homepage (`services.yaml`) Example

```yaml
    - MKV Forge:
        icon: mkvtoolnix.png
        href: http://mkv-forge.lab
        description: Media Workshop & Dolby Converter
        ping: http://mkv-forge:7788/api/health
        widget:
          type: customapi
          url: http://mkv-forge:7788/api/dashboard
          headers:
            x-api-key: "mkv_your_generated_api_key_here"
          showStats: true
          mappings:
            - field: stats.total_files
              label: Movies & Shows
              format: number
            - field: stats.needs_conversion
              label: Needs Conversion
              format: number
            - field: stats.has_metadata
              label: Extra Metadata
              format: number
            - field: stats.untagged_audio
              label: Untagged Audio
              format: number
```

</details>

---

## Development Transparency

MKV Forge is built with LLM assistance. I design the architecture and features, manually review the code, and test changes against my own media library—backed by an automated suite of 1,300+ unit and integration tests. Everything is open-source, so you can inspect the code or build the Docker image yourself.

## Privacy

MKV Forge runs completely offline with zero telemetry and makes no outbound network calls at runtime. You can verify this in the source or run the container without internet egress (for example, behind a firewall blocking outbound traffic or on an `internal: true` Docker network behind your reverse proxy).

---

## Legal & Liability Disclaimer

**MKV Forge** is open-source software distributed under the **MIT License**.

By downloading, installing, running, containerizing, or interacting with MKV Forge, you expressly acknowledge and agree to the following terms:

1. **"AS IS" & Express Warranty Disclaimer:** The software is provided "AS IS" and "AS AVAILABLE", without warranties of any kind (express, implied, statutory, or otherwise), including but not limited to the implied warranties of merchantability, fitness for a particular purpose, non-infringement, quiet enjoyment, or uninterrupted operation.
2. **Developer Zero-Liability & Absolute Hold Harmless:** In no event shall the author (**Manoj Biswas**) or any contributors be liable under any legal theory (contract, tort, strict liability, negligence, breach of statutory duty, or otherwise) for any direct, indirect, incidental, punitive, special, consequential, or exemplary damages—including, without limitation, corruption, truncation, overwrite, or permanent loss of media files, hardware failure, disk corruption, filesystem errors, or media server downtime.
3. **Deemed Consent by Continued Use:** Your continued use, deployment, or hosting of this software constitutes full and binding legal acceptance of these terms. If you do not accept these terms, you must immediately cease all use and delete all copies of the software and images.
4. **No Litigation & Covenant Not to Sue:** You irrevocably covenant that you will not initiate, maintain, or participate in any lawsuit, arbitration, claim, or class-action litigation against the author in any jurisdiction worldwide.
5. **Sole User Responsibility for Backups:** Media processing operations (including "Replace Original" and in-place deletions) modify files on disk. The user bears sole responsibility for maintaining independent, verified backups of all original media prior to remuxing or converting audio.
6. **100% Offline & Private:** MKV Forge contains zero telemetry, zero analytics, zero external tracking, and zero remote cloud connectivity. All processing executes locally on your private machine or server.
7. **Trademarks, Non-Affiliation & Codec Patent Notice:** "Dolby", "Dolby Digital", "Dolby Digital Plus", "Dolby TrueHD", "Dolby Atmos", and "Dolby Vision" are trademarks or registered trademarks of Dolby Laboratories Licensing Corporation. "DTS" and "DTS-HD" are registered trademarks of DTS, Inc. (Xperi Inc.). "HDMI" is a registered trademark of HDMI Licensing Administrator, Inc. "Plex", "Jellyfin", "Emby", and "Infuse" are trademarks of their respective owners. All third-party trademarks, service marks, trade names, and format names referenced in MKV Forge or its documentation are the property of their respective owners and are used strictly for nominative, descriptive, and technical interoperability identification. **MKV Forge is an independent open-source project and is not affiliated with, endorsed by, certified by, sponsored by, or licensed by Dolby Laboratories, DTS, Inc., or any other trademark holder.** Audio transcoding and container muxing are performed by external open-source packages (`FFmpeg` and `MKVToolNix`) in the user's local environment; this software does not grant any third-party patent or trademark licenses.

---

## Support the Project

If **MKV Forge** saves you time managing your media library, consider supporting its development:

<a href="https://buymeacoffee.com/cranbear" target="_blank">
  <img src="https://cdn.buymeacoffee.com/buttons/v2/default-yellow.png" alt="Buy Me A Coffee" height="42" />
</a>
