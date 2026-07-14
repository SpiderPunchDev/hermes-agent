---
name: hermes-discord-attachments
description: Use when sending or troubleshooting native Discord file/media attachments from Hermes, especially MEDIA directives, Markdown/doc files, Windows C:/ paths, repo-local files, or literal MEDIA text appearing instead of an attachment.
version: 1.0.0
author: SPHelper
license: MIT
metadata:
  hermes:
    tags: [hermes, discord, gateway, attachments, media, windows-paths]
    related_skills: [hermes-agent]
---

# Hermes Discord Attachments

## Overview

Discord attachments sent from a Hermes agent are not just normal text. Hermes scans final responses and `send_message` payloads for `MEDIA:` directives, extracts local paths, filters them through safe delivery roots, then asks the Discord adapter to upload those files as multipart attachments.

If a user sees literal `MEDIA:C:/...` text in Discord instead of a downloadable attachment, treat it as a Hermes Gateway media-delivery issue. Do **not** assume `MEDIA:<path>` is enough.

## When to Use

Load this skill whenever:

- The user asks to attach, upload, send, or deliver a file in Discord.
- You are about to include a `MEDIA:` directive in a Discord response.
- A file lives in a repo/workspace, temp directory, or arbitrary local path and needs to be posted to Discord.
- A previous Discord message showed literal `MEDIA:` text instead of a native attachment.
- The path is a Windows absolute path like `C:/Users/...`.

Also load `hermes-agent` for broader Gateway context if debugging platform delivery.

## Correct Pattern

### 1. Put the file under a Hermes-safe cache root

For documents/Markdown, copy the file into the active profile document cache before sending:

```text
C:/Users/<user>/AppData/Local/hermes/profiles/<profile>/cache/documents/<filename>
```

For this SPHelper profile, that is usually:

```text
C:/Users/SpiderPunchDev/AppData/Local/hermes/profiles/sphelper/cache/documents/<filename>
```

Avoid sending files directly from repo paths, random working directories, `Downloads`, or ad-hoc `profiles/<profile>/media_cache/` folders. Hermes may parse the `MEDIA:` directive but drop the file during `filter_media_delivery_paths`, causing literal `MEDIA:` text or no attachment.

### 2. Quote Windows paths in the MEDIA directive

Use:

```text
MEDIA:"C:/Users/SpiderPunchDev/AppData/Local/hermes/profiles/sphelper/cache/documents/file.md"
```

Do not use unquoted Windows drive-letter paths:

```text
MEDIA:C:/Users/SpiderPunchDev/.../file.md
```

Quoting avoids colon/path parsing issues and unquoted regex limitations.

### 3. Send the message

When using the `send_message` tool:

```text
Here is the file:

MEDIA:"C:/Users/SpiderPunchDev/AppData/Local/hermes/profiles/sphelper/cache/documents/file.md"
```

When responding directly in Discord, the same quoted `MEDIA:` directive can be used, but the path still must be under a safe delivery root.

## Verification Before Sending

When in doubt, verify extraction and safety filtering from the Hermes repo:

```bash
cd /c/Users/SpiderPunchDev/AppData/Local/hermes/hermes-agent
python - <<'PY'
from gateway.platforms.base import BasePlatformAdapter
p = 'C:/Users/SpiderPunchDev/AppData/Local/hermes/profiles/sphelper/cache/documents/file.md'
media, cleaned = BasePlatformAdapter.extract_media(f'MEDIA:"{p}"')
filtered = BasePlatformAdapter.filter_media_delivery_paths(media)
print('media:', media)
print('cleaned:', repr(cleaned))
print('safe:', bool(filtered), filtered)
PY
```

Expected: `safe: True` and a non-empty `filtered` list. If `filtered` is empty or logs `Skipping unsafe MEDIA directive path outside allowed roots`, move/copy the file to an allowed cache root and resend.

## Common Pitfalls

1. **Repo-local file path.** A file in the current project may be readable by file tools but still unsafe for Gateway upload. Copy it to `cache/documents/` first.

2. **Unquoted `C:/...` path.** Always use `MEDIA:"C:/..."` for Windows absolute paths.

3. **Assuming `send_message` success means attachment rendered.** The send tool can return success for the text message even if media was filtered earlier. If it matters, verify with Discord UI/user confirmation or message attachment metadata.

4. **Using `media_cache/` for documents.** Use the typed safe roots (`cache/documents/` for docs) rather than ad-hoc cache directories.

5. **Forgetting that this is Hermes-specific.** Native Discord attachments from Hermes depend on Gateway media extraction and filtering. Load this skill or `hermes-agent` before sending attachments.

## Verification Checklist

- [ ] File exists and is readable.
- [ ] File is copied under a Hermes-safe cache root, e.g. `cache/documents/` for `.md`/docs.
- [ ] `MEDIA:` directive quotes Windows paths.
- [ ] `BasePlatformAdapter.extract_media` finds the media path.
- [ ] `BasePlatformAdapter.filter_media_delivery_paths` returns a non-empty list.
- [ ] Final Discord message shows a native downloadable attachment, not literal `MEDIA:` text.
