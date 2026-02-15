# TOOLS.md - Local Notes

Skills define _how_ tools work. This file is for _your_ specifics — the stuff that's unique to your setup.

## What Goes Here

Things like:

- Camera names and locations
- SSH hosts and aliases
- Preferred voices for TTS
- Speaker/room names
- Device nicknames
- Anything environment-specific

## Examples

```markdown
### Cameras

- living-room → Main area, 180° wide angle
- front-door → Entrance, motion-triggered

### SSH

- home-server → 192.168.1.100, user: admin

### TTS

- Preferred voice: "Nova" (warm, slightly British)
- Default speaker: Kitchen HomePod
```

## Why Separate?

Skills are shared. Your setup is yours. Keeping them apart means you can update skills without losing your notes, and share skills without leaking your infrastructure.

---

Add whatever helps you do your job. This is your cheat sheet.

## Messaging Ops: Slack -> BlueBubbles

- BlueBubbles attachment sends are not reliable in this setup unless iMessage Private API is explicitly enabled.
- Default behavior for file delivery to phone numbers: send plain text chunks, not attachments.

### File-to-Text Delivery Rule

When asked to send a local `.md` or `.txt` file to a phone number via BlueBubbles:

1. Read the file from the provided local path.
2. Convert/send as plain text (do not call `sendAttachment`).
3. Split into chunks of about 900-1200 characters, preferring paragraph boundaries.
4. Send a short intro first, then numbered chunks like `[1/N]`, `[2/N]`.
5. If total would exceed 20 chunks, ask for confirmation before sending all chunks.
6. If any chunk fails, stop and report the failed chunk number and error.

### Priority

- If user asks for "send the file", interpret as "send the file content as text chunks" for BlueBubbles in this environment.
- If both Slack and BlueBubbles are in play, allow cross-context send when policy permits and still follow chunking rules above.
