# Telegram Video Search (inline bot) - v3.0

Type `@yourbot some words` in any Telegram chat and pick a video. Results come from the channels/groups you add, as a list or a thumbnail grid.

## Scenes: find a moment, get the video at that time

Optional. Needs a free Gemini API key (https://aistudio.google.com/apikey) in the Render variable `GEMINI_API_KEY`.
Optional variables: `GEMINI_MODEL` (default `gemini-flash-latest`), `DEEP_MAX_MINUTES` (default 45, longer videos are skipped), `DEEP_MAX_MB` (default 1900), `DEEP_BATCH` (default 25), `SCENE_MAX` (default 3).

1. Index the scenes of some videos (the normal title/group/topic search keeps working instantly without this):
   - reply to a video with `/deep` (in a chat where the bot is admin)
   - `/deep words` queues the videos matching those words, `/deepchat <id> [n]` the n newest videos of a chat
   - `/deepauto on` (or `/deepauto on <id>`) analyses every new video automatically; `/deepauto off` stops it
   - `/deepstatus`, `/deeppause`, `/deepresume`
2. Ask for a moment: send the bot `/scene words`, for example `/scene she hugs him in the kitchen`. It sends the matching video so that it starts at that time (if Telegram allows it), otherwise with the timestamp in the caption, which you can tap.
3. Inline search (`@yourbot words`) now also searches the speech, the visual action and the tags of the scenes. The result shows the matching time and a short summary, and the sent video carries the timestamps in its caption.

How it works: the video is streamed from Telegram to Google in 8 MB pieces (nothing is stored on Render), analysed there, and the Google copy is deleted afterwards. Each video is analysed only once. If the model refuses a video, the bot retries with speech only, and then stores a timestamp marker every minute. Uploads count as outbound traffic of your Render service.

## Searching

- `big buck` : videos whose title, file name or hashtags contain **all** these words (whole words)
- `big bu*` : a trailing `*` also matches words that start with it
- `#hindi` : videos that have exactly this hashtag in their caption. Combine: `#hindi big boss`
- `#notitle` : videos with no caption and no file name (they are shown as "Untitled")

- Group names and topic names: type the words of a group or forum-topic name (`purple bitch`), or use its automatic tag: `#purple_bitch`, `#hindi_dubbed`. Send `/chats` to see the tag of each group and `/topics` to see topics with their tags.

Duplicates (same title + same size) are stored only once, even if the video is in two different groups.

## Updating from the previous version

1. GitHub: replace all files with the ones from this zip (same names, root folder), commit. Render redeploys by itself.
2. The first start upgrades the database once (adds the new columns and the search index, removes duplicates). This can take a minute. Watch the Render logs for `Database ready`.
3. Send `/reindex` once. It rescans your chats, rebuilds titles and hashtags properly (old hashtags were guessed from title words) and reads the topic names of supergroups that have topics. Progress is saved, so it can be stopped and continued.
   Old videos become searchable by group name right after the first start; topic names need the `/reindex`.
4. If a group or topic is renamed later, run `/reindex <chat id>` to update its videos.

## Environment variables (Render)

| Name | Required | What |
|---|---|---|
| API_ID, API_HASH | yes | https://my.telegram.org/apps |
| BOT_TOKEN | yes | from @BotFather |
| DATABASE_URL | yes | Neon connection string |
| ADMIN_ID | yes | numeric Telegram user ID(s), comma separated |
| SESSION_STRING | no | needed only for `/index`, `/reindex`, `/dialogs` |
| PUBLIC_INLINE | no | `true` lets anyone use the inline search |
| LOG_CHANNEL_ID | no | channel where the bot posts "started" |

## Commands

- `/add <id or @username>`, `/chats`, `/remove <id>`
- `/index [id]` loads old videos. It remembers its position: after a restart it continues by itself and tells you; running it later only reads new messages
- `/reindex [id]` rescans from the start and refreshes titles/hashtags
- `/retag` fixes missing group names and rebuilds the `#group` tag of every chat; `/title <id> <name>` sets a group's name yourself
- `/check` tests whether the bot can read each chat, `/topics [id]` lists topics with their tags
- `/stop`, `/dedupe`, `/stats`, `/dialogs`, `/mode grid|list`

If a search finds videos in a chat the bot cannot read, admins get a result saying which chat to add the bot to as admin.
