# go-stt

The Go half of **stt-service**: an HTTP speech-to-text service with a sync path for dictation, an async job queue for batch work, a job store in memory or on disk, and a supervisor that boots the Python model worker so the whole local stack starts with one command. Models live in the sibling repo [py-stt](https://github.com/selivanov-tech/py-stt); this service never imports Python.

[![CI](https://github.com/selivanov-tech/go-stt/actions/workflows/ci.yml/badge.svg)](https://github.com/selivanov-tech/go-stt/actions/workflows/ci.yml)

Module `github.com/selivanov-tech/go-stt` · Go 1.26 · standard library only (no third-party deps).

## Status

**Local models run end to end.** HTTP API, in-process queue, job store in memory or in a directory that survives a restart, worker supervision, config validation, clean stop, tests and CI are in place. Real local models run through the Python worker: MLX Whisper and Parakeet on Apple Silicon, faster-whisper on CPU. Transcripts come back with timed segments, and `make up` keeps the stack running in the background. What is still a stub is listed under Roadmap; the code says so too (`CloudEngine` and the sqlite/postgres store return "not implemented").

```mermaid
flowchart LR
    client(["clients"])

    subgraph gostt ["go-stt"]
        api["HTTP API<br/>/healthz · /v1/engines<br/>/v1/transcribe (sync)<br/>/v1/jobs · /v1/jobs/{id} (async)"]
        queue["in-process worker pool<br/>bounded, ctx-cancelled shutdown"]
        store["jobs and audio<br/>memory · directory · sqlite/postgres (stub)"]
        engine{{"engine router<br/>python:&lt;key&gt; · cloud (stub)"}}
        sup["supervisor<br/>starts + health-checks the worker"]
        api --> queue --> engine
        api --> engine
        queue --> store
        api --> store
    end

    client -- "POST audio ref" --> api
    engine -- "HTTP /transcribe" --> worker["py-stt worker<br/>mlx_whisper · parakeet_mlx · faster_whisper · mock"]
    sup -. "own process group" .-> worker
```

Design and locked decisions: [SPEC.md](SPEC.md).

## Run

Real local models on Apple Silicon, in the background:

```bash
( cd ../py-stt && make sync-local )   # one-time: worker env with MLX Whisper + Parakeet
make up                               # 127.0.0.1:8080, supervises the worker on 127.0.0.1:8090
make status                           # health + engines with install status
make logs                             # service and worker log: var/go-stt.log
make down                             # stops the service and its worker
```

`make up` takes `UP_ENGINE` (default engine for requests without one, `python:mlx_whisper`), `ADDR` and `WORKER_PORT`, so a second stack — for example from a worktree — runs next to the first: `ADDR=127.0.0.1:8081 WORKER_PORT=8091 make up`. It uses the worker env of `PY_STT` (default `../py-stt`). `make dev` runs the same stack in the foreground with the mock engine.

Transcribe a long recording through the queue:

```bash
curl -X POST 127.0.0.1:8080/v1/jobs -H 'content-type: application/json' \
  -d '{"audio_path":"/abs/path/clip.m4a","engine":"python:parakeet_mlx","language":"ru"}'
# → 202 {"job_id":"…","status":"queued"}
curl 127.0.0.1:8080/v1/jobs/<job_id>
# → {"status":"done","engine":"parakeet_mlx","model":"tdt-0.6b-v3","text":"…","latency_ms":…,
#    "audio_duration_s":731.8,"segments":[{"start":0,"end":4.2,"text":"…"}, …]}
```

Several engines on one recording, side by side: `make compare` in py-stt.

## API

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/healthz` | status, profile, default engine, worker URL |
| `GET` | `/version` | `commit` and `build_time` of the build |
| `GET` | `/v1/engines` | the worker's engines: spec, default model, languages, status (`available` · `not installed` · `stub` · `built-in`), and which are loaded; `502` when the worker is down |
| `POST` | `/v1/transcribe` | sync transcribe; blocks until the engine answers (`STT_ENGINE_TIMEOUT`, default 30 min) |
| `GET` | `/v1/jobs` | with `Idempotency-Key`: the job that has this key, or `404` |
| `POST` | `/v1/jobs` | enqueue, from JSON or from a [stream](#long-recordings); returns `202 {job_id, status:"queued"}`; `503` with `Retry-After` when the service is stopping or cannot store the job |
| `GET` | `/v1/jobs/{id}` | job state `queued · running · done · failed`; when done: text, engine, model, detected language, audio duration, segments, latency |

Request body (both transcribe routes), one audio field required:

```json
{ "audio_path": "…", "audio_url": "…", "audio_base64": "…", "language": "ru", "engine": "python:mlx_whisper", "model": "large-v3" }
```

Requests are capped at 32 MiB; `engine`, `model` and `language` at 1 KiB each, `audio_url` at 2048 characters and `audio_path` at 4096. `engine` defaults to `STT_DEFAULT_ENGINE`.

| Engine spec | Models | Notes |
|---|---|---|
| `python:mlx_whisper` | `large-v3-turbo` (default), `large-v3`, `medium`, `small`, any HF repo | uses `language` as a hint |
| `python:parakeet_mlx` | `tdt-0.6b-v3` (default, 25 European languages incl. English and Russian), `tdt-0.6b-v2` (English) | detects the language itself; long files are chunked |
| `python:faster_whisper` | `large-v3` (default) | CPU |
| `python:mock` | — | fake transcript for wiring and tests |

The worker runs one transcription at a time, because local models share one GPU. `STT_QUEUE_WORKERS` sets how many jobs are sent to the worker at once, not how many run in parallel.

### Long recordings

A recording of up to 2.5 hours goes as the body of the request itself, not inside JSON:

```bash
curl -X POST "127.0.0.1:8080/v1/jobs?language=ru&correct=true" -H 'Content-Type: audio/mp4' \
  -H 'Idempotency-Key: 5f1c0c6e9f7d4e0b8a51' --data-binary @meeting.m4a
```

- **Request.** `Content-Type` is `audio/*`, `video/*` (the sound track counts), `application/ogg` or `application/octet-stream`; any other type, or none, means JSON. `language`, `correct`, `engine` and `model` go into the query. `Content-Length` is required, up to `STT_MAX_UPLOAD_MB`. The body goes to the store as it arrives and is never held in memory.
- **Refusals come before the body.** A client that sends `Expect: 100-continue` learns of them without sending a byte.
- **One recording, one job.** `Idempotency-Key` is 16 to 128 of `A-Z`, `a-z`, `0-9`, `_` and `-`. The same key of the same consumer gives the same job (`200` instead of `202`) as long as the job is kept, also after a restart. `GET /v1/jobs` with the key answers like `GET /v1/jobs/{id}`, so a client that lost the id does not have to send the recording again. The service keeps only a hash. Make the key impossible to guess, for example 32 random bytes in hex: the id of the job is computed from it.

| Code | `error_code` | Meaning |
|---|---|---|
| `400` | `bad_request` | wrong key or parameter, empty or broken body |
| `408` | `upload_stalled` | nothing arrived for 30 s, or the upload was slower than 256 KiB/s over its whole length |
| `409` | `upload_in_progress` | a recording with this key is arriving now; `Retry-After` |
| `411` | `length_required` | no `Content-Length` |
| `413` | `too_large` | larger than `limit_bytes` |
| `422` | `key_reused` | the key belongs to a job with other parameters |
| `429` | `queue_full` | no place free; `Retry-After` |
| `503` | `stopping`, `storage_failed` | the service is stopping or cannot store the recording; `Retry-After` |

With `STT_WORKER_AUDIO_DIR` the recording is recognized in windows of `STT_WINDOW_SECONDS` that share `STT_WINDOW_OVERLAP_SECONDS`:

- **Joining.** Neighbouring windows are joined at a word that both of them heard, by the times of the words. No LLM is needed, and `text` is the raw joined text.
- **Progress.** While the job runs, it shows `"progress": {"done_s": 3300, "total_s": 7200}`. When both are equal, the text is being corrected.
- **Restarts.** The job is stored after every window, so a crash costs one window and a clean stop waits for one.
- **Worker away.** When the worker takes no connections, the recording leaves its slot, spends no attempt and waits, for up to `STT_WORKER_WAIT`; the other requests are answered meanwhile. Then the job fails with `worker_unavailable`.
- **Attempts.** A window gets 3 of them; then the whole job fails, because a text with a hole is not a result. A window that broke the connection to the worker is tried again alone, so a recording that kills the worker does not take others along. An attempt that a clean stop cut off does not count.
- **Others do not wait.** At most `STT_LONG_WINDOWS` windows of long recordings run at once, and a free slot goes to `/v1/transcribe` calls and new jobs first. Long means longer than one window.

A failed job has an `error_code`: `too_long` (with `limit_s`), `unreadable_audio`, `gave_up`, `worker_unavailable` or `engine_error`.

The worker must see the folder `audio/` of `STT_DATA_DIR`, read-only is enough, under the path in `STT_WORKER_AUDIO_DIR`, and as the same user: the folder has mode 700. The folder is never replaced while the service runs. With this setting a client's own `audio_path` is refused, because it could name the recording of somebody else. Without it a stream of up to 24 MiB still works, but goes to the worker whole, inside a request.

Before going back to a version without streams, let the queue run empty: an older version fails such jobs.

### LLM correction

Add `"correct": true` to either transcribe route and an LLM fixes punctuation, capitals, grammar and obvious recognition slips. The finished answer gets two more fields; `text` stays the raw recognizer output:

```json
{
  "text": "so we meet on tuesday",
  "corrected_text": "So we meet on Tuesday.",
  "correction": { "status": "done", "model": "deepseek/deepseek-v4.1-flash-1214", "latency_ms": 900, "cost_usd": 0.00002 }
}
```

| `correction.status` | Meaning |
|---|---|
| `done` | `corrected_text` is there |
| `partial` | a long text: `parts_failed` of `parts_total` parts stayed raw, the others are corrected |
| `failed` | the LLM call failed, or its answer was cut off, much shorter or much longer than the transcript |
| `unavailable` | `STT_CORRECT_API_KEY` is not set |
| `skipped` | there was no text to correct |

Except for `done` and `partial`, `corrected_text` is absent and the request still succeeds with `text`.

A text over 4,500 characters is corrected in parts of about 3,000, `STT_CORRECT_PARALLEL` at a time. A part ends with a sentence and away from the seams between windows. After three failed parts in a row the rest stays raw.

Correction sends the transcript (never the audio) to a third party. The request is built for [OpenRouter](https://openrouter.ai) and always carries `"provider": {"data_collection": "deny", "zdr": true}`: only providers that do not collect data and keep none of it may serve the call. `STT_CORRECT_PROVIDERS` narrows them further through `provider.only`. If no provider fits, the status is `failed`. Another OpenAI-compatible API gets the same body; it may ignore the `provider` and `reasoning` objects, and then this data policy does not apply, or reject them.

Who serves a model, and which endpoints keep no data (no key needed):

```bash
curl https://openrouter.ai/api/v1/models/deepseek/deepseek-v4.1-flash-1214/endpoints
curl https://openrouter.ai/api/v1/endpoints/zdr
```

### Access

By default the service listens on loopback and asks nobody who they are. To let other services in, give each consumer its own token as a `name:token` pair, in `STT_TOKENS` (separated by commas) or in the file `STT_TOKENS_FILE` (one per line, `#` starts a comment line):

```bash
echo "bot:$(openssl rand -hex 32)" >> /path/outside/the/repo/tokens   # chmod 600
curl -H "Authorization: Bearer <token>" http://127.0.0.1:8080/v1/engines
```

With tokens set, every `/v1/*` path needs one. A missing or wrong token gets `401` with `WWW-Authenticate: Bearer`, before the body is read and before a place in the queue is taken. `/healthz` and `/version` stay open.

A name is 1 to 32 of `a-z`, `0-9` and `-`. A token is 32 characters or longer: letters, digits, `-._~+/`, and `=` only at the end. The service refuses to start when an entry breaks these rules, a name or a token repeats, both variables are set, the file cannot be read or is empty, or `STT_ADDR` is not a loopback address (`127.0.0.0/8`, `::1`, `localhost`) and there are no tokens. Tokens are read at start: to change one, restart the service. The user the service runs as must be able to read the file; in the image that is uid 65532, not root.

The log names the consumer of each request (`consumer=bot`), never the token. A job belongs to the consumer that made it: for the others it does not exist (`404`). Without tokens everybody can read every job.

### Limits

`STT_QUEUE_WORKERS` transcriptions run at once, counted over both routes. A free slot goes to a waiting `/v1/transcribe` call first, then to the oldest job. A steady stream of sync calls can therefore keep jobs waiting. `STT_QUEUE_BUFFER` more requests are admitted beside the running ones. Beyond that both routes answer `429` with `Retry-After` at once; `503` means the service is stopping or cannot store the job.

A request keeps its place until its correction ends, but gives the transcription slot back before the LLM call. So the two settings together also bound the parallel LLM calls and the memory: each admitted request can hold up to 32 MiB of audio, and the default of 256 is meant for a personal machine, not for a small server. A value that is not a number stops the service at start.

`/v1/transcribe` passes on the worker's `400` (unusable audio or engine) and `413` (audio too long); any other worker error is a `502`. A failed job keeps the worker's code in the text of `error`.

The service logs one line per transcription with numbers and states: no text, no audio, no keys.

### Jobs that survive a restart

By default jobs live in memory and end with the process. With `STT_STORE=dir` the service keeps them in `STT_DATA_DIR`:

```bash
STT_STORE=dir STT_DATA_DIR=/abs/path/data make server
```

- **What is kept.** One file per job (parameters, consumer name, state, and the text when it is done) and one per recording sent as `audio_base64`. `202` is sent after both are on the disk. `/v1/transcribe` is never stored.
- **After a restart or a crash** waiting and interrupted jobs run again under the same ids. A job gets 3 attempts; if the service or the worker ends during each of them, it fails with `gave up after 3 attempts`.
- **Worker down.** A stored job whose worker takes no connections is tried again every second for up to 2 minutes, without spending an attempt. If the connection breaks during the work, the attempt counts and the job goes back to the queue. With `STT_STORE=memory` the job fails at once in both cases.
- **How long.** A recording is deleted as soon as its job is done or failed, a finished job after `STT_JOB_TTL`. Unfinished jobs do not expire. At most 10,000 jobs are kept; the oldest finished ones go first.
- **Size.** Unfinished recordings take up to 32 MiB, or `STT_MAX_UPLOAD_MB` for streams, × (`STT_QUEUE_WORKERS` + `STT_QUEUE_BUFFER`). Set `STT_QUEUE_BUFFER` to what the disk can hold. The words of a long recording at work take about 1 MB in its job.
- **Privacy.** Recordings and texts are **not encrypted**. The directory has mode 700 and the files 600; the service refuses a directory that others can open. Deleting a file does not wipe it from the disk, and a backup of the directory copies private speech, so leave it out of backups.
- **One process.** The directory belongs to one running instance on a local disk; a second one refuses to start. Several instances need adapters for shared storage, which do not exist yet.

### Stopping

On `SIGTERM` or `SIGINT` the port stays open while the service finishes its work, for up to `STT_DRAIN_TIMEOUT`:

- new requests get `503` with `Retry-After`; polls, `/healthz` and `/version` are answered;
- accepted `/v1/transcribe` calls, running jobs and their corrections finish;
- waiting jobs stay in the directory for the next start; with `STT_STORE=memory` they are finished too, and polls are answered for 2 more seconds, so that clients can fetch the last texts.

When the time runs out, a cut `/v1/transcribe` call gets `503`, a cut stored job goes back to the queue without losing an attempt, and a cut correction leaves the raw `text` with status `failed`. Whatever stops the service must wait longer than this limit before it kills the process: `docker stop` waits 10 seconds unless told otherwise. A supervised worker gets up to 5 seconds more after that.

### Docker image

```bash
make image     # go-stt:<commit>, linux/amd64, distroless, non-root
docker run --rm -p 127.0.0.1:8081:8080 -e STT_ADDR=0.0.0.0:8080 -e STT_TOKENS=<name>:<token> \
  -e STT_WORKER_URL=http://<worker>:8090 go-stt:<commit>
```

Inside the container the service still listens on loopback unless `STT_ADDR` says otherwise, and on any other address it needs tokens. It speaks plain HTTP: keep it on a trusted network or behind a TLS proxy. The health check of the image runs `/go-stt healthcheck`, which asks `/healthz`.

## How it is built

| Package | What it does |
|---|---|
| `internal/api` | `net/http` mux with Go 1.22+ method routing; sync handler, submit handler, poll handler, health, and an engines proxy over the worker's `/health`. Job IDs are 96-bit random hex. |
| `internal/engine` | `Engine` interface (`Name`, `Transcribe(ctx, AudioRef, Options) (Result, error)`); `Result` carries text, model, detected language, audio duration and segments. `Build(spec, workerURL, timeout)` routes `python:<key>` and `mock` to the HTTP worker client, anything else to `CloudEngine` (stub). Swapping HTTP for gRPC later is a new `Engine`, not a caller change. |
| `internal/job` | The job record: plain data that another process can run again. The API shows only a part of it. |
| `internal/queue` | `Queue` interface + `InProc`: a bounded queue of job ids with a pool of consumers. The channel is never closed; shutdown cancels a context, so no `Submit` can pin a lock across a blocking send and the shutdown deadline always wins. `Submit` after shutdown returns `ErrClosed`. |
| `internal/store` | Two ports: `Jobs` (records) and `Audio` (recordings under keys, never paths). Adapters: memory, and a directory (`OpenDir`) that writes a temporary file, syncs and renames it, and holds a lock. Both keep at most 10,000 jobs. `Build("sqlite"|"postgres")` returns "not implemented" on purpose. |
| `internal/drain` | `Tracker`: the work a clean stop waits for. |
| `internal/worker` | `Supervisor` starts the Python worker in its own process group, `Stop` sends `SIGTERM` to the group and `SIGKILL` after 5 s; `WaitHealthy` polls `/health` for up to 60 s. |
| `internal/auth` | `Tokens`: the consumers and the hashes of their tokens; finds the consumer of a request in constant time. |
| `internal/limit` | `Gate`: transcription slots and admitted places for both routes; sync calls go before jobs, windows of long recordings last. |
| `internal/join` | Joins the words of overlapping windows and groups them into segments. |
| `internal/correct` | `Corrector`: one LLM call per transcript, or per part of a long one, a check of the answer, and a failure category that is safe to log. |
| `internal/buildinfo` | Commit and build time, set by the image build. |
| `internal/config` | Env-driven config with `Validate()`: the `production` profile refuses to boot on the in-memory store, because it loses jobs on restart. |
| `internal/tgbot` | Telegram bot: long polling, allowlist, streaming a recording into a job, the answer as a file with a button. Shares no code with the service. |
| `cmd/tg-bot` | Entry point of the bot: config, signals, exit code, `logout-cloud`. |
| `cmd/server` | Wiring: config → store → optional supervisor → port → recovery → queue → HTTP server; `SIGINT`/`SIGTERM` finish the work, close the server, stop the worker. `log/slog` text logs. |

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `STT_ADDR` | `127.0.0.1:8080` | listen address; loopback by default, because requests name local files and the audio is private |
| `STT_PROFILE` | `local` | `local` or `production`; production requires a durable store |
| `STT_STORE` | `memory` | `memory`, or `dir` to keep jobs in `STT_DATA_DIR`; `sqlite` / `postgres` are not implemented yet |
| `STT_DATA_DIR` | — | directory of `STT_STORE=dir`, required with it; created with mode 700 when it is missing |
| `STT_WORKER_AUDIO_DIR` | — | absolute path under which the worker sees `STT_DATA_DIR/audio`; turns on windows for long recordings |
| `STT_MAX_UPLOAD_MB` | `300`, or `24` without `STT_WORKER_AUDIO_DIR` | largest recording sent as a stream, in MiB |
| `STT_MAX_JOB_SECONDS` | `9000` | longest recording recognized in windows; keep it equal to the worker's `STT_MAX_AUDIO_SECONDS` |
| `STT_WINDOW_SECONDS` / `STT_WINDOW_OVERLAP_SECONDS` | `120` / `10` | length of a window (10 to 600) and what neighbours share (2 to half a window) |
| `STT_WINDOW_TIMEOUT` | `3m` | cap for one window (Go duration) |
| `STT_WORKER_WAIT` | `15m` | how long a recording recognized in windows waits for a worker that takes no connections (Go duration) |
| `STT_LONG_WINDOWS` | one less than `STT_QUEUE_WORKERS` | windows of long recordings at once |
| `STT_JOB_TTL` | `1h` | how long `STT_STORE=dir` keeps a finished job (Go duration) |
| `STT_DRAIN_TIMEOUT` | `30s` | cap for a clean stop (Go duration) |
| `STT_DEFAULT_ENGINE` | `python:mock` | `python:<mock|faster_whisper|mlx_whisper|parakeet_mlx>` or a cloud provider name (stub) |
| `STT_ENGINE_TIMEOUT` | `30m` | cap for one transcription, sync or queued (Go duration) |
| `STT_QUEUE_WORKERS` | `2` | transcriptions running at once, sync and queued together; match it to what the worker runs in parallel |
| `STT_QUEUE_BUFFER` | `256` | requests admitted beside the running ones; more get `429`. `0` means nobody waits |
| `STT_WORKER_URL` | `http://127.0.0.1:8090` | py-stt worker base URL |
| `STT_WORKER_AUTOSTART` | `false` | start the worker from this process (`make dev` and `make up` set it) |
| `STT_WORKER_CMD` / `STT_WORKER_DIR` | — | command and working dir for the supervised worker; the command is split on spaces |
| `STT_TOKENS` | — | consumers of `/v1/*` as `name:token,name:token`; without tokens there is no authentication |
| `STT_TOKENS_FILE` | — | the same list in a file, one pair per line; use one of the two |
| `STT_CORRECT_API_KEY` | — | OpenRouter key; without it correction answers `unavailable` |
| `STT_CORRECT_MODEL` | `deepseek/deepseek-v4.1-flash-1214` | model that corrects transcripts; it must allow reasoning to be switched off |
| `STT_CORRECT_BASE_URL` | `https://openrouter.ai/api/v1` | API base; `/chat/completions` is added to it |
| `STT_CORRECT_TIMEOUT` | `60s` | cap for one LLM call (Go duration) |
| `STT_CORRECT_PARALLEL` | `4` | parts of long texts corrected at once |
| `STT_CORRECT_PROVIDERS` | — | comma-separated OpenRouter provider slugs allowed to serve the model; empty means any that fits the data policy |
| `DEEPGRAM_API_KEY` … | — | reserved for the cloud engines (not wired yet) |

See [`.env.example`](.env.example).

## Telegram bot

`cmd/tg-bot` is a second binary: it takes a voice note, an audio file or a video and answers with its text in a file. It uses long polling, so it needs no public address, and it reaches the service only through `POST /v1/jobs`, `GET /v1/jobs` and `GET /v1/jobs/{id}`.

```bash
TGBOT_TOKEN_FILE=/abs/path/token TGBOT_ALLOWED_CHATS=<chat id> make tg-bot
```

| Variable | Default | Purpose |
|---|---|---|
| `TGBOT_TOKEN` / `TGBOT_TOKEN_FILE` | — | the bot token, or a file that holds it; set exactly one |
| `TGBOT_ALLOWED_CHATS` | empty | comma-separated ids of private chats that get service; empty refuses everyone |
| `TGBOT_STT_URL` | `http://127.0.0.1:8080` | go-stt base URL |
| `TGBOT_STT_TOKEN` / `TGBOT_STT_TOKEN_FILE` | — | bearer token for go-stt, or a file that holds it; set at most one; without it no `Authorization` header is sent |
| `TGBOT_LANGUAGE` | `ru` | language sent with every job |
| `TGBOT_WORKERS` | `2` | recordings handled at once (1–8): at most one short and one long per chat, and at most all but one long; with `1` a short recording waits for a long one |
| `TGBOT_QUEUE_PER_CHAT` | `10` | short recordings of one chat that may wait beside the running one (1–50), and as many long ones; the next one is refused |
| `TGBOT_QUEUE_TOTAL` | `30` | recordings of all chats that may wait beside the running ones (1–50) |
| `TGBOT_DRAIN_TIMEOUT` | `60s` | how long the bot finishes accepted recordings after `SIGTERM` (Go duration) |
| `TGBOT_STATE_DIR` | — | existing directory for the list of answered messages (absolute path, writable); without it answers can repeat after a restart |
| `TGBOT_JOB_TIMEOUT` | `90m` | cap for one recording, download and upload included (Go duration) |
| `TGBOT_MAX_AUDIO_SECONDS` | `0` | refuse longer recordings before download; `0` means no limit; a document has no known length, so go-stt checks it |
| `TGBOT_MAX_FILE_MB` | `20` | largest file accepted (1–2000); above 20 only with a local Bot API server |
| `TGBOT_LOCAL_API_URL` | — | `http://host:8081` of a [local Bot API server](https://core.telegram.org/bots/api#using-a-local-bot-api-server); empty means `api.telegram.org` |
| `TGBOT_LOCAL_API_FILES_DIR` | — | the files directory of that server, mounted for the bot at the same absolute path; set both or neither |

- **Access.** Private chats only. A chat outside the list gets one refusal per hour with its own chat id, and nothing it sent is downloaded. To add a person, let them write to the bot and put the id they see on the list. Groups are ignored.
- **Input.** Voice notes, audio files, videos, video notes, and documents of type `audio/*`, `application/ogg`, `video/mp4`, `video/quicktime` or `video/webm`, up to `TGBOT_MAX_FILE_MB`. The bot sends a file on as it is; the worker finds the sound track.
- **Reply.** The text comes as `Расшифровка.txt`, whatever its length. When it fits into one message (4096 characters), a button under the file sends it as a message; the bot keeps no text and reads its own file back from Telegram. Jobs are sent with `correct=true`; when the text is not corrected, or only in part, a note says so in the caption and at the end of the file. A long recording shows its progress, at most every 15 s.
- **One job per recording.** The bot streams a recording to the service and never holds it in memory whole. Every job has a key made from the message with the bot token (HMAC), and the bot asks for the job by its key first: after a restart it waits for the job it has, without a second upload. A `429` from the service becomes "try again in a minute". A `503` or a broken connection means that the service restarts: the bot tries again for up to 5 minutes. A job lost in a service restart is sent again once.
- **Service token.** Give the bot the token alone, without the consumer name. When go-stt answers `401`, the user gets the general error, nothing is retried, and the log shows `outcome=stt_unauthorized`.
- **Privacy.** The bot writes one file to the disk, and only with `TGBOT_STATE_DIR`: for every answered message a hash that cannot be turned back without the bot token, and the time, for 48 hours. Logs hold numbers and states only: no text, file names, user names, chat ids or URLs (a Bot API URL contains the token).
- **Queue.** Each chat has two lanes, one for short recordings (up to 5 minutes) and one for long ones. In a lane recordings are handled one after another; the lanes, and different chats, run side by side. So a short note does not wait for a long recording, and its answer can come first: each answer replies to its own recording. Long recordings leave one worker to the short ones. Without a duration, as for every document, up to 5 MB counts as short; a recording that turns out longer leaves the short lane as soon as go-stt has measured it. A recording that has to wait gets a message at once. Text messages and refusals never wait for a recording. A waiting recording is a file id in memory: its audio is downloaded when its turn comes.
- **Slots of go-stt.** For a short note to pass, go-stt needs `STT_QUEUE_WORKERS` of 2 or more: after their first window long recordings leave one slot to the others. go-stt itself calls everything over one window (2 minutes) long, so a note of 2 to 5 minutes can wait a little between its windows. Keep `TGBOT_WORKERS` no larger than `STT_QUEUE_WORKERS`.
- **Shutdown.** On `SIGTERM` the bot takes no new messages and finishes the accepted ones within `TGBOT_DRAIN_TIMEOUT`. It then removes its temporary messages and exits, at most 9 s later. Give the container more than both together (`docker run --stop-timeout 75` for the default). What it did not finish stays with Telegram, and the next start handles it; the user does nothing.
- **Telegram outage.** When Telegram fails for a moment (no connection, a timeout, `5xx`, `429`), a download is tried again for up to 5 minutes and a reply for up to 6. When Telegram may already have taken a message (the connection broke or the answer never came), the bot sends it at most 4 times, with pauses of 5 s, 40 s and 3 min, so the chat gets 4 copies at worst. After that the recording is given up with a line of level `ERROR`: `reply lost` or `recording lost`. After 4 attempts without an answer, a `reply lost` may still be in the chat. During a shutdown it stays for the next start instead. A final refusal, such as `403` from a person who blocked the bot, is not repeated.
- **Restart.** An update is confirmed to Telegram only when it and every earlier one are finished. So a crash loses no recording, but everything answered while an earlier recording was unfinished comes again. With `TGBOT_STATE_DIR` the bot knows these messages and does not answer them again; one can still repeat when the bot dies between sending an answer and noting it. Without the directory, or when it cannot be written, they are answered again, and the log says so. Telegram keeps unconfirmed updates for 24 hours and shows the bot the oldest 100: beyond that, new messages wait until the oldest is finished.
- **A recording that crashes the bot** comes back after every restart, for up to 24 hours. It looks like this in the log: restarts, each with the same `count` in the line `updates pending at start`. The last `recording started` lines before the restart show which recordings were running. The likely cause is a memory limit that is too low.

### Files above 20 MB: a local Bot API server

`api.telegram.org` gives a bot files up to 20 MB. A local [Bot API server](https://github.com/tdlib/telegram-bot-api) started with `--local` has no such limit. It needs an `api_id` and an `api_hash` from <https://my.telegram.org>.

```bash
tg-bot logout-cloud          # once, with the bot stopped
TGBOT_LOCAL_API_URL=http://bot-api:8081 TGBOT_LOCAL_API_FILES_DIR=/files TGBOT_MAX_FILE_MB=300 tg-bot
```

- **`logout-cloud`** ends with 0 when the bot is out, now or since an earlier call; with 3 after a temporary failure or a signal (call it again); with 1 after a refusal that a repeat does not cure, such as a wrong token. A call within 10 minutes of an earlier logout may be refused too: then wait and call it again.
- **Address.** The bot connects only to loopback and private addresses, checked for every connection after DNS, and without a proxy: a wrong setting does not send the token to somebody else's server.
- **Files.** The server does not serve files over HTTP. It returns a path on its own disk, so the bot must see the server's `--files-dir` at the same absolute path, with write access, and both should run as the same user (the server makes directories with mode 750). Keep the working directory of the server (`--dir`) apart: it holds the session and the unconfirmed updates, and the bot does not need it.
- **Clean-up.** The bot deletes a recording when go-stt has confirmed that it has it, and a text when it has read it. It clears away its own files older than an hour at the start and every hour, so a file that was missed is gone within two hours. A recording waits for that when the answer to its upload was lost, when `TGBOT_JOB_TIMEOUT` ended during the upload, or when go-stt was away for longer than 5 minutes. While the bot is stopped nothing is cleared, except by the server itself, once a day.
- **The directory names contain the bot token.** Do not list that directory in a log.
- **Going back.** `api.telegram.org` takes the bot back 10 minutes after `logout-cloud` at the earliest.

The service image holds the bot too, as `/tg-bot`. It runs in its own container, with the health check off, because that check asks go-stt:

```bash
docker run --rm --entrypoint /tg-bot --no-healthcheck --env-file <file with TGBOT_* settings> go-stt:<commit>
```

Token files must be readable by uid 65532, the user of the image.

Only one process may poll with a token: a second one, or a webhook, gets `409` from Telegram.

## Test and lint

```bash
make test     # go test ./...   (CI runs it with -race)
make lint     # golangci-lint v2: default set + bodyclose, misspell, unconvert; gofmt + goimports
```

Tests cover the API handlers (health, engines listing and `502` with the worker down, sync transcribe, missing-audio validation, the async job lifecycle with model, duration and segments, unknown job → 404) with a fake worker, config (validation, engine timeout parsing, loopback default address), the store (backend selection and oldest-first eviction), and the queue (every submitted task runs). CI: [`ci.yml`](.github/workflows/ci.yml) runs lint and race tests on every push and pull request.

The correction and limit tests run against a fake LLM and a fake worker: every `correction.status` on both routes, the shared limit and the refusal beyond it, worker error codes, and a log without text, audio or key. The access tests cover every `/v1/*` route with right and bad tokens, a refusal that takes no place, the start checks, and a log that names the consumer but holds no token.

The durability tests build the real binary, kill it with `SIGKILL` while jobs run and wait, and start it again; they also cover the clean stop, the attempt limit, the second instance, and that the memory store writes nothing to disk.

Long recordings run against a fake worker that speaks known words: the text must be exact after a death at every state that the service writes, and only the window at work may be recognized again.

## Roadmap

From [SPEC.md](SPEC.md), in order:

1. Run the eval in py-stt on hand-transcribed EN/RU recordings and pick the default model.
2. A real cloud engine in Go (Deepgram or AssemblyAI) for the `production` profile, plus API-key auth.
3. Store adapters for several instances: Postgres for jobs, S3 for audio.
4. macOS voice-input app as the first client of `/v1/transcribe`.
5. asynq/Redis queue for multi-node; gRPC + streaming for real-time voice.

## Project

Part of **stt-service**, split into two repos cloned side by side:

| Repo | Role |
|---|---|
| **go-stt** (this) | Go service: HTTP API, queue, workers, job store, supervision |
| [py-stt](https://github.com/selivanov-tech/py-stt) | Python: STT engines, FastAPI model worker, eval harness |
