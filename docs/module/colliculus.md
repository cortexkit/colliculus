# Voice and Media

Voice and Media turns speech into text, and text into speech, images and video. It uses the AI providers you already have keys for and, for speech to text, a free speech model on your own computer if you install one. It transcribes your voice messages, writes down live dictation as you speak, and lets you call a Fonso from your phone and talk with it. It runs on each of your computers, spends only on your own provider keys, and records what each job cost.

## What it does

- **Voice messages.** When you record a voice message, Voice and Media turns it into text. By default, Qwen3-ASR does it on your computer if it's installed and fast enough; otherwise a cloud speech engine does it. Use [Voice message model](#voice_message_model) to pick a specific model on your computer or online. When the engine takes names, it gets those of your Fonsos, projects and modules, so they come out spelled right; a cloud engine gets them only if your privacy settings allow it. If audio must stay on your devices and no model on your computer can take it, the app uses its own recognizer if it has one.
- **Live dictation.** It writes down what you say while you speak, a few words at a time. Only the Alfonso desktop app and CortexKit's own modules on this computer can use it; Connected Devices can't. If you choose to keep live dictation on your devices, it isn't available; your computer's own dictation still works.
- **Calls with a Fonso.** From the phone you can call a Fonso and talk with it. A fast voice model answers you, using summaries of the Fonso's recent chat, its latest lines and its board of open work. These go to the provider of the call model when the call starts, and the Fonso's answers follow during the call. When it needs a fact, it asks a short-lived copy of the Fonso's conversation, which answers from everything the Fonso knows but can't change anything. When you ask for something to be done, it passes your words to the Fonso's chat and reads you the Fonso's answer when it comes (on Google Gemini Live Duplex 1, when you ask for it). When you hang up, the Fonso gets a transcript of the call. With it comes a card in the chat that opens the conversation, and the card stays as long as the chat. If a long call doesn't fit, the card shows its end. The Fonso gets a longer part, about 80,000 characters, also from the end.
- **Speech, images and video.** It can turn text into speech, and make images and short videos, through the providers that offer them.

The phone and desktop apps use Voice and Media through Connected Devices. In settings, Alfonso can say why a model isn't available, for example that it needs a key or that it hasn't been downloaded. It can also show which model **Automatic** would use first on this computer. Connected Devices lists this permission as **See which models are available**.

To do its work Voice and Media uses:

- **Credential Vault** for provider keys.
- **AI Model Routing** to pick the engine and the key.
- **Model Catalog** for engine addresses and prices.
- **Local AI Engine**, if it's installed, to transcribe recordings on this computer.
- **Context and Memory Manager**, **Agent Coordination** and **Agents and Projects** for names and call context.
- **Spending Tracker**, which reads each job's usage.

## How to use it

There is nothing to start or configure for the common tasks. To have voice messages transcribed on your computer, install a speech model once (see [Transcribe on this computer](#transcribe-on-this-computer)).

- **Send a voice message:** record it in the phone app's chat. The transcript appears in the chat.
- **Call a Fonso:** start a call from the Fonso's chat in the phone app. Speak naturally; you can interrupt. Ask the Fonso to do something and it is passed on; stay on the line to hear the answer. On Google Gemini Live Duplex 1, ask whether there is an answer yet.

A call ends by itself after a minute in which nobody says anything. On OpenAI GPT-Live 1.2, it waits three minutes instead while the Fonso works on something you asked for. On the Google models the phone app counts that minute. If it doesn't, your computer ends the call after five minutes in which nobody says anything and the Fonso does nothing on the call. If the call ends before the answer comes, the answer waits in the Fonso's chat.

If your Fonso's account is used up during a call, the voice says that your request didn't reach the Fonso. Ask again later.

When you hang up, your Fonso gets the conversation as soon as it can work again. With an older Agent Coordination or Chat Views, it only gets the conversation if it can work when you hang up.

What you need:

- For voice messages, either a speech model on your computer or a provider key. For everything else, a provider key in Credential Vault. An OpenAI or a Google key covers voice messages and calls; live dictation needs an OpenAI key. Fonsos can also make images, video and speech with keys from other providers, such as ElevenLabs, fal or Replicate. A cloud engine is offered only when a key, a price and an allowed address exist for it.
- Your phone paired with your computer through Connected Devices.
- For calls, a Fonso whose host program can answer such side questions. If it can't, the phone says the Fonso can't take calls right now.

### Transcribe on this computer

The Local AI Engine runs the speech models. On a Mac, it needs Apple silicon; on an Intel Mac, an online model writes your voice messages. The Local AI Engine never downloads a speech model by itself. Install the one you want:

```sh
ck synapse models download qwen3-asr-1.7b
ck synapse models download parakeet-tdt-0.6b-v3
```

- **Qwen3-ASR** (`qwen3-asr-1.7b`) is the default. It takes up to 30 names of your Fonsos, projects and modules while transcribing, so it gets names right more often. If a recording is in a language that it doesn't know, it says so, and the app can use another engine.
- **Parakeet** (`parakeet-tdt-0.6b-v3`) knows more European languages. With Parakeet, Voice and Media compares the finished text with your names to fix likely misspellings. Parakeet doesn't notice a language that it doesn't know, and writes nonsense then. Installing it isn't enough: pick it under **Voice message model**. If Qwen3-ASR is installed too, it stands by.

The page of the Local AI Engine lists the languages, the sizes and the memory that each model needs.

Voice and Media notices a new model by itself within a minute. **Automatic** uses Qwen3-ASR first once the Local AI Engine has measured that it needs at most 15 seconds for a minute of sound on your computer. If you pick a model on your computer, Voice and Media puts it first even when it's slower or no speed has been measured. Running a model on your computer is free, needs no key, and doesn't send the recording to a provider. If the model can't take a recording, for example because graphics memory is full, another model can take over.

## Features

- **On every computer** (Windows, macOS and Linux): voice message transcription, live dictation for Alfonso and CortexKit's own modules (except Connected Devices), call keys and call handling, speech, image and video jobs.
- **On the phone:** voice messages and calls, through the phone app.
- **Engines:** chosen per job by AI Model Routing, by quality and price unless a setting names a model to try first. Voice messages use **Voice message model**. Dictation uses OpenAI's realtime models. Calls with a Fonso use OpenAI GPT-Live 1.2 by default; you can choose Google Gemini Live 1 or Google Gemini Live Duplex 1 instead.
- **Media for your Fonsos:** a Fonso can make images, videos and speech, and transcribe audio files, for its own work. Using `media` with the `models` action, it lists the models that your keys allow for that kind and the speech models on your computer, with each model's limits and estimated cost, and picks one; AI Model Routing only chooses which of your keys pays. The `generate` action returns a task id, and the Fonso is notified when the task finishes or fails. Results are saved as the Fonso's artifacts, which it can show you in chat or attach to an ask. The `status` and `cancel` actions check a task or stop it. This tool is for Fonsos, not for workers they delegate to.
  When `models` reports a provider under `unusable_keys`, sign in again or replace that provider's key in Credential Vault.
- **Videos from a picture:** with a fal key, a Fonso can use Kling to make a short video that starts from a picture in its own or its project's artifacts. The picture sets the shape of the video.
- **Your approval for media spending:** Spending Tracker decides whether each Fonso request that costs money starts at once or asks you first. A transcript made on your computer costs nothing and starts at once. With no rule set, every request that costs money asks: you get an approval card with the provider, the model and the estimated cost. You can instead give an allowance for one kind of media or for all of them, for one Fonso, a project, a workspace or everywhere, either recurring or as a one-off amount. A request still waiting for your answer after 24 hours is refused, and nothing is spent.
- **Your approval needs Spending Tracker:** if Spending Tracker isn't installed, a Fonso's media tasks start without asking you, and nothing limits what they spend. An order waiting for your approval goes ahead, too, if you remove Spending Tracker meanwhile.
- **A spending limit for one key:** Voice and Media asks Spending Tracker to check a key's limit before it uses that key for a voice message, dictation, call or a Fonso's media order. If you have several keys for a provider, AI Model Routing chooses the one that pays, and that key's limit counts. If you've set a limit for one key and it's reached, Voice and Media goes on with another key of the same provider, if there is one with room. This needs a current AI Model Routing and Spending Tracker. If the limit asks for your approval instead of refusing, no other key is tried. A call that is already running keeps its key.
- **When Spending Tracker doesn't answer:** voice messages, dictation and calls go on as usual if it said before that you've set no limits, if you've switched it off, or if it isn't installed. If you've set a limit, they go on, too, for up to $0.50 in all, counted by estimated prices; after that, new ones are refused until Spending Tracker answers. So each time it's away, you can end up about $0.50 over your limit. If your limit was reached already, nothing goes on. A call or dictation that is running continues for at least five minutes. Spending Tracker adds the real costs when it's back. A Fonso's new media orders still wait up to a minute for an answer when Spending Tracker is installed, and are refused at once if you've switched it off. An order already waiting for your approval stays open and says it's waiting for Spending Tracker as soon as it finds it switched off, or after two unanswered checks. When it answers again, the order returns to waiting for your approval if you haven't answered yet; otherwise it follows your decision.
- **Engines that never worked here:** if Voice and Media can't read an engine's reply, and nothing on this computer shows that the engine ever gave a result, it turns the engine off for a day, or until Voice and Media is updated. So you don't pay again and again for something it can't read. Once it has noted a result from an engine, it never turns that engine off this way.
- **When earlier spending is still being added up:** Voice and Media checks again for up to 30 seconds, within the request's own deadline or the time already allowed for a running call or dictation.
- **Files a Fonso can have transcribed:** audio files. The speech models on your computer read only WAV files. The Rev AI and Speechmatics engines also take MP4 video files. If a model can't read a file, the refusal names the kinds it takes.
- **Accuracy on names:** in tests on 20 spoken recordings in November 2026, sending spelling hints (the names of Fonsos, projects and modules) raised correct names from about 50% to between 91% and 100%, depending on the engine. The words "Fonso", "Alfonso", "CortexKit" and "Claude" always go first, then the names that come up most in the Fonso's recent chats. When you answer a question by voice, an app can put the names from that question first. Other names, such as those of your colleagues or customers, aren't sent, and you can't add them.
- **Longest recordings:** each engine takes recordings only up to a certain length and file size. A speech model on your computer gets a minute and five times the recording's length, or longer if it's known to be slow. With OpenAI, Google and Deepgram, the whole transcription must also finish within the time in `/vendor_timeout_s`, so raise that setting for long recordings. AssemblyAI, Rev AI and Speechmatics get 15 minutes and a quarter of the recording's length.

| Engine | Longest recording | Largest file |
|---|---|---|
| On this computer | 10 minutes, on some hardware less | 256 MB |
| OpenAI | 25 minutes | 25 MB |
| Google, Gemini 3.5 Transcribe | 1 hour | 70 MB |
| Google, Gemini 4 Hydrogen | 1 hour | 14 MB |
| AssemblyAI | 10 hours | 2.2 GB |
| Deepgram | no fixed length | 2 GB |
| Rev AI | 17 hours | 2 GB |
| Speechmatics | no fixed length | 1 GB |

## Security

- **What it can reach:** your provider keys, read from Credential Vault for each request and held only in memory, never written to disk or logged. Each key is used only for the address Credential Vault allows it, and is checked again just before sending.
- **What leaves your computer:** nothing of a recording that a speech model on your computer transcribes. The audio, text or prompt of any other job goes to the provider that runs it. Your privacy choice for each speech feature determines whether the names of your Fonsos, projects and modules go to a cloud engine that accepts names. If you choose "Keep on my devices" for a kind of media, Voice and Media itself refuses to send that kind to a cloud engine, whichever app asks. If Voice and Media doesn't know who issued a provider's certificate, it accepts an issuer on your computer's own certificate list. So it also works where an antivirus program or a company network inspects encrypted connections, and that program or network can then read what is sent. If a proxy is set in your computer's network settings, or as `proxy` in the CortexKit service's settings file `daemon.jsonc`, Voice and Media reaches providers through it, and never goes around it when it doesn't answer. Automatic proxy configuration scripts (PAC) and proxies that ask for a Windows sign-in aren't supported. On a call, the sound and the camera picture go directly between your phone and the provider, not through your computer or its proxy. The provider also gets what the voice has to know: a summary of the Fonso's recent work, the latest messages, its board, and the name of the language set on your phone.
- **A video from a picture:** the picture goes to fal inside the order, together with the text. Voice and Media doesn't upload it to a web address where others could find it. The privacy choice for video covers it. Voice and Media asks fal to delete the finished files after a week. The order itself, with your text, the picture and the address of the result, stays in fal's request history for 90 days, as of December 2026. You can delete it there earlier. This holds for everything that fal makes.
- **What it stores, and where:** the Local AI Engine keeps its own copy of a recording that it transcribes, and of the text, for about an hour in its own data folder. Voice and Media keeps jobs, uploads, usage records and call records in `media.sqlite` in Voice and Media's data folder, readable only by your user. Recordings and other uploads are deleted about an hour after the job ends and they were last read. Texts and generated files are deleted 24 hours after the job ends; large files go sooner, about an hour after they were last read. Prompts and spelling hints go with their job. For the costs, one line per job or call stays for 30 days, or longer until Spending Tracker has read it. Records of calls and dictation are deleted after 30 days. During an OpenAI or Gemini call, the call's record keeps the conversation so it can survive a Voice and Media restart. After the call it keeps the conversation only while delivery to the Fonso is pending: up to 24 hours with Agent Coordination, or up to 90 seconds when sending directly. If the computer is off or Voice and Media doesn't run, it stays until Voice and Media starts again and decides this. If the Fonso got the conversation, it stays in the Fonso's chat. Dictated text isn't stored, with one exception: if a dictation's text is too long for one answer, it's kept as a file for about an hour, so that the program can fetch it. A job or call that still has something to finish, such as reporting its end to AI Model Routing, stays until that is done. Logs record codes and ids, never keys, audio or transcript text. Backup and Restore leaves this folder out of its backups, so no recording ends up in one.
- **Who can use it:** the phone, desktop apps on your other computers through Connected Devices, the Alfonso desktop app on this computer, local programs on the computer, and your Fonsos through their media tools. Devices that you've paired aren't kept apart from each other here: each can read, cancel or end what another one started, if it knows the number of that job or call. A Fonso can read and cancel only its own media tasks, and can transcribe only its own or its project's files. Only the Alfonso desktop app and CortexKit's own modules on this computer can use live dictation; Connected Devices can't. A call key is issued only for a Fonso that exists, and by default only through Connected Devices.
- **During a call:** the phone grants a short, renewable permission to read the Fonso's chat and to send into it, for that call only. It ends once the Fonso has the conversation, at most 90 seconds after the call.
- **Known limits:** speech providers receive what you say, except for voice messages and files that are transcribed on your computer. Calls cost more than voice messages: as of December 2026, a call on OpenAI GPT-Live 1.2 costs 5 cents a minute, or 7 cents with the camera on, against about a tenth of a cent for a 30-second voice message. Videos, and images and transcripts from the providers named under `/vendor_timeout_s`, take minutes at the provider. Voice and Media remembers such a job once the provider has accepted it, and goes on asking for its result after a restart, an update or a night in which the computer slept. It never orders the same job twice. All other jobs end when Voice and Media restarts. An update of CortexKit can end media orders that are still open; your Fonso is told and can order again. If a job fails or is cancelled after it was sent, the provider may still charge for it. When Voice and Media can't learn the amount, it marks the job's usage record as incomplete instead of assuming it was free. Older versions of Spending Tracker don't show that mark.
- **What providers keep:** as of December 2026, OpenAI says it uses nothing sent through its API for training; it keeps nothing of voice messages, and dictation and calls for up to 30 days to detect abuse. Google keeps paid use for 55 days for the same reason. With a Google key without billing, outside the European Economic Area, Switzerland and the United Kingdom, Google may use what you send to improve its products, and people may read it. Add billing to such a key before you use it for voice.

## Settings

You can edit Voice and Media settings in the desktop app's Settings page. The CortexKit service manages them in `cortexkit/colliculus.jsonc` under your configuration home. If the file is absent, the service supplies the defaults. It refuses unknown keys and invalid values. **Voice message model** takes effect immediately. Every other setting shown here has `x-ck-apply: module_restart`: an approved change takes effect when the service restarts Voice and Media, not in the running process. If Voice and Media reports that `config.gate` is missing, upgrade CortexKit.

### `/privacy/transcribe`

The privacy choice for voice messages and audio a Fonso transcribes. A field that you leave out keeps its default.

### `/privacy/transcribe/media`

Where audio for voice messages and Fonso transcripts may go. `remote_allowed` (default) lets a cloud engine transcribe it. `local_only` keeps the audio on your devices: Voice and Media refuses to send it to a cloud engine, whichever app asks. A speech model on your computer can still transcribe it. Without one, the app transcribes voice messages itself if it has a recognizer. **Voice message model** cannot override this privacy setting. A job that was still waiting when you changed the setting fails without being sent.

### `/privacy/transcribe/bias_remote`

Controls whether any cloud engine may receive spelling hints with a voice message or audio a Fonso transcribes: the names of your Fonsos, projects and modules, so it spells them right. Only engines that accept names use it. A speech model on your computer may always get them, because they stay there. AssemblyAI costs more with names; the estimate you approve includes that. Default: `true`.

### `/privacy/stream_transcribe`

The same choice for live dictation. A field that you leave out keeps its default.

### `/privacy/stream_transcribe/media`

Where live dictation audio may go: `remote_allowed` (default) or `local_only`. With `local_only`, Voice and Media refuses live dictation on a cloud engine, whichever app asks. It has no local engine for live dictation, so live dictation isn't available then. Your computer's own dictation still works.

### `/privacy/stream_transcribe/bias_remote`

Controls whether a cloud engine may receive spelling hints with live dictation. It changes nothing at the moment, because no engine for live dictation accepts names, so Settings doesn't show it. Default: `true`.

### `/privacy/image`

When unset, images can use a cloud engine at every safety level, regardless of `/privacy/transcribe`. An image prompt carries no spelling hints.

### `/privacy/image/media`

`remote_allowed` lets a cloud engine make the image. `local_only` refuses image requests if no local image engine is available.

You can also set privacy rules for speech synthesis (`/privacy/synthesize`), video (`/privacy/video`), and calls (`/privacy/realtime`). Each rule has the one field `media`. These rules do not send spelling hints. `local_only` for `/privacy/realtime` turns calls off, because every call model runs at a cloud provider.

### `/privacy/media`

Whether a cloud engine may handle the media: `remote_allowed` or `local_only`. With `local_only`, Voice and Media refuses to send that media to a cloud engine, whichever app asks. Without a rule, cloud engines are allowed.

### `/call_model`

Choose the model for calls with a Fonso: OpenAI GPT-Live 1.2 (`openai/gpt-live-1.2`, the default), Google Gemini Live 1 (`google/gemini-live-1`) or Google Gemini Live Duplex 1 (`google/gemini-live-duplex-1`). The chosen model needs a provider key, a price and an allowed address. The price must cover everything that the model can use, the camera included. This setting does not change dictation.

Gemini Live Duplex 1 is good for calls about what your camera shows: it watches all the time, not only when you speak, and can react to what it sees. Its limit: it can't tell you by itself when the Fonso's answer to a request has come. Ask for it, for example "Anything back yet?". The answer is also in the Fonso's chat. As of December 2026 it costs $0.09 per minute, and $0.105 per minute while the camera is on, plus a small amount for text and thinking.

### `/call_voice_gemini`

The settings page shows one Call voice picker, with the voices of the chosen call model. Each model keeps its own choice under its own key.

Choose the voice you hear on calls with a Fonso when the call model is Google Gemini Live 1. This picker only appears for that model. It offers Fola (the default) and 30 other voices titled by name and style.

### `/call_voice_gemini_duplex`

Choose the voice you hear on calls with a Fonso when the call model is Google Gemini Live Duplex 1. This picker only appears for that model. It offers the same voices as Google Gemini Live 1, with Fola as the default.

### `/call_voice_gpt_live`

Choose the voice you hear on calls with a Fonso when the call model is OpenAI GPT-Live 1.2. This picker only appears for that model. It offers Marin (`marin`, the default) and the 38 voices in OpenAI's GPT-Live voice table, each titled by name, language and regional accent.

### `/voice_message_model`

**Voice message model** chooses which model turns your voice messages into text. The change counts at once, without a restart.

| Choice | Value in the settings file | Tried first |
| --- | --- | --- |
| Automatic | `automatic` (default) | Qwen3-ASR when ready and fast enough on your computer. Otherwise, AI Model Routing chooses among the available engines. |
| Qwen3-ASR (on this computer) | `local/qwen3-asr-1.7b` | Qwen3-ASR, even if it's slow or its speed isn't known. |
| Parakeet (on this computer) | `local/parakeet-tdt-0.6b-v3` | Parakeet, even if it's slow or its speed isn't known. Qwen3-ASR stands by. |
| Google Gemini 4 Hydrogen | `google/gemini-4-hydrogen` | Google Gemini 4 Hydrogen |
| Google Gemini 3.5 Transcribe | `google/gemini-3.5-transcribe` | Google Gemini 3.5 Transcribe |
| OpenAI GPT Transcribe | `openai/gpt-transcribe` | OpenAI GPT Transcribe |
| Deepgram Nova-3 | `deepgram/nova-3` | Deepgram Nova-3 |
| AssemblyAI STT 3.7 | `assemblyai/assemblyai-stt-3-7` | AssemblyAI STT 3.7 |
| Speechmatics Enhanced | `speechmatics/enhanced` | Speechmatics Enhanced |
| Rev AI Machine Transcription | `revai/machine` | Rev AI Machine Transcription |

If the online model you picked can't take a recording, AI Model Routing tries Qwen3-ASR, then the other online models in the order above, then the app's own recognizer if it has one. Only engines that are available and allowed by your [audio privacy setting](#privacytranscribemedia) can take the recording. Run `ck health colliculus --verbose` to see why a model you picked isn't available.

If you find `voice_message_order` or `local_speech_model` in your settings file, they still count as long as `voice_message_model` isn't set. Versions before 0.2.5 don't know `voice_message_model`: if you go back to one, remove that line from the file, or Voice and Media stays at "Starting up".

The tuning settings below show at the expert level.

### `/provider_rate_per_min`

A cap on requests per minute for each provider, for accounts that rate-limit. No cap by default. Each cap is at least 1 request per minute. Key a cap by the provider an engine is declared under, the one the Desktop app shows for it (for example `openai-platform`).

### `/transcribe_concurrency`

How many transcription jobs run at once. Default: 2.

### `/realtime_concurrency`

How many calls and live dictation sessions run at once, together. Default: 4.

### `/queue_depth`

How many jobs may wait. Default: 32.

### `/queue_full_retry_ms`

How long a caller is told to wait when the queue is full, in milliseconds. Default: 5000.

### `/interactive_max_s`

Clips up to this length, in seconds, count as interactive: a slot is kept free for them, so a long recording can't hold up a short voice message. Default: 120.

### `/vendor_timeout_s`

How long a whole job may take at the provider, in seconds: sending the file, waiting for its turn, the work itself and fetching the result. Default: 300, which is five minutes.

Jobs that a provider works on for longer have their own limits, and this setting doesn't change them: videos 30 minutes, images from Black Forest Labs, Bria, fal and Ideogram 10 minutes, and transcripts from AssemblyAI, Rev AI and Speechmatics 15 minutes and a quarter of the recording's length. When the time is up, Voice and Media tells the provider to stop if the provider allows that. If the computer slept past the limit, Voice and Media still asks for the result for ten minutes after it wakes up.

### `/renewal_retry_ms`

A long job, call or dictation keeps its permission from AI Model Routing by renewing it. If a renewal is refused, this is how soon it is tried again, in milliseconds. The reports that a call or dictation sends to AI Model Routing use it too: each may take this long and is then sent again. Anything below 250 counts as 250. Default: 5000.

### `/pack_max_bytes`

The most spelling hints (names of Fonsos, projects and modules) sent with one recording, in bytes. Default: 65536.

## Commands

Voice and Media has no `ck` commands of its own. To check on it:

- `ck health colliculus` shows its status and a one-line summary when something is wrong; add `--verbose` for the full detail line. Before an update it shows there what is still under way: calls and dictation (`realtime lane in-use`), waiting and running jobs (`jobs waiting`), and your Fonsos' media orders (`media orders open`).
- `ck module logs colliculus` shows its log.
- `ck module restart colliculus` restarts it, for example after you change its settings.
- `ck synapse models list` shows which speech models are installed on this computer, and `ck synapse models download <id>` installs one.

## Troubleshooting

- If Voice and Media says its database is damaged, voice messages, calls and media won't work. Run `ck doctor` to see what to do.
- `ck doctor` checks Voice and Media's store on disk without changing it. If it says that the store is in use, that's normal while Voice and Media runs. To check it anyway, run `ck module stop colliculus`, then `ck doctor --full`, then `ck module start colliculus`. If the check reports an interrupted write, Voice and Media will undo the write the next time it starts.
  - **"Can't read its store" or "Failed its integrity check" (with `--full`):** stop Voice and Media with `ck module stop colliculus`, rename `media.sqlite` in its data folder and keep the old file. Then run `ck module start colliculus`. It begins with an empty store: you lose access to the jobs that were waiting, results from the last 24 hours that no app has fetched, and costs that Spending Tracker hasn't read yet.
  - **"This store was written by a newer version of Voice and Media":** the installed version is older than the one that ran last. It doesn't start and changes nothing in the store. There are two ways on:
    - Run `ck upgrade` to install the newest release.
    - If you went back to the older version on purpose, put back the copy of `media.sqlite` that was made before the update. Run `ck module stop colliculus`, rename `media.sqlite` in Voice and Media's data folder, together with `media.sqlite-journal` if that file is there, put the copy in its place, and run `ck module start colliculus`. Put back only that file. Leave `media.sqlite.usage-high-water` as it is, because it shows Voice and Media that the store is an older copy. Jobs, results and costs from after the update aren't in the copy.
  - **The data folder or store can be read by other accounts (Linux and macOS):** choose Fix it beside the finding on the doctor page, or run `ck doctor --fix` and follow the instructions. The fix makes them readable only by you.
- **Voice messages are transcribed on the phone, not by your computer or a cloud engine:** no speech engine is available. Install a speech model on your computer (`ck synapse models download qwen3-asr-1.7b`), or check that Credential Vault holds an OpenAI or a Google key and that `/privacy/transcribe/media` isn't `local_only`.
- **Voice messages still go to a cloud engine although a speech model is installed:** Check **Voice message model**. Automatic only puts Qwen3-ASR first if it's fast enough. If you picked a specific model and it can't be used, `ck health colliculus --verbose` gives the reason.
- **A transcript made on this computer is nonsense:** Parakeet may not know the language. Pick Qwen3-ASR or an online model under **Voice message model**.
- **Dictation, a call or a job is refused with `privacy_local_only`:** you chose to keep that kind of media on your devices, and only a cloud engine could handle it. Change the choice under Privacy if you want to use a cloud engine.
- **"Can't take calls right now":** the Fonso's host program can't answer side questions yet, or the Fonso hasn't replied since it restarted. Try again after it has replied once.
- **Every provider is unavailable:** check your internet connection and, if you use one, the proxy, because Voice and Media never goes around a proxy that doesn't answer. If the proxy is at fault, a Fonso's failed task says so, and `ck module logs colliculus` shows the reason.
- **A call has no sound, but other jobs work:** the phone reaches the provider directly. The network your phone is on may block that; try another network.
- **A call ends with `vendor_billing`:** the credit on your provider account is used up. Add credit there, then call again.
- **Names come out wrong:** only the names of your Fonsos, projects and modules and a few words of CortexKit itself are sent as spelling hints. A speech model on your computer uses at most 30 of them. For those, check that `/privacy/transcribe/bias_remote` (voice messages and a Fonso's transcripts) is `true` and that the speech engine accepts names. Live dictation doesn't use spelling hints.
- **Health says it is starting up:** for the first 30 seconds that's normal. If it takes longer, the health details name what it is waiting for. When it waits for settings, check in the desktop app's Settings page whether a change needs your approval.
- **Health says "Waiting for settings" and names a setting:** Voice and Media can't start with that setting, for example because it no longer exists or its value isn't allowed. `ck health colliculus --verbose` shows the name and the reason. Open Settings in the desktop app and choose another value, or remove that line from `cortexkit/colliculus.jsonc` under your configuration home. Voice and Media then starts by itself.
- **Calls are refused because the chosen call model isn't announced yet:** AI Model Routing doesn't know your choice yet, and Voice and Media doesn't use another model instead. It tries again by itself. If CortexKit is too old for this, the refusal says so: update it, or choose the default call model.
- **Health lists engines as "not tried yet":** you have a key for them, but they have never run on this computer. That's no fault.
- **An engine is switched off because its reply couldn't be read:** choose another model. After a day, Voice and Media tries the engine again. The reply can also have come from something between you and the provider, such as a hotel network's sign-in page.
- **"Spending on your other computers can't be checked right now":** your limits count what you spend on all your computers, and Spending Tracker couldn't read the others' totals. The limit may not be reached. Try again in a minute, or look in Spending Tracker what it does in that case.
- **A Fonso's media request is waiting:** it is waiting for your answer on its approval card. Answer the card, or give that Fonso an allowance in Spending Tracker so later requests start at once.
- **A Fonso's media request fails with `price_unknown`:** Model Catalog has no price for that model yet, so the spend can't be checked. The Fonso can pick another model.
- **A job fails with a rate limit:** the provider is limiting your account. AI Model Routing holds that key for a while and uses another key for the same provider if you have one; otherwise wait and try again.
