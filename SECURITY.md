# Security

## Reporting a vulnerability

Report vulnerabilities privately through GitHub's private vulnerability
reporting for this repository. Open the repository's **Security** tab, choose
**Report a vulnerability**, and submit a private report:

https://github.com/cortexkit/colliculus/security/advisories/new

Include the affected commit (`ck-colliculus --version`), the platform, the
steps to reproduce it and what an attacker gains. Remove provider keys,
recordings, transcripts and other private content from logs and examples. Do
not open a public issue, pull request or discussion for an unpatched
vulnerability.

## Threat model

Voice and Media (`ck-colliculus`) sends a person's audio, text and images to AI
providers and spends money with that person's provider keys. It runs as a module
supervised by the local CortexKit daemon, in the user's own account.

### What it trusts

- **The local daemon** names each caller. Voice and Media doesn't take a
  caller's identity from the request. An agent id that an app sends with a job
  only labels its cost and never grants access.
- **The user's account and operating system.** A program that runs as the same
  user can read the user's files and inspect processes. Voice and Media doesn't
  defend against that.

### What it defends

- **Provider keys.** They are read from Credential Vault for each request, held
  only in memory, and never written to disk or logged. A key is sent only to an
  address that Credential Vault allows for it, checked again just before
  sending. If Voice and Media doesn't know who issued the certificate of a
  provider's server, it accepts an issuer on the computer's own certificate list.
  An antivirus program or a company network that has put its certificate on that
  list can therefore read the connection, including the key.
- **Spending.** Without a valid approval from AI Model Routing, no key is read
  and nothing is sent to a provider. With Spending Tracker installed, a Fonso's
  own request for images, video, speech or a transcript also needs the
  Tracker's decision, and is refused when the Tracker doesn't answer. A
  person's own voice messages, dictation and calls wait a few seconds for it and
  are then refused, too, if the person has set a limit. They go ahead without an
  answer if the Tracker said before that there is no limit, or if it's switched
  off or not installed. A call or dictation that is already running goes on for
  up to five minutes without an answer.
- **Live dictation.** Only the Alfonso desktop app and CortexKit's own modules
  on this computer can use live dictation; Connected Devices can't.
- **Privacy choices.** The user chooses for each kind of media whether it stays
  on their devices. Voice and Media itself then refuses to send that kind to a
  cloud engine, whichever app asks: it asks for no approval, reads no key and
  issues no key for live dictation or a call. It checks a waiting job again
  before sending it. A kind of media without a choice may go to a cloud engine.
  Names go with a recording only if the user allows it. The one exception is the
  speech evaluation that a local operator starts by hand on their own recordings:
  it sends those recordings and names whatever the choice is.
- **Results and recordings.** Each caller reads only its own jobs, and a Fonso
  only its own media tasks. The store, `media.sqlite`, is readable only by the
  user. It isn't encrypted, so protect the computer's disk. Recordings
  and other uploads are deleted about an hour after the job ends and they were
  last read. Texts and generated files are deleted 24 hours after the job ends,
  large files about an hour after they were last read. One line per job or call
  stays for 30 days to account for its cost. Dictation records hold no spoken
  text. The record of an OpenAI or Gemini call holds its conversation during the
  call and while delivery to the Fonso is pending. The records themselves are
  deleted after 30 days. Deleted content is overwritten
  in the store. Something stays longer only while part of its work is
  unfinished, such as a cost line that Spending Tracker hasn't read yet.
- **Calls.** A call key is short-lived and bound to one call. The permission to
  read and write in a Fonso's chat lasts only as long as the call.

All of a user's own paired devices count as one caller: one phone can read a job
of another if it knows the job's random id.

The [module page](docs/module/colliculus.md#security) says what leaves the
computer and what is stored.
