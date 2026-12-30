# Design

Why the library is the way it is, and the rules a change must not break.
Where things are is in the `MAP.md` files, how to use them is in `README.md` and the doc comments.

## Roles

| Role | Where | What it uses |
|---|---|---|
| Store | server | disk, database, HTTP source, answers over the protocol and HTTP |
| Cache | phone | the same engine, with our server as the source |
| Client | browser (wasm) | only the types and calls of the protocol |

An audiobook goes from a URL to the server and on to the phone or the browser.
Each link reads from the one before it without waiting for the end of the download.
The phone keeps the same SQLite index as a server, so there is no second implementation.

Outside the library: users and rights, transcoding, thumbnails, user interface.

## Crash safety

The row in the database appears before the file and goes after it, so the disk never holds a managed file the database does not know.

- Create: the row, then the file.
- Data: the bytes, `fdatasync`, then the range in the database.
- Complete: `fsync` of the file, then the state `Complete`.
- Delete: the mark on the file and everything derived from it in one transaction, then the disk, then the rows.

What opening a store does with the unfinished:

| Found | Done |
|---|---|
| marked as deleted | the deletion is finished |
| `Partial` with a source | goes on from the confirmed ranges, if the application turned on `auto_resume` |
| `Partial` without a source | stays and waits for the upload to go on; a rule by age removes abandoned ones |
| `Recording` with bytes | becomes `Complete` with `interrupted = true` |
| `Recording` without bytes | the row is removed |
| `Complete`, no file, has a source | back to `Partial` with nothing loaded |
| `Complete`, no file, no source | `Missing`; `Complete` again if the file comes back |
| a file without a row | only reported |

Unknown files are not deleted by themselves, because the cause may be a database that was lost or restored from an old copy.
A mark with the id of the store lies in its directory, and a store whose mark is absent or different does not open: the disk is probably not mounted.

## Flags

- `locked`: neither a rule nor the application can delete the file until the flag is taken off.
- `sole_copy`: there is nowhere to get the file from again; only rules that say so touch it.

The flags are independent, and `sole_copy` is not derived from the presence of a URL.
For everything but downloads the application must name the `CopyKind`, so that a forgotten setting cannot lose data.

## Deletion by hand

- A locked file, a file derived from a locked one or with a locked one derived from it, and a running recording are refused.
- A file nobody reads goes at once, and its download or upload stops.
- A file being read vanishes from lists, statistics and search at once, but the open readers finish.
  The download goes on for them; when the last one closes, or at the next start, the file is erased.
- Every Range request of a browser and every `PlayFile` is a reader of its own, so a seek in a deleted file gives 404 there.
- An external file is only forgotten.

## Downloads

- One download per file, whatever the number of readers; their positions decide what comes first.
- A reader who waits does not wait for a free slot.
- By default a file is loaded in full.
  With `set_read_ahead` only a window ahead of each reader is, and a file nobody reads is not loaded at all.
  A download that waits for a reader takes no slot and does not protect the file from cleanup.
- A 200 answer to a Range request is never written at an offset.
- When the version of the source changes, what is loaded is thrown away.
- Headers for the source lie in the database as plain text, and never appear in `FileInfo`, the protocol, logs or errors.
- A redirect to another host loses `Authorization` and `Cookie`; all other headers go along, secret ones too.
- `HttpSource` refuses private addresses, also after a redirect.

## Cleanup

- Without rules nothing is ever deleted, not even what was listened to.
- A rule checks a file again right before it deletes it, because the plan may be out of date.
- A limit counts only the files of its own rule, and locked ones too, for they take space.
- A file goes together with everything derived from it, so a protected derived file protects its parent.
- A file that is read, loaded or written is never deleted, nor is an external one.
- A limit that cannot hold because of protected files gives an event; the protection stays.

## Phone

The files belong in a private permanent directory of the application, not in the cache of the system, which the system may erase.
Exclude that directory from backups.
The application marks a book with `set_consumed`, and a rule deletes it at once or after a delay.
The server simply has no such rule, so the book stays there.

### Mobile network

The queue of `pv_link` holds 1024 chunks of 16 KB per priority by default, and cancelling a stream does not take out what is queued.
After a seek the phone therefore first gets up to 16 MB of old data.
Set `ServerConfig::queue_capacity = 16` on the server.

Measured with `tc netem` on a book of 60 MB, in milliseconds:

| Network | Queue | Window | First byte | Seek |
|---|---|---|---|---|
| 20 Mbit/s, RTT 50 ms | 1024 | none | 300 | 7100-9200 |
| 20 Mbit/s, RTT 50 ms | 32 | none | 305 | 460-510 |
| 20 Mbit/s, RTT 50 ms | 8 | none | 307 | 210-300 |
| 20 Mbit/s, RTT 50 ms | 1024 | 2 MB | 307 | 140-220 |
| 5 Mbit/s, RTT 100 ms | 1024 | 2 MB | 650 | 3800 |
| 5 Mbit/s, RTT 100 ms | 16 | 2 MB | 820 | 1100-1200 |
| 5 Mbit/s, RTT 100 ms | 16 | none | 670 | 1100-1200 |

What is loaded already opens in 3-10 ms.

## Protocol

- The application decides about rights through `Access`; a file a client may not see does not exist for it.
- The path on the server, the origin of a file and the text of a download error are never sent to clients.
- One origin in one `namespace` is one file, so users who must not learn of each other's files need namespaces of their own.
- There is no request for a list: the first update of the `Files` collection is the list.
- An upload is many `WritePart` requests, because a stream of `pv_link` must fit into `request_timeout` as a whole.
  The size of a part grows on a fast connection and shrinks after a timeout.
- Bytes of an upload that are written are never overwritten.
- `DownloadFile` has the lowest priority, `PlayFile` the one of streams.
- A player in a browser should ask `PlayFile` for small parts: a stream nobody reads stops the whole connection.
- Without a connection downloads and uploads wait instead of failing.

## Links for browsers

The client asks for `CreateLink` over the protocol, the application checks the rights, and the browser opens a URL with a signed token.

- A token works many times until it expires, because a player sends many requests; the time is checked at the start of each.
- HTML, SVG and other types that can run scripts are always sent as attachments.
- A range of a file whose size is not known yet ends where the bytes end now, and the player asks for the next one.
