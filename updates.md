# Updates

## Unreleased

## 0.1.19-security.39

### Changed

- The settings store already opened during startup is kept until the database is actually closed or the host selects a different vault. The normal open awaits the driver directly.
- An Object Storage host can prepare a read of the last integrity receipt while the local database opens. Validation still checks the database identity and its current sequence before reusing it.

## 0.1.19-security.38

### Changed

- Local database initialisation waits for the adapter to open without reading the latest journal sequence for diagnostics. The incremental Object Storage integrity check reuses its first sequence read as the upper bound and still verifies the sequence and database identity after checking the changes.
- A host can start opening the local database while it applies its saved settings and then hand the same connection to the ordinary readiness transition.

## 0.1.19-security.37

### Fixed

- When the browser closes the local database connection underneath the plug-in, a replication which fails with "The database connection is closing" no longer repeats the failure at every cycle. The active replicator is stopped, the existing local database is reopened with its contents through the ordinary initialisation, and pending replication resumes from the persisted checkpoint. While the reopen runs, replication requests return quietly. If the reopen fails, or the connection closes again before a synchronisation succeeds, one notice asks for a restart and a check of free disk space, and replication stays suspended until then. Nothing is reset or deleted.

## 0.1.19-security.36

### Changed

- The start-up scan with path protection completes a file and database pair without the per-file check when storage provably holds the listed winner as this device reflected it: a live winner without conflicts, equal non-zero size, even modification times, a provenance record from a reflection of that revision with no pending publication, an unchanged file-system modification time, and no pending start-up receipt for the path. Neither body is read. Every other pair takes the full check as before. A large vault spent minutes on the check at every start, and receiving journals slowed while it ran. A file below one mebibyte rewritten while the app was closed with the same size and exactly the same modification time is not detected by this scan.

## 0.1.19-security.35

### Fixed

- A sensible merge keeps one copy of a block which both merged sides add. When one side had replaced existing lines with the block and the other inserted it as new lines, the line diffs aligned the two copies differently and both were kept, so merging two branches which carry the same addition one after the other stacked a second copy beside the first. Only a run of lines identical to a neighbouring run which covers the other side's whole insertion is dropped; different lines, an addition which only shares a prefix or suffix with the other side's, and a block repeated next to a copy in the common revision are kept.
- During an early receive, a revision which recreates a file is written when the database winner for its path is a deletion and storage holds no file. Such a path has nothing local to protect, but it was prepared as an existing file, so the reflection was refused for every later revision until another deletion arrived. A file deleted locally while its database entry is live is still preserved.
- Microsoft Office owner files, whose names start with `~$` and end with an Office extension, are never synchronised: they are not stored from storage, not reflected from the database and not touched by the start-up scan, whatever the settings. Existing database entries for such files are left as they are.
- A revision whose content an Object Storage removal record took from the remote is no longer reported with a notice when it cannot be read. The journal client remembers, in memory and bounded to the latest 10,000, the chunks named by the removal records it acts on, and a reflection whose missing chunks are among them logs at verbose level and writes nothing. Content missing for any other reason still gives the notice.

## 0.1.19-security.34

### Fixed

- A received file of at least 50 MiB which storage already holds no longer stays pending. When the record of the file names the only current revision, with the size and modification time the file system shows, the preparation before an early receive and before a deferred scan accepts it without reading it, and the reflection which follows writes nothing. A record written while storing storage into the database was refused there, so the document was tried again before every synchronisation without end. A large file whose record names another revision, which has a conflict, or whose size or modification time has changed still stays pending.
- The package resolves the patched `minimatch` 11.0.10, with `@isaacs/nonrecursive-glob-match` 1.1.0, and the test toolchain resolves the patched `cross-spawn` 7.1.2, keeping the release audit free of GHSA-cf2h-pxjq-68xw, GHSA-c859-jr93-m5j4, GHSA-hqmv-qgp3-jx75 and GHSA-ghv9-86vm-4v8m.

## 0.1.19-security.33

### Changed

- An Object Storage synchronisation sends the local changes once its listing shows the remote of the device's journal history, before it receives the journals with documents, and sends again after that receive. A failed listing still sends nothing, and a device without such a history, or a remote which holds none of its journals, still receives first.

### Added

- `sendLocalChangesNow()` on the replicators sends the local changes beside a running Object Storage receive once its listing has been accepted. It answers `nothing-to-send` locally when nothing is pending, `needs-replication` when the host should request a replication instead, and `failed` when a send did not succeed. Other replicators answer `needs-replication`.

## 0.1.19-security.32

### Fixed

- A device's own consecutive saves of a file stay one revision chain. When the Offline Scanner or a queued reflection reflected the device's own winner while a later save was not yet stored, the later content became a conflict on the parent of that winner, and a reflection which found storage unchanged could record an older revision over a newer store. Conflicts with revisions made elsewhere are still preserved.
- Every write forced onto an explicit base revision, which can create a sibling of the winner, is logged once and kept in a device-local ring of the latest 50 entries, read with `getForcedSiblingWrites()`.

## 0.1.19-security.31

### Fixed

- A saved revision records the size of the exact bytes it stores. A file rewritten between its stat and its read no longer produces a revision whose recorded size differs from its content, which receiving devices refuse to write.

## 0.1.19-security.30

### Fixed

- Binary files compare their decoded bytes with the revision previously displayed on the device. Unchanged content no longer creates a conflict beside a newer incoming revision. Offline preparation and explicit conflict selections use the same comparison; actual local edits remain preserved on their original branch.

## 0.1.19-security.29

### Fixed

- An empty file which a device wrote from the database is replaced by a later revision made on it, without a conflict. A file which was emptied on the device is preserved as a conflict as before.

## 0.1.19-security.28

### Fixed

- An incoming deletion whose original local baseline was unknown can finish preparation when the file is absent from both the storage cache and filesystem and the database entry is deleted. Existing files, live entries, and uncertain publication states remain protected.

### Changed

- Object Storage startup preparation reads the local checkpoint alongside the remote listing. The first replication cycle reuses it only while its store, backing database, write counter, and freshness remain valid. Stopping preparation discards its result and drains the local read.

## 0.1.19-security.24

### Added

- Object Storage hosts can explicitly prepare encrypted journal indexes and read immutable attachment chunks on demand. Bounded file reconstruction reads the authenticated remote content without using the local chunk cache, applying unrelated document revisions, or advancing replication checkpoints. The host retains original files, exact chunk descriptors, and its content-integrity checks.

## 0.1.19-security.21

### Fixed

- Object Storage conditional writes use the quoted strong token when an R2 read wraps its ETag with `W/`. The server still evaluates `If-Match` atomically and rejects stale tokens, preserving concurrent milestone changes and recovery locks.

## 0.1.19-security.20

### Fixed

- An accepted Object Storage device reports its running plug-in build in a recovery-locked milestone without unlocking the remote. The build entry is written only when it changes, using the milestone's ETag so a concurrent lock or device-list change cannot be overwritten. Rejected or incompatible devices still cannot update the locked milestone.

## 0.1.19-security.19

### Fixed

- A file with a text suffix whose bytes are not valid UTF-8 is stored and restored as binary, preserving its original bytes. Valid UTF-8 retains text handling, including a byte-order mark and CRLF line endings. An explicit binary datatype takes precedence over the suffix; legacy inline entries retain the suffix fallback.

## 0.1.19-security.18

### Improved

- An Object Storage receive reads the small `_remote-change.json` object before it lists the remote. It reuses its last complete listing while that opaque marker is unchanged and the listing is less than ten minutes old. A send writes one new random marker after it stored any journals, including after a later step of the send failed, and a successful cleanup record does the same. A missing marker supports clients from earlier releases; a marker which cannot be read or parsed causes a full listing. A marker write which fails does not fail the journal upload, and the mandatory full listing at ten minutes discovers the change. A clock which moved backwards also causes a full listing. The receive order, deferred large-chunk work, and cleanup's fresh verification listings are unchanged.

## 0.1.19-security.17

### Fixed

- A mobile Object Storage cleanup no longer accepts a completed scan after its ten-second budget expired during the final database page, conflict read, or chunk traversal. It leaves the earlier assessment in place and retries on a later eligible cycle instead of removing journals from a stale partial decision.
- A send pass no longer advances its checkpoint when the database does not return one of the unknown revisions requested by `bulkGet`. The pass stops and retries that revision, so a transient per-revision read error cannot permanently skip a local change.
- The local-change preflight and the connectivity check which immediately follows it share one fresh checkpoint read. A later cycle reads the store again, and a concurrent checkpoint reset still invalidates the held copy.

## 0.1.19-security.16

### Fixed

- With Object Storage, a device which has received very many changes sends its own changes again. To find what to send, `JournalSyncCore` looks through every change of the local database since its last send, a hundred at a time, and that includes everything the device has received. It read its whole checkpoint before each batch, read the document of every revision before it left out those the checkpoint knew, and stored how far it had come only when something was uploaded or the pass ended. On a device with a long history a pass took longer than the application stays open, and the next one began at the same place. Now a send pass reads the checkpoint once. Revisions which the checkpoint knows are left out by their keys before any document is read (`_createJournalPack`), for each leaf revision as before, so a batch in which nothing is unknown reads no document. During a long run of known changes the position is stored about every half minute (`CHECKPOINT_WRITE_INTERVAL_MS`), at the sequence at which nothing waits to be uploaded: what waits in the buffers is uploaded first, and the position follows it. A pass which is cut off goes on from the stored position; one which is cut off before the first begins where it began.
- With Object Storage, the checkpoint is read from the store once in a cycle, instead of several times and once more for every received journal. The checkpoint is one record which grows with everything a device has received and sent, so each read costs more the longer a device has synchronised. During a cycle a client now answers from a copy in memory. Every client in the process counts its writes of the record, so a write by another client, such as a reset of the history from a maintenance pane, is seen at the next access, and the record is read again; a transfer still stops on a reset, and nothing from before it is recorded after it. The check before a cycle, `ensureCheckpointCachesAreFresh()`, reads the record from the store, whatever the client held, and keeps the copy for the transfer which follows it, for half a minute at most. The copy is given up when the transfer ends, so the next cycle begins with what the store holds. Outside a cycle every access reads the store as before.
- With Object Storage, what a receive stores is registered in the checkpoint in memory and written with the next write of the record: about every half minute, with every update which records an upload or removes history, and when the transfer ends. It was written three times for every received journal, and each write stores the whole record. What is on disk can therefore lag behind what was received, and never runs ahead of it: after the application was cut off, the journals whose registration was not written are fetched and applied again, which stores nothing twice. The format of the record is unchanged, and nothing is taken out of it.

- On Android, a file no longer reaches other devices as empty because shared storage reported it as empty for a while. That storage can keep a freshly written file at size zero for minutes, occasionally longer, while its content is already on disk, and every reader then sees nothing. The empty read was stored as a revision and replaced the real version everywhere, both for a file created on the device and for one this device had just written while receiving it.
- After writing a received file with content on Android, the file handler reads it back, and while it reads as empty writes it again, at most three times. Writing again corrects the stale size at once. Only the file just written is rewritten, and only a read of zero bytes counts; a received empty file is expected to read as empty. Large binary files which are written in parts (from 16 MiB, `LARGE_BINARY_STREAM_BYTES`) are not read back and rewritten this way; an empty read of such a file is still never stored over its content in the database.
- On Android, a read of zero bytes of a file whose database entry has content is never stored, neither as a revision nor as a conflicted revision. Content which appears is stored as an ordinary change. Deliberately emptying such a file on the device therefore no longer reaches other devices; deleting it still does.
- On Android, a new file, or one which is empty in the database, is stored empty only after it has stayed empty through checks after 3 seconds, 15 seconds, 1 minute, 5 minutes and 15 minutes. Content which appears meanwhile is stored at once. A file which really is empty is therefore synchronised about 21 minutes late, and only if the application runs that long; otherwise the next scan starts the checks again. An empty file which this device itself wrote while receiving it is not held back.
- One confirmation runs per path, and every operation which arrives meanwhile waits in it with its original arguments: stores, stores on a selected revision, and incoming revisions or deletions. Incoming ones run first, once content appears or the checks have passed, and are then applied without preserving the empty read as a conflict. A storage event which reads the file with content runs what waited before it is stored itself, and then reads the file again. Waiting operations run under the same per-path lock as storage events. A check which fails does not settle the confirmation; the next check decides.
- A rename does not delete its source from the database until its target is stored, and a target which stays empty is never stored over a source with content. The source then stays in the database, so the scan of the next start may show the old file again next to the new one: a duplicate, not a loss.
- The confirmations stop when the host unloads. After that nothing waits: an empty read is not stored, a store or rename reports failure, and an incoming change over an empty read is not applied. The scan of the next start reconciles those files.
- Files read with content are handled as before. On every other platform the observable behaviour is unchanged. Internals shared with them were restructured: the preservation of unsynchronised storage content, the application of a database deletion and the rename, which now deletes its source in a separate step. Tests lock their behaviour on other platforms.
- A received deletion or revision of a file of at least 50 MiB (`LARGE_FILE_BYTES`) no longer reads the whole local file to look for unsynchronised changes when this device's record shows that the file still holds a revision which the incoming one was made on: the record was written when this device reflected that revision from the database, the revision is in the incoming revision's history, and the file system itself still reports the modification time and size recorded with it. Reading such a file whole for a deletion could exhaust the memory of a mobile device. Smaller files, files without such a record, and files changed since are compared by content as before, and a local change is still preserved as a conflict. `DatabaseFileAccess.isRevisionInHistory()` decides the history from the revision tree without loading content; hosts without it keep the content comparison.
- The full scan processes pairs where either side is at least 50 MiB one at a time, beside the other pairs, which keep a concurrency of ten.
- The storage-event queue handles files of at least 50 MiB one at a time, as their events report their size, while smaller files keep their concurrency. Storing several such files at once, for example three files of 700 MB which appear in the Vault together, could exhaust the memory of the host. The limit also applies to events restored at start-up and to those the full scan queues again. Events of one path keep their order, and batching is unchanged.
- The full scan hands the pairs which failed over for another attempt. Entries which could not be written to storage, by result or by error, go to `ReplicationService.parseSynchroniseResult()`; storage files and offline deletions which could not be stored into the database are queued again as revalidated storage events through `StorageAccess.appendStorageEvents()`. Anything else, and anything the host cannot take or fails to take, is tried again by the next full scan. The scan still returns `false` when a pair fails.
- The full scan reports its outcome to its own caller: `FullScanOptions.outcome`, and a new third argument of `scanVault()`, receive how many pairs failed and how many of them each queue took, once the whole scan has returned. The scan clears the object first, so one reused from an earlier scan never reports that scan. A scan which could not run, or an error at any point, leaves the outcome empty.
- `prepareDatabaseForUse()` completes the preparation after a scan which returned with only failed pairs when the host asks for it with the new `completeAfterFailedPairs` option of `initialiseDatabase()`. It then dispatches `onDatabaseInitialised()` with the usual error handling, releases the current batch waits and sets readiness, and hands the scan's outcome to the host. It clears that outcome before the scan, so an outcome left by an earlier scan cannot complete a preparation whose scan did not run. Without the option, a failed scan stops the preparation as before.
- A binary file deleted in storage no longer has its content loaded from the database to confirm that the winning revision is here before the deletion is stored: its chunks are checked in small batches without holding them, through the new optional `DatabaseFileAccess.inspectBinaryContentFromMeta()`. Loading a large file whole could exhaust the memory of a mobile device. Text files, and hosts without that method, load the entry as before.
- `LiveSyncLocalDB.inspectDBEntryBinaryContent()` tells whether a binary entry can be written in parts, has a chunk missing, or needs the general loading path, without holding or decoding its content. `getDBEntryFromMeta()` takes the level at which a failed load is logged, so a caller which reports the failure itself can log it quietly.
- A host which has begun to unload no longer starts a replication, processes a storage event or applies a database change to storage. `AppLifecycleService.markUnloaded()` records the unload and cannot be undone; from then on `hasUnloaded()` is true, `isReady()` is false and `isSuspended()` is true, whatever marks the service ready or resumed afterwards, so everything which already waits for readiness or respects suspension stops as well. `ControlService.onUnload()` marks it before anything is awaited, where the flag behind `ControlService.hasUnloaded()` used to be set only after the unload handlers had run. `ReplicationService.replicate()` and `replicateByEvent()` then return `false` without recording a request or taking the replication lease, a cycle which was waiting for its turn ends at its readiness check, and pending replication is not resumed. A replication cycle is now counted from the moment it begins to prepare (`ReplicationService.replicationCycleCount`), and its readiness check and request both stop if the host unloads while a handler is awaited, so a cycle in its pre-flight neither looks idle nor opens a replication after the unload; a replication which the unload ended is not reported as failed. `ControlService.onLoad()` and `onReady()` do nothing once unloaded, so a layout which becomes ready after the unload opens and scans no database. `StorageEventManagerBase` neither queues nor processes an event when its new optional dependency `appLifecycle` reports the unload, and stores no snapshot of its queue afterwards, so a queue which was not empty at unload is what the next start restores. `KeyValueDBService` closes its store for good when an unloading host's database closes and never reopens it, so a late write from the old instance cannot replace what a new instance stored. `ServiceFileHandlerBase` stores no storage event and applies no database entry after `EVENT_PLUGIN_UNLOADED` — checked again inside the per-path lock and after the content is gathered — and stops the check of a file which was stored while empty. The scan of the next start reconciles what was left.

### Improved

- With Object Storage, large content no longer delays documents. A send puts every chunk whose serialised size is at least 16 KiB (`BULK_CHUNK_MIN_BYTES`) into journals of its own, named with the suffix `-chunks.jsonl.gz` (`BULK_JOURNAL_SUFFIX`), which hold nothing but chunks and are uploaded before the journal with the documents and the small chunks of the same batch. Their format is that of any other journal, so a client of an earlier release reads them like the others, in upload order. The checkpoint advances only with the last journal of a batch, so a send which stops between the two journals sends the documents again and replaces nothing which is stored.
- A synchronisation (`JournalSyncCore.sync()`) receives the journals which can hold documents first, in upload order as before, then sends the local changes, and then fetches journals of large chunks, smallest first, for 15 seconds (`BULK_RECEIVE_BUDGET_MS`). The time is checked between journals, so a journal which was started is finished and every round fetches at least one. The next synchronisation goes on where this one stopped. The result of the synchronisation is that of its send. A journal which can hold documents is never applied out of upload order, so the order in which revisions of a document are applied is unchanged; journals of earlier releases, which hold large chunks beside documents, are applied in upload order as before. A journal named as holding only chunks which holds a document is not applied.
- A journal of large chunks which cannot be received is left to be tried again, and the receive goes on with the next one; two failures in a row end it. Journals which failed are tried after the others the next time, those which failed least often first, so that journals which stay broken cannot keep the others from being reached, and the second failure in a row of a journal is logged once as a notice. A reset of the journal history ends the receive without counting as a failure of a journal. A journal which is listed but no longer stored is passed over.
- What a client holds against a journal of large chunks, that it refused it for holding a document or how often its receive failed, is forgotten when the client is pointed at another remote, when the journal history is reset, and when `ensureCheckpointCachesAreFresh()` takes the remote for wiped. A remote which was built again can hold another journal under the same name.
- `LiveSyncAbstractReplicator.mayReceiveDeferredContent` is a function which the host may replace to hold the fetching of large chunks back, for example while a mobile application is hidden. A synchronisation asks it before each journal of large chunks, so a round which is running ends after the journal in hand. Receiving the documents and sending are not held back.
- `JournalSyncCore.receiveRemoteJournal()` called on its own, as when a database is restored, receives the journals with documents and then every journal of large chunks, whatever the host answers, and reports success only when all of them were received.
- `MinioStorageAdapter.listObjectsInUploadOrder()` lists the objects in the groups and order of `listFilesInUploadOrder()`, each with its size. `IJournalStorage.listObjectsInUploadOrder()` is optional: with storage which lacks it, every journal is applied in upload order, or by name, as before.
- `LiveSyncAbstractReplicator.hasDeferredRemoteContent()` tells whether content is still to come which the replicator puts off: large chunks which it has listed, not received, and expects to receive. A journal whose latest receive failed is not expected, and before the remote has been listed the answer is that there may be. `takeDeferredReceiveContinuation()` tells whether the last replication received such content, clearing that answer. A host uses the first to tell a document which waits for large chunks from one whose chunks are missing, and the second to start the next replication at once. Only the journal replicator ever reports either.
- `ReplicatorService.peekActiveReplicator()` returns the active replicator without reporting a missing one as an error, for a caller which only asks the replicator something.
- With Object Storage, the content of deleted files no longer has to stay in the remote for good. A device whose new setting `removeUnreferencedJournalData` is on (off by default; a preference of the device, which neither a setup QR code nor a Setup URI carries) runs a cleaning round at the end of a synchronisation (`JournalSyncCore.sync()`), at most every ten minutes. `JournalCleaner` removes the journals which hold nothing but chunks, none of which a live revision of any document uses: neither a winning revision nor a conflicting one which is not deleted. A journal must be found unused in two rounds at least ten minutes apart. Before anything is deleted, the device checks that its local database has not changed since it was looked through, lists the remote again and stops when that shows a journal with documents which it has not received, and stops when more than a minute has passed since that listing. Whether that minute has passed is decided by the storage's own time, not by the clock of a device: the device stores a small marker, `_assessment-<random>`, before the listing, which must show it, and after it has stored the removal record it asks the storage when it received the two. It acts on its record, and deletes, only when the upload of the record reported success and the record was received no more than a minute after the marker; a record which was stored without that being reported is met in the next listing like any other. The device's own clock is only asked how long it has itself been since the listing, before the record is stored and before the journals are deleted, together with a stop request; a clock which went backwards counts as too long. The marker is deleted when the round ends, or by a later round. On storage which does not report when it received an object nothing is removed. A journal which can hold a document is never removed, and neither is one whose index names no chunk, nor one which the session refused to apply because it held a document. Enable the setting only once every device runs a version which knows it: an earlier client does not read removal records.
- Each journal of large chunks is followed by an index object, `_index-<journal name>`, which lists the IDs of its chunks, compressed and encrypted like a journal, whatever the setting. With it a device which has not fetched a journal can tell whether anything uses its chunks. A journal without an index, as an earlier version made it, is read once by a desktop device when it is at least 1 MiB, at most 256 MiB of such journals in one round; a mobile device never downloads a journal for this. A journal whose index could not be stored is sent once and stays without one. On a mobile device the look through the documents ends after ten seconds, and is not tried again for a day, so a database too large for that is cleaned by desktop devices only.
- A device looks through its documents when a revision which it sends or receives may have left large chunks without a use, which a deletion and a version of a file of at least 16 KiB do, and at the latest a day (`FULL_SCAN_INTERVAL_MS`) after its last look. A file which was large and is replaced by a small version gives no such sign, so the chunks it left are found by that daily look, or by the first round after a restart.
- Before journals are deleted, the removing device stores a removal record, `_removed-<hash>.json.gz`, with the IDs of the chunks, the names of the journals, the time, and the time at which the storage received the marker of that removal (`assessmentStoredAt`). It is stored so that an upload which is tried again cannot move the time the storage reports for it, and it stays in the remote. Every device reads the records it has not read at the start of each receive, also a device without any history. It then no longer counts those chunks as present in the remote, never fetches those journals, even while they are still listed, and no longer counts them as journals it sent. A record which cannot be read fails the receive, so nothing is sent in that cycle; the second such receive in a row is reported with a notice, once in a session. A record which the storage received more than a minute after its marker, or before it, is ignored and only marked as read: the device which made it was suspended in between, and by then a file may use the chunks again. The device which made the record decides by the same rule on the same two times of the storage, so a record is acted on by every device or by none, however wrong the clock of any of them is. Storage which does not report when it received an object leaves a reader nothing to compare, so it acts on every record. Objects whose names begin with an underscore are not journals, so earlier clients ignore indexes and records.
- A send now brings the chunks of a document along when the remote does not hold them. A chunk which is already in the local database gets no new sequence when another document begins to use it, so it was never sent again; after a removal that would have left a file which uses the same content again unreadable on other devices. When a document which is not deleted is packed, each of its chunks which was neither received nor sent, nor packed earlier in the same send, is read from the local database and sent before the document. The chunks are read at most fifty at a time, and fewer when they are large, so that a read brings about 4 MiB into memory at most, and each read is handed on before the next one, so the content of a large file is never in memory as a whole. A chunk which the local database lacks is logged, and the document is sent as before.
- A device remembers for an hour the documents it sent in reliance on chunks in the remote, beside its checkpoint. When a removal record names chunks which such a document still uses, as a winning or conflicting revision, the device sends those chunks again in its next send, read in the same bounded way, also when it has no local changes. `hasUnsentLocalChanges()` reports true while such chunks wait.
- The check for a wiped remote in `ensureCheckpointCachesAreFresh()` no longer takes the remote for wiped when the one journal it looks for was removed alone: it then lists the remote once, and takes it for wiped only when none of the journals this device sent is left.
- A device removes nothing while its local database cannot show what is in use. That is so after a received document could not be stored, which `processDocuments()` reports with a notice and remembers; when the local database and the key-value store which holds the checkpoint do not carry the same identity, a random value which the first round writes to both (`_local/bucketsync-database-identity` and the key `bucketsync-database-identity`); when the checkpoint has looked through more changes than the local database has had; and when the local database holds no file at all. The user is told once in a session. A local database which is moved to another storage adapter does not take its identity document along, so such a device removes nothing until its journal history is reset. `resetCheckpointInfo()` clears all of it, as the device then receives every journal again.
- `JournalSyncCore.sync()` looks through the local changes once more after a round which received large chunks, so that the chunks it stored are passed while the remote still counts as holding them; a later removal record then does not make the device send them back. That send does not run after a stop request, and its result is the result of the synchronisation.
- `hasDeferredRemoteContent()` also answers true while the journals which can hold documents are being received. A document is handed on before the journals after it are read, and one of those may hold its deletion, so a host does not report its content as missing during that receive.
- `IJournalStorage` listings may report `storedAt`, the time at which the storage received an object, and `upload()` takes `abortAfterMs`. `MinioStorageAdapter` supplies both.
- `encodeSettingsToSetupURI()` always leaves `removeUnreferencedJournalData` out.
- Known limits: chunks which a device received with `receiveRemoteJournal()` alone, or in a synchronisation which was stopped after its round of large chunks, are sent back once when their journals were removed before its next send, and removed again later. A journal of large chunks which has an index is taken at the word of that index by a device which has not fetched it. Removal records stay in the remote.
- A device can report the plug-in build it runs in the remote milestone. `DeviceInfo` has two optional fields: `plugin_main_js_sha256`, the SHA-256 in lower-case hexadecimal of the plug-in's `main.js` as the device loaded it, and `plugin_release_number`, the release number which the running build carries. They come from `IAPIService.getRunningBuild()`, an optional host capability which returns a `RunningBuild`; a host without it, or one which returns a malformed value, reports nothing for that value. `runningBuildDeviceInfo()` turns the capability into the two fields, and both the journal replicator and the CouchDB replicator include them in the check before a replication. `ensureRemoteIsCompatible()` writes the milestone at once when either value differs from the device's entry, like any other change of that entry, and removes a value which the device no longer reports. A locked remote is not written, as before.

## 0.1.19-security.15

### Fixed

- With Object Storage, a device applies the journals it has not received yet in the order in which they were uploaded. Since journal names became opaque operation identities, the order by name no longer followed the order of the uploads, so a device which was more than a few journals behind applied them in an arbitrary order. A document could then arrive before its chunks and could not be written until the rest had arrived. A revision could also arrive after one a hundred or more generations newer, whose history no longer reaches back to it; that older revision cannot be joined to the newer history and stayed as a conflict, although it is an ancestor. A conflicted document is not written to storage, so the file stayed missing or stale on that device until the conflict was resolved. `MinioStorageAdapter.listFilesInUploadOrder()` lists the keys by the time at which the storage received them, and fails when a listing leaves that time out. Keys of the same time form one group, whose journals are applied together, so their chunks are stored before any of their documents. `IJournalStorage.listFilesInUploadOrder()` is optional: storage without it has its journals applied by name as before. Journals which are already stored need no change.
- With Object Storage, a journal which is already stored is no longer replaced when its upload is tried again. A retry reuses the name of its earlier attempt, and replacing that object moved the time the storage reports for it past journals which other devices had made on it meanwhile. Journals are uploaded with the new `keepExisting` option of `IJournalStorage.upload()`, which `MinioStorageAdapter` sends as `If-None-Match: *` and reports as done when the object exists. Other objects, such as the sync parameters, are replaced as before.

## 0.1.19-security.14

### Fixed

- With Object Storage, a file whose content did not change is no longer stored as a new revision when only its modification time differs, for example after the start-up scan or after this device wrote a received revision under another time. The file handler compares the content whenever the sizes are equal, and records both times as belonging to the same content. After writing a received revision, it records the time storage shows for the file as the time of that revision, so neither the scan nor the storage event of that write sees a newer file.
- With Object Storage, stores of one device no longer branch from the same revision. The file handler stores an ordinary change on the revision it compared the file with, through `storeWithLiveBaseRevision()`, instead of forcing a child of that revision. When another writer advanced the revision meanwhile, it reads the file and the database again and stores once more: on the new revision when this device's provenance records it, and otherwise, when another device's revision arrived meanwhile, as a conflict beside it. A change stored while a received revision has not been reflected yet is kept beside it as well, instead of being stored over it, when provenance records the revision storage shows and the received revision was made on it. Storage which is unchanged since it showed that revision is not stored at all. The full scan and the second check of a file stored while empty store under the lock of the file's storage events, through the new `IFileHandler.storeFileToDBUnderFileEventLock()`. `storeWithLiveBaseRevision()` without a base revision only creates a document.
- With Object Storage, a conservative merge no longer keeps two different insertions at the same place. They are usually successive states of the same typing, which were stacked as extra lines, so the conflict is left to the user. A merge result names the revision it was merged on and the latest times of the two leaves, and `storeContent()` given that target stores it as an unforced child of that revision, which is refused once the revision is no longer a live leaf. Devices which merge the same leaves therefore create the same revision instead of two merges which conflict.
- A synchronisation cycle with an Object Storage remote reads the remote sync parameters once. The epoch check before the transfer uses the parameters the host read at the start of the cycle instead of reading them again, and the journal client keeps them while the configured remote is the same. The milestone is written only when this device's entry in it changes, or to refresh its connection time after ten minutes, instead of in every cycle: the milestone of an Object Storage remote has no document revision, which was taken for a milestone the remote lacked. `ensureRemoteIsCompatible()` takes the refresh interval, which stays one minute for CouchDB.
- `LiveSyncAbstractReplicator.hasUnsentLocalChanges()` tells whether the local database changed since it was last looked through for sending, without a request to the remote. The journal replicator compares the database sequence with its checkpoint; other replicators report that they have changes.
- On the mobile app with Object Storage, a replication lease which another holder held when the process started is taken over at once, instead of waiting up to 45 seconds for it to expire. Such a lease was left by a process the system closed during a cycle. A lease which another holder acquires later is still waited out, and other hosts wait out every lease as before.
- An active remote configuration which cannot be decrypted, because it was encrypted under an earlier configuration passphrase of the device, is recreated from the decrypted connection settings when they hold a connection of the same type, instead of being reported at every start. It is encrypted again when the settings are next saved. Other configurations are left unchanged.
- `ControlService.isApplyingSettings()` tells lifecycle handlers whether the application is suspended and resumed because settings are being applied.

## 0.1.19-security.10

### Fixed

- A fetch performed in remediation mode can now complete. The mode reflects only the documents modified before the configured moment, and it prevents reconciliation scanning between the storage and the local database. The fetch requested that prevented scan twice and treated each refusal as a failure: once when storing the current files of the Vault beforehand, and once when finalising. A fetch started to recover an earlier state therefore ended in an error, after the local database had been reset and with reflection left suspended. Both scans are now skipped in this mode. The files in storage are also no longer stored in the database first, which would have published the state being replaced.
- The host remains restricted after such a fetch, as it is during an ordinary start in this mode, rather than reporting readiness which its prevented scan cannot support. Received documents are still reflected within the configured limit, and storage events stay unqueued, so local changes are not sent.
- Rebuilding is now refused while remediation mode is active, before the local database is reset. Rebuilding publishes the current storage as the remote, which is the opposite of restoring an earlier state; it previously failed on the same prevented scan once the local database had already been reset.

## 0.1.19-security.9

### Fixed

- A journal history reset no longer gets overwritten by a transfer which is still running. The maintenance actions which reset the sent or received history, or delete the remote, use their own journal client on the same store. A send running at the same time recorded its progress afterwards, so the reset was undone and the changes before that point were never sent again, for example to the cleared remote. A receive re-recorded changes from the old remote as known, so the next send skipped them. Each update which removes history now increments a reset generation in the checkpoint, and a transfer records progress only while the generation is the one it started with. Otherwise the transfer stops as failed, and the next one starts from the reset checkpoint. Checkpoint updates are serialised, so concurrent updates from several clients no longer discard each other.
- Clearing the bucket always resets the checkpoint afterwards. Previously it did so only when journals remained after the deletion, which is normally not the case, so a transfer which started while the bucket was being cleared could record journals of the cleared remote as received or known.
- Resetting the remote from a journal replicator now aborts the running requests of its client and waits for its transfers to settle before the bucket is cleared, so a transfer which started before the reset no longer uploads to the cleared bucket. A cycle which starts later can still run while the bucket is cleared; the reset generation makes it fail instead of recording progress, and a send which joins it reports that failure.
- After another device wiped the remote, this device now scans its local database from the start again. The wipe was detected and the dedupe caches were cleared, but the sent sequence was kept, so changes this device had sent only to the old remote were never sent to the new one. A sync receives the new remote first and skips every revision it already holds. Revisions and chunks which the new remote lacks are uploaded, such as unused chunks or files which the wiping device did not have; a device which should not restore them must fetch the rebuilt remote instead of resuming. A send without a preceding receive, such as sending everything to the remote, uploads the whole local database.
- A reset checkpoint no longer shares its sets with the default checkpoint. An update which added to a set of a checkpoint read from an empty store changed the default, so a later reset kept those entries.

## 0.1.19-security.8

### Fixed

- A storage change made while a host was starting could stay local until the next start. The start-up scan lists storage and marks the application ready before the Vault watcher is registered, so a file created, changed, deleted or renamed after that listing was neither scanned nor watched. Once the watcher has begun, the Offline Scanner now lists storage again and queues the differences through the watcher path as intent to revalidate. A file is not queued when its size is as listed and its modification time is the one the scan recorded, and a path the scan removed itself is not queued. A file the scan wrote may still be queued, for example on a host which does not keep the modification time of a written file; the file handler then recognises it as described below. The listing is kept only until this start-up reconciliation, which leaves the changes to the next scan if the filename case setting changed in the meantime.
- A revalidated storage operation, from this reconciliation or restored from the previous run, no longer stores a file which still holds the revision this device last reflected or stored for it. Storing it published unchanged content as a new revision, or replaced a newer revision which had reached the database but not yet storage. Small files are compared by content; a large file is recognised by its recorded modification time and size, so its content is not loaded. A file without a usable record and every other file are stored as before. A file present while the current revision is a deletion is stored too, so a deletion which reaches the database during start-up may be undone rather than local work lost.
- A revalidated deletion no longer removes a newer revision silently. When storage last displayed an older revision, the deletion is stored on that revision and the newer one becomes a conflict for the usual conflict resolution. Without a record, the deletion applies only when the time of the event, the file as last seen or the moment of deletion, is not older than the current revision, similar to the rule of the Offline Scanner, and the next scan reconciles the path otherwise. As with that rule, clocks which disagree between devices can still decide the wrong way.

## 0.1.19-security.7

### Fixed

- A completed journal send records the last scanned local sequence even when every scanned entry was already received or sent. Previously the position advanced only when something was uploaded, so a device which had only received changes, such as a client restored by Standard Fetch, read its whole local database again on every cycle before its next receive could start. The position is recorded only after every read pack has been uploaded, so a failed upload still leaves its unsent entries to the next attempt.

The first send after a full restore still scans the received entries once; its duration grows with the local database because the IndexedDB change feed reads each stored document.

## 0.1.19-security.6

### Fixed

- Large binary entries can be read in bounded batches and passed to a host as successive parts instead of retaining every encoded chunk and several decoded copies. Binary comparisons use slices without copying the whole file.
- The optional staged-binary host capability must keep every part outside synchronised paths until the entire file is complete. Publication checks the target state approved by the existing conflict flow and uses callbacks to persist a recoverable publication marker before replacement and complete provenance inside the host queue. Hosts without this capability retain their existing storage path.
- A missing target after interrupted publication is recovered through the current database revision and conflict rules, never published as a local deletion. An existing target is always a complete version; an interrupted completion record is retired before a later genuine local deletion. Unreadable provenance fails closed.
- Source, staging, and publication failures never hand a partially processed large file to a whole-buffer fallback. The unreleased in-place retry maps, partial-file classifiers, and forced handovers have been removed.
- The offline scan compares sizes as well as rounded timestamps, and recently stored empty files are checked again for late content. Intentional remote emptying still follows the normal newer-version rules.
- Reflection provenance avoids rereading an unchanged large attachment. Only a completed database reflection establishes that provenance; ordinary storage observations do not certify a remote write.
- Hidden-file removal now awaits its confirming metadata read.

The staged publication contract is exercised by the maintained Obsidian Windows/Android adapter. It permits a recoverable missing-file window on Android and does not claim atomic replacement. Native device and 1 GB transfer evidence belongs to the downstream pilot report, not to the package unit-test result.

## 0.1.19-security.5

### Fixed

- Object Storage journal requests can now be aborted when a host knows they were suspended. `abortStaleRemoteRequests(startedBefore)` on a replicator aborts only journal requests which started before that time and are still in flight, so a request frozen while a mobile app was in the background no longer holds the durable replication lease until the network stack gives up. The interrupted operation fails normally and its work remains pending; replicators without abortable remote requests report that nothing was aborted.
- An Object Storage milestone which cannot be read now stops the connection check without writing. Previously an interrupted or failed read was treated like a missing milestone, and a fresh default could overwrite the remote lock state and other devices' entries.
- A journal upload batch which ends inside a pack now advances the local checkpoint only past the packs it contains completely. If the next upload failed, the rest of that pack was previously skipped for good.
- Journal file names now also depend on the documents in the batch. A retry of the same batch still reuses its object, but a retry with other documents can no longer overwrite a journal file which other devices may already have received.
- Locking, unlocking or resolving an Object Storage remote now stops without writing when the milestone cannot be read, instead of replacing it with a fresh default.
- A failed or aborted journal listing now fails the receive like a failed download, instead of throwing out of the replication cycle.
- A caller which joins a replication drain that then fails now runs one attempt of its own when the failed drain never attempted its generation, so a request made while an interrupted cycle unwinds is not lost. A stopped or failed attempt which already covered the caller's request is not repeated, and callers of one failed drain share a single retry.
- An earlier CouchDB synchronisation which ends after a newer one has started no longer aborts the newer synchronisation's controller.
- Resuming pending replication on load and resume now runs in the background. It no longer holds up the remaining lifecycle handlers while a cycle is still unwinding, and a failed attempt no longer stops them, which previously left the periodic replication timer disabled after resume.
- Journal replication now reports an interrupted or failed cycle as unsuccessful, so its durable generation stays pending instead of being recorded as complete.
- A replication cycle which throws now releases its lease at once, so another runtime does not wait for the lease to expire.

## 0.1.19-security.3

### Fixed

- Finite replication triggers now use a persistent single-flight generation queue with a renewable, fenced lease capped at 45 seconds. Triggers arriving during an active cycle force a subsequent cycle, interrupted work remains pending across restart, and stale leases can be reclaimed without parallel local writers.
- Object Storage journal uploads now use an opaque, deterministic operation identity and advance receive checkpoints only after successful local processing. Journal discovery follows every paginated S3 listing and cannot miss an unseen object merely because its obfuscated key sorts before an earlier checkpoint.
- Storage writes received from a remote peer now retain their in-flight ingestion guard for 500 milliseconds, preventing the receiver's own disk reflection from being republished as a user edit.
- The security test toolchain now pins the patched `qs` 6.16.0 transitively, keeping the release audit free of the superseded 6.15.3 advisories.

## 0.1.19-security.2

### Fixed

- Attested security releases now bind source-receipt lockfile and package hashes to the exact jq argument names, with a regression contract that rejects undeclared receipt variables before publication.

## 0.1.19-security.1

### Fixed

- Pure Object Storage configurations now activate encrypted settings persistence even when no CouchDB field is populated. The persisted settings copy also clears and restores every encrypted CouchDB and Object Storage connection field, including custom headers, JWT material, bucket prefixes, and transport options.
- Package-boundary tooling, packed-package checks, the headless-service bundle contract, and downstream-import inventory now run correctly on Windows as well as POSIX systems. Generated package cleanup also retries transient file locks from synchronised working directories.

## 0.1.19

### Fixed

- Reset and rebuild workflows now reset the local database selected by the resulting settings, rather than whichever database wrapper was already active. During a suffix transition, this prevents a database which was not reset from reopening with stale content. Failures stop before rebuilt events, remote resets, or uploads (Self-hosted LiveSync issue #1126).
- Rejected or incomplete database initialisation no longer leaves either the physical database or the application marked as ready. Vault scanning and completion hooks now form explicit readiness boundaries, and direct file manipulation rejects an unaccepted database initialisation.

### Improved

- Restored storage events are now revalidated against current exact storage paths before replay. Current file contents replace saved observations, stale deletions are suppressed, and rename halves are admitted only when their current path state supports them.

## 0.1.18

### Added

- P2P profiles can now select an outgoing RPC message bound through `P2P_maxWirePayloadBytes`. `P2PMessageSizePresets` provides Standard (15,360 bytes), Reduced (2,048 bytes), Conservative (1,024 bytes), and Maximum compatibility (800 bytes), while omitted or invalid values retain the established Standard behaviour. This gives constrained WebRTC paths a supported alternative to modifying installed package code. Thank you to @andrewschreiber for the detailed diagnosis and reproducible workaround in [issue #97](https://github.com/vrtmrz/livesync-commonlib/issues/97).
- P2P profiles can select automatic ICE routing or require a configured TURN relay through `P2P_connectionPath`. Relay-only routing is effective only when at least one syntactically valid `turn:` or `turns:` URL is present. P2P connection strings and QR-encoded settings retain both compatibility choices.

### Improved

- A serving P2P transport is now recreated when its effective message bound or connection path changes. Repeated opens with unchanged compatibility settings remain idempotent.

## 0.1.17

### Added

- `storeWithLiveBaseRevision()` conditionally stores content below an exact current revision-tree leaf using PouchDB's ordinary revision check. Maintained hosts can therefore create a successor without force-writing below a stale base, while the existing `storeWithBaseRevision()` operation retains its deliberate force-write behaviour.

## 0.1.16

### Improved

- CouchDB connection handling is now more robust through the flat `OwnedCouchDBConnection` contract. Its idempotent `close()` cancels abort-capable requests before closing PouchDB. If the complete one-shot preflight remains unsettled for 60 seconds on the web-compatible fetch path, an internal safety fuse ends the attempt, releases its shared operation, and closes the temporary connection before a later trigger can try again. This is not a limit on replication duration. The explicitly selected native Request API retains its existing behaviour because that adapter cannot currently honour transport cancellation.

## 0.1.15

### Fixed

- Start-up offline scans are now faster when Path Obfuscation is enabled.

## 0.1.14

### Fixed

- Commonlib now closes the temporary CouchDB connections it creates for finite remote operations, including one-shot replication, Security Seed refreshes, chunk transfer, maintenance operations, and status queries. Continuous replication closes its previous connection before a retry or restart, while caller-provided connections remain under caller ownership. Connection set-up failures also close the partially initialised handle without masking the original connection error (PR #112). Thank you to @apple-ouyang for the contribution!

## 0.1.13

### Fixed

- Generated packages now declare root and subpath TypeScript mappings derived from the same public export inventory. TypeScript's `Node10` module resolution therefore finds the intended declarations instead of treating valid Commonlib imports as unresolved `error` types in downstream tooling.
- `octagonal-wheels` 0.1.53 is now the minimum dependency, bringing equivalent declaration mappings to its public entries.

## 0.1.12

### Fixed

- Fast Fetch now writes deletion tombstones to the local database without attempting to decrypt them. A tombstone has no encrypted payload, and decryption previously aborted the whole fetch at the first deleted document. New devices could not complete their initial sync on vaults that contain old deletions ([Self-hosted LiveSync issue #1099](https://github.com/vrtmrz/obsidian-livesync/issues/1099); PR #108). Thank you to @KennethLloyd for the contribution!
- Offline scans now validate each Metadata document against its actual database ID before pairing it with storage. An inconsistent entry is left unchanged and cannot trigger reflection, deletion, or last-seen updates; a separate, consistent entry for the same logical path continues normally. Maintained hosts can inspect the mismatch by actual ID and explicitly repair one unambiguous entry at a time.

## 0.1.11

### Fixed

- Full offline scans now distinguish completed, deliberately skipped, and failed storage/database pairs. Failed database-to-storage reflections no longer record the database mtime as local last-seen evidence, preventing a later `NEWER_WINS` scan from misclassifying a still-missing file as an offline deletion. Actual failures propagate to maintained hosts, while conflict and size-policy skips remain non-fatal ([Self-hosted LiveSync issue #1065](https://github.com/vrtmrz/obsidian-livesync/issues/1065)).

## 0.1.10

### Fixed

- Fast Fetch now falls back to Standard Fetch when the internal Request API is enabled, avoiding a buffered transport which cannot provide the progressive response reading or request cancellation Fast Fetch requires. Standard Fetch also discards obsolete Fast Fetch checkpoints after resetting the local database ([Self-hosted LiveSync issue #1020](https://github.com/vrtmrz/obsidian-livesync/issues/1020)).

## 0.1.9

### Fixed

- Fast Fetch now forwards configured CouchDB custom headers to every changes-feed request, allowing reverse proxies such as Cloudflare Access to authenticate initial setup consistently with ordinary replication (PR #82). Thank you to @nimula for the contribution!

## 0.1.8

### Fixed

- Fast Fetch now uses a one-second idle timeout for each finite CouchDB changes page instead of a heartbeat, allowing CouchDB 3.2 to return its terminator after the currently available rows have been persisted.

## 0.1.7

### Fixed

- Fast Fetch now sizes each finite CouchDB changes page from a one-row status probe, counts the returned result together with `pending`, and resumes from the page's opaque `last_seq` without comparing token representations. Heartbeat-enabled feeds no longer wait for future writes after the currently available rows have been persisted.

## 0.1.6

### Fixed

- Fast Fetch now completes only after the captured CouchDB changes target has been persisted, and resumes transient interruptions from the last durable checkpoint. Decryption, protocol, and local write failures stop without finalising an incomplete local database ([Self-hosted LiveSync issue #1065](https://github.com/vrtmrz/obsidian-livesync/issues/1065)).

## 0.1.5

### Changed

- Remote-preferred synchronisation setting reads now report explicit available, not-configured, unavailable, or unsupported outcomes, so clients can distinguish a remote without saved synchronisation settings from one whose settings could not be read.

## 0.1.4

### Added

- The settings schema now includes controls for allowing operating-system sleep during finite synchronisation operations on every platform or on desktop only. Setup URIs preserve both preferences.

## 0.1.3

### Fixed

- Remote-only connection and configuration checks no longer access the local database while constructing a replicator, preventing start-up failures before local database initialisation ([Self-hosted LiveSync issue #1064](https://github.com/vrtmrz/obsidian-livesync/issues/1064)).

## 0.1.2

### Fixed

- Unnecessary missing-content warnings are now suppressed when a local file already matches known synchronised history; the existence check stops at the first exact content match instead of reading older revisions which cannot change its result.
- Remote chunk fetching now keeps successfully returned chunks when another requested chunk is unavailable, preventing the latter from making the whole request appear to have failed ([Self-hosted LiveSync issue #771](https://github.com/vrtmrz/obsidian-livesync/issues/771)).

## 0.1.1

### Improved

- `DirectFileManipulator` can receive a host fetch implementation for direct CouchDB access in runtimes such as Deno.
- Direct file manipulation now avoids application-owned replication and key-value database lifecycle work.

### Fixed

- `DirectFileManipulator` now yields metadata-only enumeration results, restores its dedicated path-obfuscation passphrase, and contains document loading failures observed while watching changes (PR #22). Thank you to @es617 for the fixes!
- `DirectFileManipulator` now reports initialisation failures through its readiness promise, and headless logging and manager construction use the capabilities supplied by their composition. This also addresses the start-up failures independently identified in PR #50. Thank you to @adriy-be for the diagnosis and proposed fixes!

### Deprecated

- `SvelteDialogMixIn` remains available for compatibility, but maintained hosts should compose their dialogue lifecycle explicitly.
