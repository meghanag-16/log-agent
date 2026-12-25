# Memory, disk or file handles ran out

## Log signs
- out of memory, OutOfMemoryError, Killed process, oom-killer, cannot allocate memory
- no space left on device, ENOSPC, disk is full, disk quota exceeded
- too many open files, EMFILE, unable to create new native thread

## What it means
The machine or the process hit a hard limit. Whatever asks for the resource next fails, so
many unrelated errors can follow the first one. A process killed for memory often ends
without a message of its own.

## Likely causes
- A memory leak, or one request or job that loads too much data at once.
- Logs, temporary files or old backups that fill a disk.
- Files or sockets that are opened and never closed.
- Limits set too low for the load after a move or an upgrade.

## Next steps
1. Check memory, free disk space and open files on the machine now and at the start time.
2. Find what grew: the largest process, the largest folder, or the process with most files.
3. Free the resource first (restart, clean up, enlarge), then look for the leak or growth.
4. Set an alert below the limit, so it is noticed before it is reached.
