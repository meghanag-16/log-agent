# Blue Gene/L: job input and output through ciod fails
Systems: BGL

## Log signs
- ciod: Error reading message prefix on CioStream socket to <*>
- ciod: Error reading message prefix after <*> on CioStream socket to <*>
- ciod: failed to read message prefix on control stream (CioStream socket to <*>
- ciod: Error creating node map from file <*>
- ciod: Error loading <*> invalid or missing program image, No such file or directory
- ciod: LOGIN <*> failed: No such file or directory

## What it means
ciod is the daemon on the I/O nodes that starts programs and carries their input and output.
A failed message prefix on a CioStream socket means the connection between ciod and the
control side was cut while a job was using it. Errors about a program image, a login folder
or a node map mean that the job itself names a file that is missing or not readable.

## Likely causes
- The control side or the network to the I/O nodes was interrupted; then many I/O nodes
  report it in the same minute.
- The job was ended while it was still writing.
- A wrong path or missing rights in the job, when the line names a program or a folder.

## Next steps
1. See whether many I/O nodes report it at once (shared network or control side) or only one.
2. Read the lines just before the first one for a control-side or network failure.
3. For image, login or node map errors, check the path and rights in the job and resubmit.
