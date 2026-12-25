# Blue Gene/L: a shared file system cannot be mounted
Systems: BGL

## Log signs
- Lustre mount FAILED : <*> : point /p/gb1
- Lustre mount FAILED : <*> : block_id : location
- Error: unable to mount filesystem

## What it means
I/O nodes mount the shared file system when a block of nodes starts. The mount failed, so
jobs on that block cannot read or write their files.

## Likely causes
- The file servers are down or overloaded; then many I/O nodes fail together.
- The network between the I/O nodes and the file servers is interrupted.
- Many blocks start at the same time and the servers cannot answer all of them.

## Next steps
1. Check that the file servers are up and that another client can mount the same path.
2. Count how many I/O nodes report it: all of them points to the servers, a few to a link.
3. Restart the affected block after the servers answer again, then check the mount.
