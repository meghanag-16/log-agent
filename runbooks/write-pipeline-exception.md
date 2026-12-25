# Write pipeline failure while receiving a block
Systems: HDFS, Hadoop

## Log signs
- writeBlock <BLOCK_ID> received exception java.io.IOException: Could not read from stream
- writeBlock <BLOCK_ID> received exception java.io.EOFException
- Exception in receiveBlock for block <BLOCK_ID> java.io.EOFException
- <IP>:Exception writing block <BLOCK_ID> to mirror <IP>
- PacketResponder <BLOCK_ID> <*> Exception java.io.EOFException
- PacketResponder <*> for block <BLOCK_ID> Interrupted.
- Receiving empty packet for block <BLOCK_ID>

A PacketResponder line that ends in "Interrupted." instead of "terminating" means the
responder thread of the write pipeline was stopped before the block was complete: the
write was cut off, not finished.

## What it means
HDFS writes each block through a pipeline of DataNodes (usually three replicas). A
DataNode in the pipeline stopped receiving data from the previous node, or could not
forward it to the next node (the "mirror"). The writer then rebuilds the pipeline without
the failed node, so the block may end up with fewer replicas than intended. In HDFS_v1
these lines are logged at INFO even though they describe failures.

## Likely causes
- The upstream writer or DataNode died or was killed mid-write.
- A DataNode in the pipeline is unreachable or very slow.
- Disk errors on a DataNode while writing the block file.

## Next steps
1. Find which DataNodes appear in the failing pipelines (the <IP> values in the original
   lines, visible to operators only). A single repeated node is the likely culprit.
2. Check that node's disk health and free space, and its DataNode log around the time.
3. Check for under-replicated blocks with a file system check (fsck) and confirm that
   re-replication catches up (ask <IP> to replicate lines should follow).
4. If the writer side was a job task, check whether tasks were killed at that time.
