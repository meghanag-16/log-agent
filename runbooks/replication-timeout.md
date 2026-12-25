# Re-replication slow or timed out
Systems: HDFS, Hadoop

## Log signs
- WARN PendingReplicationMonitor timed out block <BLOCK_ID>
- BLOCK* ask <IP> to replicate <BLOCK_ID> to datanode(s) <IP>
- <IP> Starting thread to transfer block <BLOCK_ID> to <IP>
- <IP>:Transmitted block <BLOCK_ID> to /<IP>
- <IP>:Failed to transfer <BLOCK_ID> to <IP> got ...

"Starting thread to transfer block" is the DataNode side of re-replication: after the
NameNode asks it to replicate, the DataNode starts a transfer thread that copies the
block to another DataNode. "Transmitted block" means that copy finished.

## What it means
The NameNode noticed a block with fewer replicas than required and asked a DataNode to
copy it to another node. "PendingReplicationMonitor timed out" means the copy was not
confirmed in time, so the NameNode will schedule it again. A few of these are normal
after a node fails; many of them mean the cluster cannot restore its replicas.

## Likely causes
- The source or target DataNode is overloaded, slow or unreachable.
- Many blocks need re-replication at once after a DataNode was lost.
- Not enough healthy DataNodes or disk space to place new replicas.

## Next steps
1. Count how many blocks are pending or under-replicated (fsck summary).
2. Check whether one DataNode was lost just before the replication requests started.
3. Check free space on the remaining DataNodes.
4. If timeouts keep repeating for the same blocks, check the network between the
   source and target nodes (see the network timeout runbook).
