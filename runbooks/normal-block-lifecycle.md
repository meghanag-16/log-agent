# Normal lifecycle of an HDFS block
Systems: HDFS, Hadoop

## Log signs
- BLOCK* NameSystem.allocateBlock: <*> <BLOCK_ID>
- Receiving block <BLOCK_ID> src: /<IP> dest: /<IP>
- PacketResponder <*> for block <BLOCK_ID> terminating
- Received block <BLOCK_ID> of size <*> from /<IP>
- BLOCK* NameSystem.addStoredBlock: blockMap updated: <IP> is added to <BLOCK_ID> size <*>
- <IP> Served block <BLOCK_ID> to /<IP>
- Verification succeeded for <BLOCK_ID>
- BLOCK* NameSystem.delete: <BLOCK_ID> is added to invalidSet of <IP>
- Deleting block <BLOCK_ID> file <*>

## What it means
A healthy block is allocated by the NameNode, received by three DataNodes (one
"Receiving block", one "PacketResponder ... terminating" and one "Received block" per
replica), registered with the NameNode (addStoredBlock), read (Served block), checked by
the block scanner (Verification succeeded) and finally deleted when its file is removed.
A block whose sequence only contains these steps, in this order and with three replicas,
looks normal.

## Next steps
1. When a block is flagged, compare its sequence with this one: which expected step is
   missing, repeated or replaced by an exception line.
2. Fewer than three "Received block" lines usually means a replica failed during the
   write (see the write pipeline runbook).
