# Network timeout, reset or unreachable DataNode
Systems: HDFS, Hadoop

## Log signs
- java.net.SocketTimeoutException: <*> millis timeout while waiting for channel to be ready for read
- java.net.SocketTimeoutException: <*> millis timeout while waiting for channel to be ready for write
- java.io.InterruptedIOException: Interruped while waiting for IO on channel
- java.io.IOException: Connection reset by peer
- java.io.IOException: Broken pipe
- java.net.NoRouteToHostException: No route to host
- <IP>:Failed to transfer <BLOCK_ID> to <IP> got java.io.IOException: Connection reset by peer

## What it means
A DataNode could not exchange data with a peer within the socket timeout, or the peer
closed or reset the connection. "No route to host" means the peer could not be reached
at all. These errors break block writes and transfers and usually come in bursts.

## Likely causes
- A DataNode host went down, rebooted or lost its network.
- Network congestion or packet loss between racks.
- A long garbage-collection pause or heavy load on a DataNode, so it stops answering.
- Firewall or routing changes (a likely candidate right after a deploy or config change).

## Next steps
1. Check whether the errors name one peer repeatedly. If so, check that host first:
   is it up, is the DataNode process running, does it answer on its data port.
2. Compare the start of the burst with any deploy, config or network change.
3. Check DataNode heap use and GC pauses if the host is up but slow.
4. Confirm with a DataNode report (hadoop dfsadmin -report or hdfs dfsadmin -report)
   that all DataNodes are live, and with fsck that blocks are fully replicated again.
