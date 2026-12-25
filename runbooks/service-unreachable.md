# A service or dependency cannot be reached

## Log signs
- connection refused, ECONNREFUSED, connect() failed (111: Connection refused)
- could not connect to server, no route to host, network is unreachable
- name or service not known, temporary failure in name resolution, ENOTFOUND
- 502 Bad Gateway, 503 Service Unavailable, upstream prematurely closed connection

## What it means
A program tried to use a database, cache, queue or other service and got no connection.
"Refused" means the host answered but nothing listens on that port. A name error means the
lookup failed before any connection was tried. "No route" or "unreachable" means the
network path is missing.

## Likely causes
- The service is stopped, still starting, or restarting in a loop.
- A wrong host, port or name in the configuration, often after a release or a move.
- A firewall, security group or network change.
- DNS is down or a record is missing.

## Next steps
1. Check that the service named in the line is running and listening on the expected port.
2. From the failing machine, look up the name and connect to the port.
3. Compare the start of the errors with the last release, configuration or network change.
4. Read the log of the unreachable service just before the first refused connection.
