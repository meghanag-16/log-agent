# Requests time out because a service is slow or overloaded

## Log signs
- request timed out, deadline exceeded, read timeout, 504 Gateway Timeout
- connection pool exhausted, too many connections, too many clients already
- queue is full, rejected execution, 429 Too Many Requests, slow query
- lock wait timeout exceeded, deadlock detected

## What it means
The other side was reached but did not answer in time, or refused more work. One slow
dependency holds connections and threads of its callers, so the errors spread to parts that
are healthy themselves.

## Likely causes
- A slow query, a missing index or a lock held by a long transaction.
- More traffic than usual, or retries that multiply it.
- A connection pool that is too small or connections that are never returned.
- A saturated processor, disk or network on the slow service.

## Next steps
1. Find the first pattern that timed out: the service it names is usually the slow one.
2. Compare the number of lines before and after the start to see whether traffic grew.
3. Look at running queries, locks and pool usage on the slow service.
4. If retries make it worse, lower or pause them while the cause is fixed.
