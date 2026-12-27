# A container is killed, restarts in a loop or does not start

## Log signs
- OOMKilled: container was terminated (exit code 137), Memory cgroup out of memory
- CrashLoopBackOff: container cannot start, back-off restarting failed container
- ImagePullBackOff, ErrImagePull: failed to pull image, manifest unknown
- Readiness probe failed, Liveness probe failed, FailedScheduling: 0/3 nodes are available

## What it means
The cluster (Kubernetes) stopped a container or cannot start it. A container that is killed
writes nothing about it itself: its log just ends, and the services that call it report refused
connections or 502 answers in the same seconds.

## Likely causes
- OOMKilled: the process used more memory than the limit of the container, through a leak, a
  cache without a limit, or a limit that is too low.
- CrashLoopBackOff: the program ends right after its start, often a bad setting or release.
- ErrImagePull: a wrong image name or tag, or no access to the registry.
- FailedScheduling: no machine has the CPU or memory the container asks for.

## Next steps
1. Run `kubectl describe pod` for the pod and read its last state, reason and events.
2. Read the last lines before it ended with `kubectl logs --previous`.
3. Compare the start of the problem with the last rollout: `kubectl rollout history`. If they
   match, go back with `kubectl rollout undo`.
4. After OOMKilled, look at the memory use over time before raising the limit: a use that only
   grows is a leak.
