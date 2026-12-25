# A program crashes or fails in its own code

## Log signs
- Traceback (most recent call last), Unhandled exception, panic:, Segmentation fault
- NullPointerException, KeyError, TypeError, undefined is not a function
- exited with code 1, exited abnormally, Aborted, restarting, back-off restarting
- module not found, missing environment variable, invalid configuration, no such file

## What it means
The program reached a state its code does not handle, or it could not start at all. The
place that threw the error is where it was noticed, which can be later than where the wrong
value came from.

## Likely causes
- A new release with a bug, or a change in the data it receives.
- A setting, file or package that is missing in this environment.
- A database schema that does not match the version of the program.

## Next steps
1. Open the place that threw the error and check which value was unexpected.
2. If the pattern was never seen before, compare its first time with the last release; going
   back to the previous version is the fastest safe step.
3. Check that settings, files and packages of this environment match the release.
4. Repeat the failing input in a test before releasing the correction.
