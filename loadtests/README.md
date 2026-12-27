# Load tests

| Part | Question | How |
|---|---|---|
| read | How fast is a file read, and how much memory does it need? | one file of 10,000, 100,000 and 500,000 lines |
| live | How fast may a live log be written? | 1,000 to 30,000 lines per second, until the reader falls behind |
| api | How many people can use the dashboard at once? | 10 to 200 simulated users ([Locust](https://locust.io)) on the BGL sample |
| database | The same on 4.7 million lines in PostgreSQL | 10 and 50 users; left out when BGL is not loaded |

```
uv run --group load --env-file .env python loadtests/run.py        # everything
uv run --group load --env-file .env python loadtests/run.py api    # one part
```

The results are in `results.json`, with the machine they were measured on. A simulated user
clicks every 1 to 3 seconds and uploads a 2,000-line log now and then. Requests that ask a model
are left out, because they would measure the free tier of the provider.

`uv run pytest -m performance` checks how the program behaves under load and runs on GitHub too:
reading time that grows faster than the log, one huge line, a burst on a live log, 40 requests
at once.
