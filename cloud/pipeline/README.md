# The pipeline itself

`pipeline.py` and the files it needs go in this folder. It pairs weekly CFTC
Commitments of Traders positioning with CME FX futures order flow (aggressive
buy/sell delta) and open interest, and writes weekly tables for 7 currencies.

How the cloud setup calls it (see `ops/config.py`):

| Setting | Default | Meaning |
|---|---|---|
| `COTPIPE_PIPELINE_CMD` | `python /app/pipeline/pipeline.py` | how to start it |
| `COTPIPE_WORK_DIR` | `/data` | folder it runs in, so its files land in the data folder |
| `COTPIPE_PRESETS` | `update --yes`, `update --no-fetch --yes`, `update --repair-oi --yes` | the only argument sets the bot can run |
| `COTPIPE_RESULT_GLOBS` | `**/*weekly*.csv` | which output files count as "results" to send |

The Databento key reaches it as the `DATABENTO_API_KEY` environment variable.
It is never written into code or files.

Trading rules and signals are not part of this repository.
