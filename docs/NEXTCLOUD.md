# Nextcloud photo and video descriptions

Clients submit jobs to `POST /v1/jobs` and read the result later:

```json
{
  "source": "nextcloud",
  "profile": "nextcloud-eval-qwen-64k-v1",
  "kind": "generate",
  "source_item_id": "<Nextcloud file id>",
  "external_id": "<stable hash of file version and recipe>",
  "payload": {"prompt": "…", "images": ["<base64>"], "think": true}
}
```

- Source is `nextcloud` or `nextcloud-alt10`. The source, the profile and
  `generate` go only together.
- 1–4 images, up to 2 MiB each after decoding; the prompt is up to 16 KiB.
- `think` must be `true`. Context 65536, output 16384 and temperature 0 are
  fixed: leave `options` out or send exactly these values. Other fields are an error.
- There is no limit on the number of jobs. Unfinished input of the source may
  take up to 256 MiB, then the answer is 429.
- A source policy must be configured, otherwise admission is closed.

Both ids are required. For `nextcloud`, sending the same job again returns the
first one, even after it has finished or while admission is closed. The same `external_id` with
another payload or file is an error. After a timeout look the job up with
`GET /v1/correlations?source=nextcloud&external_id=…` instead of making a new id. `nextcloud-alt10` has
no such protection: every submission there is a new job.

## Which model answers

By default the lane runs `qwen3-vl:30b` on Ollama. Before and after the run the
broker checks that exactly this model is loaded, with the expected digest,
quantization and 65536 tokens of context; otherwise the job fails.

With `BROKER_STRATA_NEXTCLOUD=true` the same lane, including jobs already queued,
runs on Strata. The broker adds a short system instruction. If foreign words get
into a Russian description, or the JSON for a window of video frames does not
match the frame manifest, it asks once more.

The result records which model, engine and context produced it.

## Final answer only

Add `?projection=nextcloud-final-v1` to `POST /v1/jobs` or `GET /v1/jobs/{id}` to
get the job without its payload and the model's reasoning. It contains:

- ids, state, timestamps, `input_hash` and `input_bytes`;
- `request_contract`: model, digest, options and limits of this run;
- `result`: answer, model, `done`, `done_reason`, token counts and `error` as
  true or false;
- `execution_evidence`: what the backend reported.

Jobs of other sources and other projection names give 400.

## New uploads first

`nextcloud_priority: "new_upload"` puts a job before older files of the same
source; the default is `historical`. It does not interrupt a running job and does
not affect other sources. To promote a job already in the queue, send to
`POST /v1/jobs/{id}/nextcloud-priority`:

```json
{"source":"nextcloud","external_id":"…","source_item_id":"…","nextcloud_priority":"new_upload"}
```

All ids must match. Repeating is safe, and nothing demotes a job. Without a source
policy the queue is plain first in, first out. `GET /v1/nextcloud/capabilities`
describes this contract. `GET /v1/nextcloud/priority` always answers
`enabled: false`; it stays for older clients.
