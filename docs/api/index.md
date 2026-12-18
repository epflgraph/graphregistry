# REST API

GraphRegistry exposes a FastAPI REST API under the `/api` prefix. Interactive documentation is available at `/docs` (Swagger UI) and `/redoc` (ReDoc) when the API is running.

## Base URL

```
http://127.0.0.1:9999/api
```

The environment is selected once per API process via the `GRAPHREGISTRY_API_ENV` environment variable and defaults to `coresrv`.

## System endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Health check. |
| POST | `/api` | Status message with current environment. |

## Node endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | `/api/nodes/list` | List one `limit`/`offset` page of node keys for a type. |
| POST | `/api/nodes/exists` | Check if one node exists. |
| POST | `/api/nodes/exists_many` | Check if many nodes exist. |
| POST | `/api/nodes/get` | Get one node. |
| POST | `/api/nodes/get_many` | Get many nodes. |
| POST | `/api/nodes/save` | Save one node. |
| POST | `/api/nodes/save_many` | Save many nodes. |
| POST | `/api/nodes/delete` | Delete one node. |
| POST | `/api/nodes/delete_many` | Delete many nodes. |

## Edge endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | `/api/edges/list` | List one `limit`/`offset` page of edge keys for a type pair. |
| POST | `/api/edges/exists` | Check if one edge exists. |
| POST | `/api/edges/exists_many` | Check if many edges exist. |
| POST | `/api/edges/get` | Get one edge. |
| POST | `/api/edges/get_many` | Get many edges. |
| POST | `/api/edges/save` | Save one edge. |
| POST | `/api/edges/save_many` | Save many edges. |
| POST | `/api/edges/delete` | Delete one edge. |
| POST | `/api/edges/delete_many` | Delete many edges. |

### Paginate node and edge lists

`/api/nodes/list` and `/api/edges/list` require `limit` (1–5000) and accept a zero-based `offset`
that defaults to `0`. Node results are ordered by object ID; edge results are ordered by source ID,
target ID, and context. Each response echoes `limit` and `offset`, reports the current page size in
`count`, and exposes `has_more` for continuation. Process each page, then advance `offset` by `limit`
until `has_more` is false; do not accumulate the complete export in memory.

## Example: save a node

```bash
curl -X POST http://127.0.0.1:9999/api/nodes/save \
  -H "Content-Type: application/json" \
  -d '{
    "node": {
      "type": "Course",
      "id": "graph-101",
      "title": "Knowledge Graphs",
      "description": "An introductory course."
    }
  }'
```

## Example: save an edge

```bash
curl -X POST http://127.0.0.1:9999/api/edges/save \
  -H "Content-Type: application/json" \
  -d '{
    "edge": {
      "from_type": "Person",
      "from_id": "alice",
      "to_type": "Course",
      "to_id": "graph-101",
      "context": "teacher"
    }
  }'
```

## Allowed types

The API rejects node/edge types that are not listed in `config/application/config_api.json` with HTTP 400.

## Error responses

The API returns structured JSON errors:

```json
{
  "detail": "Node type 'UnknownType' is not an allowed type."
}
```

See the interactive Swagger UI for full schemas and examples.
