# watsonx.data Spark MCP server

An [MCP](https://modelcontextprotocol.io) server that lets an AI client (Claude, Cursor, VS Code, Windsurf, IBM Bob or any other MCP client) work with the Spark engine in IBM watsonx.data: inspect and manage engines, submit and monitor Spark applications, read their logs, and run SQL through a Spark query server.

This is an unofficial project and is not supported by IBM.

## Tools

| Tool | What it does |
|---|---|
| `list_spark_engines` | Lists Spark engines with status, version, catalogs and endpoints |
| `get_spark_engine` | Returns full engine details, with credential values redacted |
| `get_spark_engine_metrics` | Shows live usage per engine: nodes, core and memory limits and consumption, active jobs |
| `list_spark_engine_capacities` | Lists an engine's capacities: type, node flavour, limits, default |
| `list_spark_engine_catalogs` | Lists the catalogs associated with an engine |
| `list_storages` | Lists registered object storages with endpoint, state and catalogs, and whether the endpoint is public |
| `create_spark_engine` | Provisions a new native Spark engine (needs `WXD_ALLOW_ENGINE_CHANGES`) |
| `pause_spark_engine` | Pauses (stops) an engine, keeping its configuration; SaaS only (needs `WXD_ALLOW_ENGINE_CHANGES`) |
| `resume_spark_engine` | Resumes a paused engine; SaaS only (needs `WXD_ALLOW_ENGINE_CHANGES`) |
| `delete_spark_engine` | Permanently deletes an engine (needs `WXD_ALLOW_ENGINE_CHANGES`) |
| `attach_spark_engine_catalogs` | Associates existing catalogs with an engine (needs `WXD_ALLOW_ENGINE_CHANGES`) |
| `detach_spark_engine_catalogs` | Disassociates catalogs from an engine; the catalogs are not deleted (needs `WXD_ALLOW_ENGINE_CHANGES`) |
| `list_spark_applications` | Lists applications on an engine, with optional state filter and paging |
| `get_spark_application` | Returns the state, return code and configuration of one application |
| `submit_spark_application` | Submits a PySpark script or jar stored in object storage |
| `stop_spark_application` | Cancels an application |
| `list_spark_application_logs` | Lists the log files of an application |
| `get_spark_application_log` | Reads a log file: error lines, head, tail, or a regex search with context |
| `run_spark_sql` | Runs one SQL statement through a Spark query server |

### What can change things

- `submit_spark_application` and `stop_spark_application` act on your instance, and submitting consumes compute.
- The six engine-changing tools (create, pause, resume, delete, attach catalogs, detach catalogs) are refused unless the server is started with `WXD_ALLOW_ENGINE_CHANGES=true`. They always need an explicit `engine_id` (the default engine is never used), and `delete_spark_engine` also needs the ID repeated in `confirm_engine_id`.
- `run_spark_sql` is read-only unless you set `WXD_ALLOW_WRITES=true`.

### Application logs

The log tools use the `log_files` and `log_files_download` endpoints of the v3 API. These are not in IBM's published API reference or SDK, so they may change or disappear without notice. Values in log lines that look like credentials are masked before they are returned.

#### Storage endpoint requirement

The API does not return the log itself. It returns a pre-signed object storage link for each file, built from the endpoint the engine's home storage is registered with in watsonx.data, and the server downloads the log from that link. The machine running this server must therefore be able to reach that endpoint.

| Endpoint the home storage is registered with | Example | Log download from a laptop |
|---|---|---|
| Public | `s3.us-south.cloud-object-storage.appdomain.cloud` | Works |
| Direct | `s3.direct.us-south.cloud-object-storage.appdomain.cloud` | Times out |
| Private | `s3.private.us-south.cloud-object-storage.appdomain.cloud` | Times out |

Direct and private endpoints only accept traffic from inside IBM Cloud. `list_storages` shows which kind each storage uses. If the home storage uses a direct or private one, `list_spark_application_logs` still works, but `get_spark_application_log` fails with a message naming the unreachable host.

To fix it, update the storage registration in watsonx.data so it uses the public endpoint, or run this server from a machine inside IBM Cloud. After the endpoint is changed, logs of applications that ran earlier become readable too, because the link is generated at request time. The link's signature is tied to its host, so swapping the hostname in the link yourself does not work.

## Quick start

1. Install the prerequisites (see below).
2. Clone this repository and run `uv sync`.
3. Collect your three watsonx.data values: base URL, instance CRN and API key.
4. Add the server to your AI client using the snippet for that client under [Connect it to an AI client](#connect-it-to-an-ai-client).
5. Restart the client and ask it to "list my Spark engines".

## Requirements

- Python 3.11 or 3.12. You do not need to install it yourself if you use uv.
- [uv](https://docs.astral.sh/uv/), which downloads the right Python and the dependencies for you.
- A watsonx.data instance with a Spark engine, and an API key that can access it.
- An AI client that supports MCP servers over stdio.

Install uv:

```bash
# macOS (Homebrew)
brew install uv

# macOS or Linux (installer script)
curl -LsSf https://astral.sh/uv/install.sh | sh

# Windows (PowerShell)
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

## Install

```bash
git clone https://github.com/ishanrajpal/mcp-wxd.git
cd mcp-wxd
uv sync
```

`uv sync` creates a `.venv` folder inside the project with Python 3.12 and all dependencies. Note the full path of the `mcp-wxd` folder (run `pwd`); the client snippets below call it `/path/to/mcp-wxd`.

## Configuration

The server reads its settings from environment variables. You normally set them in your AI client's MCP configuration, not in your shell.

| Variable | Required | Value |
|---|---|---|
| `WXD_BASE_URL` | yes | Your region's URL, e.g. `https://us-south.lakehouse.cloud.ibm.com` |
| `WXD_INSTANCE_ID` | yes | Instance CRN (SaaS) or numeric instance ID (software) |
| `WXD_API_KEY` | yes | IBM Cloud API key, or Cloud Pak for Data API key on software |
| `WXD_USERNAME` | software only | Cloud Pak for Data username |
| `WXD_SPARK_ENGINE_ID` | no | Default engine, e.g. `spark123`, so tools can omit `engine_id` |
| `WXD_QUERY_SERVER_ID` | no | ID of a running Spark query server; enables `run_spark_sql` |
| `WXD_QUERY_SERVER_URL` | no | Full `.../connect/cliservice` URL; overrides `WXD_QUERY_SERVER_ID` |
| `WXD_ALLOW_WRITES` | no | `true` lets `run_spark_sql` run statements that write |
| `WXD_ALLOW_ENGINE_CHANGES` | no | `true` enables creating, pausing, resuming and deleting Spark engines, and attaching or detaching their catalogs |
| `WXD_IAM_URL` | no | IAM token endpoint; defaults to `https://iam.cloud.ibm.com/identity/token` |
| `WXD_CA_BUNDLE` | no | Path to a CA bundle for self-signed software deployments |
| `WXD_VERIFY_SSL` | no | `false` disables TLS verification (not recommended) |

Where to find the required values:

- **Base URL:** the host you use for the watsonx.data console or API in your region, without any path.
- **Instance CRN:** in the watsonx.data console under the instance details, or on the instance's page in the IBM Cloud resource list. It starts with `crn:v1:`.
- **API key:** create one in IBM Cloud under Manage, Access (IAM), API keys.

On SaaS the server exchanges the API key for an IAM bearer token. If `WXD_INSTANCE_ID` is all digits it assumes watsonx.data software and uses `ZenApiKey` authentication with `WXD_USERNAME`.

Never commit real values. Keep them in your client's configuration file, which stays on your machine.

## Connect it to an AI client

Every MCP client needs the same three things, whatever its configuration file looks like:

| Setting | Value |
|---|---|
| Command | `uv` (use the full path from `which uv` for desktop apps, which do not inherit your shell's PATH) |
| Arguments | `--directory /path/to/mcp-wxd run server.py` |
| Environment | The `WXD_*` variables from the table above |

The server speaks MCP over stdio: the client starts it as a subprocess and stops it when it quits. You do not start it yourself.

### Claude Code

```bash
claude mcp add watsonx-spark --scope user \
  -e WXD_BASE_URL=https://us-south.lakehouse.cloud.ibm.com \
  -e WXD_INSTANCE_ID=<instance-crn> \
  -e WXD_API_KEY=<api-key> \
  -- uv --directory /path/to/mcp-wxd run server.py
```

Check it with `claude mcp list`, then start a new session.

### Claude Desktop

Open Settings, Developer, Edit Config (this opens `claude_desktop_config.json`), add the block below, and restart the app.

```json
{
  "mcpServers": {
    "watsonx-spark": {
      "command": "/opt/homebrew/bin/uv",
      "args": ["--directory", "/path/to/mcp-wxd", "run", "server.py"],
      "env": {
        "WXD_BASE_URL": "https://us-south.lakehouse.cloud.ibm.com",
        "WXD_INSTANCE_ID": "<instance-crn>",
        "WXD_API_KEY": "<api-key>"
      }
    }
  }
}
```

### Cursor

Put the same `mcpServers` block as for Claude Desktop in `~/.cursor/mcp.json` (all projects) or `.cursor/mcp.json` inside a project, then enable the server in Cursor's MCP settings.

### Windsurf

Put the same `mcpServers` block in `~/.codeium/windsurf/mcp_config.json`, then refresh the MCP servers in Windsurf.

### VS Code (GitHub Copilot agent mode)

Create `.vscode/mcp.json` in your workspace. VS Code uses a `servers` key and an explicit `type`:

```json
{
  "servers": {
    "watsonx-spark": {
      "type": "stdio",
      "command": "uv",
      "args": ["--directory", "/path/to/mcp-wxd", "run", "server.py"],
      "env": {
        "WXD_BASE_URL": "https://us-south.lakehouse.cloud.ibm.com",
        "WXD_INSTANCE_ID": "<instance-crn>",
        "WXD_API_KEY": "<api-key>"
      }
    }
  }
}
```

### Any other MCP client

Most clients (IBM Bob, Cline, Continue, Zed, LibreChat and others) accept the `mcpServers` JSON block shown for Claude Desktop, or ask for the command, arguments and environment separately. Use the three settings from the table at the top of this section. File names and locations differ between clients and versions, so check your client's MCP documentation for where the configuration goes.

### From your own code

Any MCP SDK can launch the server. With the Python SDK:

```python
import asyncio, os
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

params = StdioServerParameters(
    command="uv",
    args=["--directory", "/path/to/mcp-wxd", "run", "server.py"],
    env={
        "PATH": os.environ["PATH"],
        "HOME": os.environ["HOME"],
        "WXD_BASE_URL": "https://us-south.lakehouse.cloud.ibm.com",
        "WXD_INSTANCE_ID": os.environ["WXD_INSTANCE_ID"],
        "WXD_API_KEY": os.environ["WXD_API_KEY"],
    },
)

async def main():
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            result = await session.call_tool("list_spark_engines", {})
            print(result.content[0].text)

asyncio.run(main())
```

### Run it by hand

To check that it starts, export the variables and run it:

```bash
export WXD_BASE_URL="https://us-south.lakehouse.cloud.ibm.com"
export WXD_INSTANCE_ID="<instance-crn>"
export WXD_API_KEY="<api-key>"
uv run server.py
```

It prints nothing and waits for a client on stdin. Press Ctrl+C to stop.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| The client shows the server as failed or shows no tools | Wrong path to `uv` or to the project folder. Run the command from the client configuration in a terminal to see the error. |
| `No module named 'mcp.server.fastmcp'` | An old example or an old `mcp` package. This server needs `mcp` 2.x; run `uv sync` in the project folder. |
| `Environment variable WXD_... is not set` | The variable is missing from the client's `env` block. Variables exported in your shell are not passed to desktop apps. |
| `IAM token request failed (HTTP 400)` | The API key is wrong, expired or deleted. |
| HTTP 401 or 403 from the watsonx.data API | The API key's user has no access to the instance or engine, or `WXD_INSTANCE_ID` is not the CRN of this instance. |
| `... is disabled. Start the server with WXD_ALLOW_ENGINE_CHANGES=true` | Engine-changing tools are off by default; add that variable to the `env` block. |
| `Could not download log file ... ConnectTimeout` | The engine's home storage uses a direct or private endpoint; see [Storage endpoint requirement](#storage-endpoint-requirement). |
| Tools added after an update do not appear | Restart the client or start a new session; clients read the tool list when the server starts. |

## Example prompts

- "List my Spark engines."
- "Show the failed applications on spark123."
- "Submit `s3a://my-bucket/jobs/etl.py` to spark123 with the argument `2026-01-01`."
- "What is the status of application `<id>`?"
- "Why did application `<id>` fail? Check its logs."
- "How much capacity is in use on my Spark engines?"
- "Which storages are registered, and are their endpoints public?"
- "Pause engine spark123."
- "Run `show schemas in iceberg_data` on Spark."

## Running SQL

`run_spark_sql` needs a Spark query server:

1. In the watsonx.data console, open the Spark engine and start a query server.
2. Copy its ID from the connection details and set `WXD_QUERY_SERVER_ID` (and `WXD_SPARK_ENGINE_ID`).

By default only `SELECT`, `WITH`, `SHOW`, `DESCRIBE` and `EXPLAIN` statements are allowed, one statement per call.

## Security notes

- Credentials are only read from environment variables; nothing is written to disk by the server.
- Values of configuration keys that look like credentials (keys, secrets, passwords, tokens) are redacted before results are returned to the model.
- Application submission is never retried automatically, because a retry after a gateway error can start a duplicate job.
- Give the API key the least access it needs; anything the key can do, a connected AI client can ask the server to do.

## Test status

Verified against a live SaaS instance: listing and reading engines, engine metrics, capacities and catalogs, listing storages, creating and pausing an engine, submitting an application, listing and reading applications, and both log tools. Resuming and deleting engines, attaching and detaching catalogs, `stop_spark_application`, `run_spark_sql` and Cloud Pak for Data authentication have only been checked offline (request shape and safety guards), not against a real instance.

## API reference

The server uses the [watsonx.data v3 REST API](https://cloud.ibm.com/docs/apis/watsonxdata-v3) and connects to the query server the way IBM's [Spark query server documentation](https://www.ibm.com/docs/en/watsonxdata/standard/2.2.x?topic=wsqs-connecting-spark-query-server-by-using-spark-jdbc-driver) describes.
