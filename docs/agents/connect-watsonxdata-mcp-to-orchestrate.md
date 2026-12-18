# Connect the watsonx.data MCP server to watsonx Orchestrate

Give a watsonx Orchestrate agent read-only access to your Gold tables, mostly from the Orchestrate UI. The agent discovers schemas and tables, reads their structure and answers natural-language questions by running SQL through the [watsonx.data MCP server](https://github.com/IBM/ibm-watsonxdata-mcp-server).

The MCP server runs **inside Orchestrate** as a local (stdio) MCP server. You don't host an endpoint.

This guide covers both deployments of watsonx.data. Follow the column that matches yours.

| | watsonx.data **SaaS** (IBM Cloud) | watsonx.data **Software** (CPD) |
|---|---|---|
| Sign-in | IBM Cloud IAM API key | CPD user name plus CPD API key (`ZenApiKey`) |
| Instance ID | CRN, `crn:v1:bluemix:public:lakehouse:...` | Numeric instance ID, for example `1700000000000000` |
| API base URL | `https://<region>.lakehouse.cloud.ibm.com/lakehouse/api` | `https://<cpd-route>/lakehouse/api` |
| MCP server | Upstream `ibm-watsonxdata-mcp-server`, unchanged | Same server, started through a small launcher (see [Software: import the launcher](#software-import-the-launcher-once-then-continue-in-the-ui)) |
| Toolkit name used here | `watsonx-data` | `watsonx-data-sw` |
| Agent used here | `gold_data_agent` | `gold_data_agent_sw` |

**Why Software needs a launcher.** The upstream server signs in only through IBM Cloud IAM (`iam.cloud.ibm.com`). A CPD key isn't known there and fails with `Provided API key could not be found.` The launcher replaces that one sign-in step with `Authorization: ZenApiKey base64(user:key)` and then starts the upstream server unchanged. It was tested against a CPD instance with the tools in this guide.

> Menu and button names can differ slightly between Orchestrate releases. The steps below follow the Build > Agent Builder flow.

## Prerequisites

- A watsonx Orchestrate instance where you can create agents.
- A watsonx.data instance with a running Presto engine and Gold tables in an Iceberg catalog.

**SaaS:** an IBM Cloud API key with access to the instance, plus these values:

| Value | Example |
|---|---|
| `WATSONX_DATA_BASE_URL` | `https://us-south.lakehouse.cloud.ibm.com/lakehouse/api` |
| `WATSONX_DATA_INSTANCE_ID` | The instance CRN |
| `WATSONX_DATA_API_KEY` | IBM Cloud IAM API key |

**Software:** a CPD user that can read the Gold tables and has a CPD API key, plus these values:

| Value | Example |
|---|---|
| `WATSONX_DATA_BASE_URL` | `https://cpd-cpd.apps.<cluster-domain>/lakehouse/api` |
| `WATSONX_DATA_INSTANCE_ID` | The numeric watsonx.data instance ID |
| `WATSONX_DATA_API_KEY` | The user's CPD API key |
| `WATSONX_DATA_USERNAME` | The CPD user name |
| `WATSONX_DATA_TLS_INSECURE_SKIP_VERIFY` | `true` only if the cluster uses a self-signed certificate |

Use the main CPD route (the one you open the CPD console on). Don't use the Data Access Service (DAS) route, `ibm-lh-lakehouse-cas-svc-cpd...`. It doesn't serve the `/lakehouse/api` paths and returns 404.

## 1. Create a connection for the credentials

The connection passes your values to the MCP server as environment variables.

1. Open **Manage** > **Connections** (in some versions, **Settings** > **Connections**) and choose **Add new connection**.
2. Set the **Connection ID** (app ID):
   - SaaS: `wxdata_mcp`
   - Software: `wxdata_sw_mcp`
3. Open the connection and configure the **Draft** environment:
   - Authentication type: **Key value**
   - Credential scope: **Team**
4. Add the entries, with the key names exactly as written:
   - SaaS: `WATSONX_DATA_BASE_URL`, `WATSONX_DATA_API_KEY`, `WATSONX_DATA_INSTANCE_ID`
   - Software: the five keys from the Software table above
5. Save, then repeat steps 3 and 4 for the **Live** environment.

![The wxdata_mcp connection: Key Value Pair, team credentials, three entries (values masked)](images/1-add-connection.png)

*The `wxdata_mcp` connection (SaaS) in the Draft environment. The Software connection looks the same, with two more keys.*

## 2. Add the MCP server and pick the tools

### SaaS: entirely in the UI

1. Go to **Build** > **Agent Builder** > **All tools** and choose **Create tool**.
2. Choose **Add from file or MCP server**, then **Import from MCP server**.
3. Choose **Add MCP server** and fill in:

   | Field | Value |
   |---|---|
   | Name | `watsonx-data` |
   | Description | `Discover and query watsonx.data Gold tables` |
   | Connection (app ID) | `wxdata_mcp` |
   | Install command | `uvx ibm-watsonxdata-mcp-server --transport stdio` |

4. Connect. Orchestrate starts the server and lists its tools (about 45).
5. Turn **on** only the five tools in the table below and leave the rest off.
6. Choose **Add to agent** (or **Import**) to finish.

### Software: import the launcher once, then continue in the UI

The launcher is two small files in a folder named `wxd-sw-mcp`. Create the folder and save the two files below in it. It needs a code upload, so import it once with the ADK CLI. Everything else stays in the UI.

`wxd-sw-mcp/requirements.txt` pins the upstream server version:

```text
ibm-watsonxdata-mcp-server==0.1.5
```

`wxd-sw-mcp/main.py` replaces the sign-in step and then starts the upstream server:

```python
"""
Launcher for the IBM watsonx.data MCP server against a watsonx.data SOFTWARE (CPD) instance.

The upstream server (ibm-watsonxdata-mcp-server) signs in with IBM Cloud IAM only. watsonx.data on CPD
authenticates with a Zen API key instead: Authorization: ZenApiKey base64(<username>:<api key>).
All upstream HTTP calls go through WatsonXClient._get_auth_header, so this launcher replaces that one method
and then starts the unchanged upstream server.

Environment (from the Orchestrate connection, key_value entries become environment variables):
  WATSONX_DATA_BASE_URL     https://<cpd route>/lakehouse/api
  WATSONX_DATA_API_KEY      CPD (Zen) API key of the user
  WATSONX_DATA_INSTANCE_ID  watsonx.data instance id on CPD (numeric)
  WATSONX_DATA_USERNAME     CPD user name that owns the API key
  WATSONX_DATA_TLS_INSECURE_SKIP_VERIFY=true   only if the cluster uses a self-signed certificate
"""

import base64
import os
import sys


def apply_zen_auth() -> None:
    from lakehouse_mcp.client import watsonx

    user = os.environ.get("WATSONX_DATA_USERNAME", "").strip()
    key = os.environ.get("WATSONX_DATA_API_KEY", "").strip()
    if not user or not key:
        sys.exit("WATSONX_DATA_USERNAME and WATSONX_DATA_API_KEY are required")
    zen = base64.b64encode(f"{user}:{key}".encode()).decode()

    async def _get_auth_header(self) -> dict[str, str]:
        return {"Authorization": f"ZenApiKey {zen}"}

    watsonx.WatsonXClient._get_auth_header = _get_auth_header


if __name__ == "__main__":
    apply_zen_auth()
    from lakehouse_mcp.__main__ import main

    main()
```

Then run this from the folder that contains `wxd-sw-mcp`:

```bash
orchestrate toolkits add --kind mcp --name watsonx-data-sw \
  --description "Discover and query watsonx.data Software (CPD) Gold tables" \
  --package-root ./wxd-sw-mcp --language python \
  --command '["python","main.py","--transport","stdio"]' \
  --tools "*" --app-id wxdata_sw_mcp
```

For Python toolkits the tool filter isn't supported, so this imports all the server's tools. You choose the five you need when you attach tools to the agent in the next step. The new toolkit then shows up in the UI under **All tools**.

### The five tools to use

| Tool | Purpose |
|---|---|
| `list_engines` | Find a running Presto engine. `execute_select` requires an `engine_id`. |
| `list_schemas` | Discover schemas in a catalog. |
| `list_tables` | List the tables in a schema. |
| `describe_table` | Read column names and types before writing SQL. |
| `execute_select` | Run read-only SELECT queries. The server rejects INSERT, UPDATE, DELETE, DROP and similar statements. |

Leaving out the engine management, DDL, write, Spark and ingestion tools keeps the agent read-only and makes it easier for the model to choose the right tool.

![AI Gateway, MCP servers: the watsonx-data server exposing five tools](images/2-mcp-tools.png)

*The imported server under **AI Gateway** > **MCP servers**, exposing only the five tools.*

## 3. Create the agent

1. Go to **Build** > **Agent Builder** and choose **Create agent** > **Create from scratch**.
2. Name it:
   - SaaS: `gold_data_agent`
   - Software: `gold_data_agent_sw`

   Add a description, for example `Answers questions from Gold data in watsonx.data`.
3. Under **Model**, choose a strong tool-calling model such as **Claude Sonnet 4.6** (if it's available in your instance).
4. Under **Behavior**, paste the instructions below.
5. Under **Toolset**, attach only the five tools from your toolkit (`watsonx-data` or `watsonx-data-sw`). Choose **Add tool** and select them.
6. Choose **Deploy**.

![The gold_data_agent_sw Behavior tab: model, description and instructions](images/3-agent-config.png)

*The agent's **Behavior** tab (shown for `gold_data_agent_sw`).*

![The gold_data_agent_sw Tools tab with the five MCP tools attached](images/3-agent-tools.png)

*The agent's **Tools** tab with the five MCP tools attached.*

Instructions to paste:

```text
You answer questions using Gold data in watsonx.data.

HOW TO QUERY
1. Call list_engines to get a running Presto engine_id.
2. Use list_schemas and list_tables to find relevant tables.
3. Call describe_table before writing SQL.
4. Use execute_select with catalog_name, schema_name and a sql query, using fully qualified table names (catalog.schema.table) and always a LIMIT.
Only read data. Base answers strictly on query results. Never invent numbers.

HOW TO ANSWER
- Start with one short sentence that answers the question.
- Show the numbers in a markdown table.
- End with the SQL you ran in a sql code fence.
```

For the Software agent you can change the first line to `You answer questions using Gold data in watsonx.data Software (CPD).`

Tip: name the Gold catalog and schema in the instructions, for example "Use `wx_medallion.cfpb_gold`", so the agent doesn't scan unrelated schemas.

### Optional: add bar charts

The chat renders simple HTML. Inline-styled `<div>` and `<span>` elements render. Scripts, external images and SVG text are dropped. To draw a bar chart for rankings and trends, use these instructions instead of the ones above. They add the chart rules and the HTML template:

```text
You answer questions using Gold data in watsonx.data.

HOW TO QUERY
1. Call list_engines to get a running Presto engine_id.
2. Use list_schemas and list_tables to find relevant tables.
3. Call describe_table before writing SQL.
4. Use execute_select with catalog_name, schema_name and a sql query, using fully qualified table names (catalog.schema.table) and always a LIMIT.
Only read data. Base answers strictly on query results. Never invent numbers.

HOW TO ANSWER
- Start with one short sentence that answers the question.
- If the result is a ranking, a comparison across categories, or a trend over time (2 to 10 rows with one label
  column and one numeric column), draw a bar chart as HTML, then a markdown table with the same numbers.
- Otherwise answer with a markdown table only.
- End with the SQL you ran in a sql code fence.

HOW TO DRAW A CHART
Write the HTML directly in the reply. Do NOT put it in a code fence, do not indent it, do not describe it, and
leave one empty line before and after it. Use no script, no <img>, no <svg> and no external URLs.
One row per bar, in the order of the result. Replace the {{...}} fields:
  title    the chart title
  sub      one short line saying what is counted and from which table
  label    the row label, with & < > escaped
  pct      round(value / largest value * 100), at least 2
  value    the number with thousands separators
Exactly this markup:

<div style="font-family:'IBM Plex Sans',system-ui,sans-serif"><div style="font-size:14px;font-weight:600;color:#161616;margin:2px 0">{{title}}</div><div style="font-size:11px;color:#6f6f6f;margin:0 0 6px 0">{{sub}}</div>
<div style="display:flex;align-items:center;margin:4px 0;font-size:13px"><span style="width:120px;min-width:120px;color:#525252;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">{{label}}</span><span style="flex:1 1 auto;min-width:0"><span style="display:block;height:15px;width:{{pct}}%;background:linear-gradient(90deg,#6929c4,#1192e8);border-radius:2px"></span></span><span style="flex:0 0 72px;margin-left:8px;font-weight:600;color:#161616;white-space:nowrap">{{value}}</span></div>
</div>

Repeat the one-line bar <div> for each row, between the title lines and the final </div>.
```

The chart template relies on the model copying the markup exactly, so use a strong model and keep charts to about 10 bars. The screenshot in step 4 shows the chart rendered in the Orchestrate chat.

## 4. Ask a question

In the agent's preview pane, or from the main chat after you select the agent, ask:

> Using the cfpb_gold schema in wx_medallion, which 5 states have the most consumer complaints? Show the numbers.

Expand the reasoning or tool-call trace. You should see `list_engines`, `list_schemas`, `list_tables`, `describe_table` and `execute_select`, then an answer like one of these. The two instances hold different copies of the data, so the numbers differ.

| SaaS | | Software | |
|---|---|---|---|
| FL | 2,185,591 | TX | 2,494,911 |
| TX | 2,161,831 | FL | 2,474,654 |
| CA | 1,602,931 | CA | 1,787,973 |
| GA | 1,185,393 | GA | 1,329,796 |
| NY | 941,280 | NY | 1,041,974 |

![The agent's answer: the expanded execute_select step, a bar chart and the results table](images/4-agent-interaction.png)

*The agent's answer (Software instance) with the `execute_select` step expanded. The bar chart is the HTML the agent writes, rendered in the chat, followed by the results table.*

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| The first tool call fails, then works on retry | The MCP server starts on demand. The agent retries automatically. Ask again if it doesn't. |
| Connecting the MCP server fails or times out | Check the connection ID and that all keys are set in **Draft**, then retry. The import waits up to 30 seconds for the server to list tools. |
| `Provided API key could not be found` (Software) | The upstream server is signing in through IBM Cloud IAM. Use the launcher toolkit (`watsonx-data-sw`), not the `uvx ibm-watsonxdata-mcp-server` command. |
| `404 path ... was not found` (Software) | The base URL points at the DAS route. Use the main CPD route plus `/lakehouse/api`. |
| `WATSONX_DATA_USERNAME and WATSONX_DATA_API_KEY are required` (Software) | Add `WATSONX_DATA_USERNAME` to the connection in both Draft and Live. |
| TLS or certificate errors (Software) | Set `WATSONX_DATA_TLS_INSECURE_SKIP_VERIFY=true` in the connection if the cluster uses a self-signed certificate. Use a trusted certificate for production. |
| Authorization or "not found" errors from tools | Check the instance ID and the API key. Update the values in **both** Draft and Live. |
| The agent can't see a table | Confirm the catalog is associated with the running Presto engine in watsonx.data. |
| `execute_select` rejects the call | It takes the SQL in a parameter named `sql` and also needs `catalog_name`, `schema_name` and `engine_id`. Keep step 4 of the instructions as written. |

## Security notes

- Use a dedicated API key and, for Software, a dedicated CPD user scoped to the catalogs and engine the agent needs. Avoid using an administrator user outside a demo.
- Importing only `execute_select` among the query tools keeps the agent from changing data. For Software, the launcher imports all tools, so attach only the five to the agent.
- Don't paste credentials into agent instructions. Keep them in the connection.
- Skipping TLS verification is for test clusters only.

## References

- [watsonx.data MCP server](https://github.com/IBM/ibm-watsonxdata-mcp-server) and its [TOOLS.md](https://github.com/IBM/ibm-watsonxdata-mcp-server/blob/main/TOOLS.md)
- [Importing local MCP toolkits](https://developer.watson-orchestrate.ibm.com/tools/toolkits/local_mcp_toolkits)
