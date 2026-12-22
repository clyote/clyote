# Clyote plugin

Load data from an HTTP API with Clyote, from its documentation to a tested pipeline.

The plugin holds:

- the `clyote` MCP server, which reads and tests and, as registered here, changes nothing;
- the `clyote` skill, the path from API documentation to data;
- the `clyote` agent, which follows the skill.

It needs the `clyote` command on `PATH`: see the [installation steps](https://github.com/clyote/clyote-cli#readme).

```sh
claude plugin marketplace add clyote/clyote-cli
claude plugin install clyote@clyote
```

To let the server write, register it yourself instead: [Connect an AI client](https://github.com/clyote/clyote-cli/blob/main/docs/operations/mcp-clients.md). MCP support is experimental.
