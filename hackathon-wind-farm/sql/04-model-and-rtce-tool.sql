-- Step 2a: the agent's brain and its live context.
--
-- 1) The model: Claude hosted in Confluent (Flink Native Inference), no key to manage. It uses the
--    'confluent-chat' input format, as the airline lab's agent does, because this agent calls tools.
CREATE MODEL IF NOT EXISTS maintenance_agent_model
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.input_format' = 'confluent-chat',
  'confluent.params.max_tokens' = '1024'
);

-- 2) The tool: the Real-Time Context Engine (RTCE) MCP server, through the Flink connection
--    'rtce-connection'. Create that connection once with:  uv run setup-rtce --agent-connection
--    Before the agent can read a topic, enable its Lightning Table in the Console (walkthrough step 5).
CREATE TOOL IF NOT EXISTS maintenance_live_context
USING CONNECTION `rtce-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'getMetadata,queryData',
  'request_timeout' = '30'
);
