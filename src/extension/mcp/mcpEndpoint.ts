// The server name in client configs. Kept here, not in mcpServer.ts, so
// "Copy MCP Config" does not load the MCP SDK.
export const MCP_SERVER_NAME = "rapidb";
export const MCP_LOOPBACK_ADDRESS = "127.0.0.1";
export const MCP_ENDPOINT_PATH = "/mcp";

export function mcpEndpointUrl(port: number): string {
  return `http://${MCP_LOOPBACK_ADDRESS}:${port}${MCP_ENDPOINT_PATH}`;
}
