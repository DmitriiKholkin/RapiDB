/** Where a RapiDB MCP server listens, as every part of it names the place. */
export const MCP_LOOPBACK_ADDRESS = "127.0.0.1";
export const MCP_ENDPOINT_PATH = "/mcp";

export function mcpEndpointUrl(port: number): string {
  return `http://${MCP_LOOPBACK_ADDRESS}:${port}${MCP_ENDPOINT_PATH}`;
}
