import { loadConfig } from './config.js';
import { createBackendRuntime } from './app.js';

async function main() {
  const config = loadConfig();
  const runtime = await createBackendRuntime(config);
  const actualPort = await runtime.start(config.port);
  console.log(
    `[backend] listening on http://127.0.0.1:${actualPort} (schemaVersion=${runtime.schemaVersion}, gateway=${config.gatewayUrl}, agent=${config.agentUrl})`
  );

  const shutdown = async (signal: string) => {
    console.log(`[backend] received ${signal}, shutting down gracefully...`);
    await runtime.stop();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('[backend] fatal startup error:', err);
  process.exit(1);
});
