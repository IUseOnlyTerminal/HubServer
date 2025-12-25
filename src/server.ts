import { SocketIOServerImpl } from './server/SocketServer';
import { serverConfig } from './config';
import { logger } from './utils/logger';

async function main() {
  try {
    // Update logger with configured log level
    // const loggerWithLevel = new (require('./utils/logger').ConsoleLogger)(serverConfig.logging.level);
    
    logger.info('Starting Socket.io Migration Server', {
      nodeEnv: serverConfig.nodeEnv,
      port: serverConfig.port,
    });

    const server = new SocketIOServerImpl(serverConfig);
    await server.start(serverConfig.port);

    logger.info('Server is ready to accept connections');
  } catch (error) {
    logger.error('Failed to start server', { error: (error as Error).message });
    process.exit(1);
  }
}

// Start the server
main().catch((error) => {
  logger.error('Unhandled error in main', { error: error.message });
  process.exit(1);
});