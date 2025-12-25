import express from 'express';
import { createServer, Server as HttpServer } from 'http';
import { Server as SocketIOServer, Namespace } from 'socket.io';
import cors from 'cors';
import { ServerConfig, SocketMiddleware } from '../types';
import { RedisClient } from '../redis/client';
import { logger } from '../utils/logger';
import { SocketIONamespaceManager, NamespaceManager } from './NamespaceManager';

export interface SocketServer {
  start(port: number): Promise<void>;
  stop(): Promise<void>;
  getNamespace(name: string): Namespace;
  registerMiddleware(middleware: SocketMiddleware): void;
  getNamespaceManager(): NamespaceManager;
}

export class SocketIOServerImpl implements SocketServer {
  private app: express.Application;
  private httpServer: HttpServer;
  private io!: SocketIOServer; // Definite assignment assertion since it's initialized in setupSocketIO
  private redisClient: RedisClient;
  private config: ServerConfig;
  private isRunning: boolean = false;
  private namespaceManager!: NamespaceManager; // Initialized in setupSocketIO

  constructor(config: ServerConfig) {
    this.config = config;
    this.app = express();
    this.httpServer = createServer(this.app);
    this.redisClient = new RedisClient(config.redis);
    
    this.setupExpress();
    this.setupSocketIO();
    this.setupGracefulShutdown();
  }

  private setupExpress(): void {
    // CORS middleware
    this.app.use(cors({
      origin: this.config.cors.origin,
      credentials: true,
    }));

    // Health check endpoint
    this.app.get('/health', async (req, res) => {
      try {
        const redisConnected = await this.redisClient.isConnected();
        // const namespaceStats = this.namespaceManager ? this.namespaceManager.getNamespaceStats() : [];
        
        const status = {
          status: 'ok',
          timestamp: new Date().toISOString(),
          redis: redisConnected ? 'connected' : 'disconnected',
          uptime: process.uptime(),
          // namespaces: namespaceStats,
        };
        res.json(status);
      } catch (error) {
        logger.error('Health check failed', { error: (error as Error).message });
        res.status(500).json({
          status: 'error',
          timestamp: new Date().toISOString(),
          error: 'Health check failed',
        });
      }
    });

    // Basic info endpoint
    this.app.get('/', (req, res) => {
      res.json({
        name: 'Socket.io Migration Server',
        version: '1.0.0',
        status: 'running',
      });
    });
  }

  private setupSocketIO(): void {
    this.io = new SocketIOServer(this.httpServer, {
      cors: {
        origin: this.config.cors.origin,
        methods: ['GET', 'POST'],
        credentials: true,
      },
      transports: ['websocket', 'polling'],
    });

    // Initialize namespace manager
    this.namespaceManager = new SocketIONamespaceManager(this.io);

    // Global middleware for logging connections
    this.io.use((socket, next) => {
      logger.info('New socket connection attempt', {
        socketId: socket.id,
        remoteAddress: socket.handshake.address,
      });
      next();
    });

    // Connection event logging
    this.io.on('connection', (socket) => {
      logger.info('Socket connected', {
        socketId: socket.id,
        remoteAddress: socket.handshake.address,
      });

      socket.on('disconnect', (reason) => {
        logger.info('Socket disconnected', {
          socketId: socket.id,
          reason,
        });
      });

      socket.on('error', (error) => {
        logger.error('Socket error', {
          socketId: socket.id,
          error: error.message,
        });
      });
    });
  }

  private setupGracefulShutdown(): void {
    const shutdown = async (signal: string) => {
      logger.info(`Received ${signal}, starting graceful shutdown`);
      try {
        await this.stop();
        process.exit(0);
      } catch (error) {
        logger.error('Error during shutdown', { error: (error as Error).message });
        process.exit(1);
      }
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));
    
    process.on('uncaughtException', (error) => {
      logger.error('Uncaught exception', { error: error.message, stack: error.stack });
      process.exit(1);
    });

    process.on('unhandledRejection', (reason, promise) => {
      logger.error('Unhandled rejection', { reason, promise });
      process.exit(1);
    });
  }

  async start(port: number): Promise<void> {
    try {
      // Connect to Redis first
      await this.redisClient.connect();

      // Start HTTP server
      await new Promise<void>((resolve, reject) => {
        this.httpServer.listen(port, (err?: Error) => {
          if (err) {
            reject(err);
          } else {
            resolve();
          }
        });
      });

      this.isRunning = true;
      logger.info('Socket.io server started', {
        port,
        nodeEnv: this.config.nodeEnv,
        redisHost: this.config.redis.host,
        redisPort: this.config.redis.port,
      });
    } catch (error) {
      logger.error('Failed to start server', { error: (error as Error).message });
      throw error;
    }
  }

  async stop(): Promise<void> {
    if (!this.isRunning) {
      return;
    }

    try {
      logger.info('Stopping Socket.io server');

      // Close all socket connections
      this.io.close();

      // Close HTTP server
      await new Promise<void>((resolve, reject) => {
        this.httpServer.close((err) => {
          if (err) {
            reject(err);
          } else {
            resolve();
          }
        });
      });

      // Disconnect from Redis
      await this.redisClient.disconnect();

      this.isRunning = false;
      logger.info('Socket.io server stopped successfully');
    } catch (error) {
      logger.error('Error stopping server', { error: (error as Error).message });
      throw error;
    }
  }

  getNamespace(name: string): Namespace {
    const namespace = this.namespaceManager.getNamespace(name);
    if (!namespace) {
      throw new Error(`Namespace '${name}' not found or disabled`);
    }
    return namespace;
  }

  registerMiddleware(middleware: SocketMiddleware): void {
    this.io.use(middleware);
  }

  getRedisClient(): RedisClient {
    return this.redisClient;
  }

  isServerRunning(): boolean {
    return this.isRunning;
  }

  getNamespaceManager(): NamespaceManager {
    return this.namespaceManager;
  }
}