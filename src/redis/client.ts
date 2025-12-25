import { createClient, createCluster, RedisClientType, RedisClusterType } from 'redis';
import { ServerConfig } from '../types';
import { logger } from '../utils/logger';

export class RedisClient {
  private client: RedisClientType | RedisClusterType;
  private config: ServerConfig['redis'];
  private isCluster: boolean;
  private connectionPool: Array<RedisClientType | RedisClusterType> = [];
  private currentPoolIndex = 0;
  private reconnectAttempts = 0;
  private maxReconnectAttempts = 10;
  private reconnectDelay = 1000; // Start with 1 second

  constructor(config: ServerConfig['redis']) {
    this.config = config;
    this.isCluster = config.cluster?.enabled || false;
    
    if (this.isCluster && config.cluster?.nodes) {
      this.client = createCluster({
        rootNodes: config.cluster.nodes.map(node => ({
          socket: {
            host: node.host,
            port: node.port,
          }
        })),
        defaults: {
          password: config.password,
          socket: {
            reconnectStrategy: (retries) => this.getReconnectDelay(retries),
          },
        },
        useReplicas: true,
      });
    } else {
      this.client = createClient({
        socket: {
          host: config.host,
          port: config.port,
          reconnectStrategy: (retries) => this.getReconnectDelay(retries),
        },
        password: config.password,
        database: config.db,
      });
    }

    this.setupEventHandlers();
    this.initializeConnectionPool();
  }

  private getReconnectDelay(retries: number): number {
    // Exponential backoff with jitter
    const baseDelay = Math.min(this.reconnectDelay * Math.pow(2, retries), 30000);
    const jitter = Math.random() * 1000;
    return baseDelay + jitter;
  }

  private async initializeConnectionPool(): Promise<void> {
    const poolSize = this.config.pool?.max || 10;
    
    for (let i = 0; i < poolSize; i++) {
      let poolClient: RedisClientType | RedisClusterType;
      
      if (this.isCluster && this.config.cluster?.nodes) {
        poolClient = createCluster({
          rootNodes: this.config.cluster.nodes.map(node => ({
            socket: {
              host: node.host,
              port: node.port,
            }
          })),
          defaults: {
            password: this.config.password,
            socket: {
              reconnectStrategy: (retries) => this.getReconnectDelay(retries),
            },
          },
          useReplicas: true,
        });
      } else {
        poolClient = createClient({
          socket: {
            host: this.config.host,
            port: this.config.port,
            reconnectStrategy: (retries) => this.getReconnectDelay(retries),
          },
          password: this.config.password,
          database: this.config.db,
        });
      }

      this.setupPoolClientEventHandlers(poolClient, i);
      this.connectionPool.push(poolClient);
    }
  }

  private setupEventHandlers(): void {
    this.client.on('error', (err) => {
      logger.error('Redis client error', { 
        error: err.message,
        isCluster: this.isCluster,
        reconnectAttempts: this.reconnectAttempts 
      });
      this.handleConnectionError(err);
    });

    this.client.on('connect', () => {
      logger.info('Redis client connected', { isCluster: this.isCluster });
      this.reconnectAttempts = 0; // Reset on successful connection
    });

    this.client.on('ready', () => {
      logger.info('Redis client ready', { isCluster: this.isCluster });
    });

    this.client.on('end', () => {
      logger.info('Redis client connection ended', { isCluster: this.isCluster });
    });

    this.client.on('reconnecting', () => {
      this.reconnectAttempts++;
      logger.warn('Redis client reconnecting', { 
        attempt: this.reconnectAttempts,
        maxAttempts: this.maxReconnectAttempts 
      });
    });

    if (this.isCluster) {
      (this.client as RedisClusterType).on('node-error', (err, node) => {
        logger.error('Redis cluster node error', { 
          error: err.message, 
          node: `${node.host}:${node.port}` 
        });
      });

      (this.client as RedisClusterType).on('failover', (err, node) => {
        logger.warn('Redis cluster failover', { 
          error: err?.message, 
          node: `${node.host}:${node.port}` 
        });
      });
    }
  }

  private setupPoolClientEventHandlers(client: RedisClientType | RedisClusterType, index: number): void {
    client.on('error', (err) => {
      logger.error('Redis pool client error', { 
        error: err.message,
        poolIndex: index,
        isCluster: this.isCluster 
      });
    });

    client.on('connect', () => {
      logger.debug('Redis pool client connected', { poolIndex: index });
    });
  }

  private handleConnectionError(error: Error): void {
    if (this.reconnectAttempts >= this.maxReconnectAttempts) {
      logger.error('Max reconnection attempts reached', { 
        attempts: this.reconnectAttempts,
        error: error.message 
      });
      // Could emit an event here for application-level handling
    }
  }

  async connect(): Promise<void> {
    try {
      await this.client.connect();
      
      // Connect pool clients
      const poolConnections = this.connectionPool.map(async (client, index) => {
        try {
          await client.connect();
          logger.debug('Pool client connected', { poolIndex: index });
        } catch (error) {
          logger.error('Failed to connect pool client', { 
            poolIndex: index, 
            error: (error as Error).message 
          });
        }
      });

      await Promise.allSettled(poolConnections);

      logger.info('Redis connection established', {
        host: this.config.host,
        port: this.config.port,
        db: this.config.db,
        isCluster: this.isCluster,
        poolSize: this.connectionPool.length,
      });
    } catch (error) {
      logger.error('Failed to connect to Redis', { error: (error as Error).message });
      throw error;
    }
  }

  async disconnect(): Promise<void> {
    try {
      // Disconnect pool clients first
      const poolDisconnections = this.connectionPool.map(async (client, index) => {
        try {
          await client.disconnect();
          logger.debug('Pool client disconnected', { poolIndex: index });
        } catch (error) {
          logger.error('Error disconnecting pool client', { 
            poolIndex: index, 
            error: (error as Error).message 
          });
        }
      });

      await Promise.allSettled(poolDisconnections);

      // Disconnect main client
      await this.client.disconnect();
      logger.info('Redis connection closed');
    } catch (error) {
      logger.error('Error disconnecting from Redis', { error: (error as Error).message });
      throw error;
    }
  }

  getClient(): RedisClientType | RedisClusterType {
    return this.client;
  }

  getPoolClient(): RedisClientType | RedisClusterType {
    // Round-robin selection from pool
    const client = this.connectionPool[this.currentPoolIndex];
    this.currentPoolIndex = (this.currentPoolIndex + 1) % this.connectionPool.length;
    return client;
  }

  async isConnected(): Promise<boolean> {
    try {
      if (this.isCluster) {
        // For cluster, try to execute a simple command
        await (this.client as RedisClusterType).set('__health_check__', '1', { EX: 1 });
        return true;
      } else {
        await (this.client as RedisClientType).ping();
        return true;
      }
    } catch {
      return false;
    }
  }

  async isHealthy(): Promise<boolean> {
    try {
      // Check main client
      if (this.isCluster) {
        await (this.client as RedisClusterType).set('__health_check__', '1', { EX: 1 });
      } else {
        await (this.client as RedisClientType).ping();
      }
      
      // Check at least half of pool clients are healthy
      const poolHealthChecks = this.connectionPool.map(async (client, index) => {
        try {
          if (this.isCluster) {
            await (client as RedisClusterType).set('__health_check_pool__', '1', { EX: 1 });
          } else {
            await (client as RedisClientType).ping();
          }
          return true;
        } catch {
          return false;
        }
      });

      const healthResults = await Promise.allSettled(poolHealthChecks);
      const healthyCount = healthResults.filter(result => 
        result.status === 'fulfilled' && result.value === true
      ).length;

      const minHealthyClients = Math.ceil(this.connectionPool.length / 2);
      return healthyCount >= minHealthyClients;
    } catch {
      return false;
    }
  }

  async executeWithRetry<T>(
    operation: (client: RedisClientType | RedisClusterType) => Promise<T>,
    maxRetries: number = this.config.maxRetriesPerRequest
  ): Promise<T> {
    let lastError: Error;
    
    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      try {
        const client = attempt === 0 ? this.client : this.getPoolClient();
        return await operation(client);
      } catch (error) {
        lastError = error as Error;
        
        if (attempt < maxRetries) {
          const delay = this.getReconnectDelay(attempt);
          logger.warn('Redis operation failed, retrying', { 
            attempt: attempt + 1, 
            maxRetries, 
            delay,
            error: lastError.message 
          });
          await new Promise(resolve => setTimeout(resolve, delay));
        }
      }
    }
    
    logger.error('Redis operation failed after all retries', { 
      maxRetries, 
      error: lastError!.message 
    });
    throw lastError!;
  }
}