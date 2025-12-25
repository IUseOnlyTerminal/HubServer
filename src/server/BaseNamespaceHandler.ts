import { Namespace, Socket } from 'socket.io';
import { logger } from '../utils/logger';
import { ConnectionManager } from '../redis/ConnectionManager';

export interface AuthenticationData {
  userId?: number;
  token?: string;
  isHost?: boolean;
  isAdmin?: boolean;
  [key: string]: any;
}

export interface NamespaceHandlerConfig {
  namespace: string;
  requiresAuth: boolean;
  rateLimiting?: {
    maxConnections?: number;
    windowMs?: number;
    maxEvents?: number;
  };
}

export interface SocketMiddleware {
  (socket: Socket, next: (err?: Error) => void): void;
}

export abstract class BaseNamespaceHandler {
  protected namespace: Namespace;
  protected connectionManager: ConnectionManager;
  protected config: NamespaceHandlerConfig;
  private connectionCounts: Map<string, number> = new Map();
  private eventCounts: Map<string, { count: number; resetTime: number }> = new Map();

  constructor(
    namespace: Namespace,
    connectionManager: ConnectionManager,
    config: NamespaceHandlerConfig
  ) {
    this.namespace = namespace;
    this.connectionManager = connectionManager;
    this.config = config;
    
    this.setupMiddleware();
    this.setupEventHandlers();
  }

  private setupMiddleware(): void {
    // Authentication middleware
    if (this.config.requiresAuth) {
      this.namespace.use(this.createAuthenticationMiddleware());
    }

    // Rate limiting middleware
    if (this.config.rateLimiting) {
      this.namespace.use(this.createRateLimitingMiddleware());
    }

    // Custom middleware from subclasses
    const customMiddleware = this.getCustomMiddleware();
    customMiddleware.forEach(middleware => {
      this.namespace.use(middleware);
    });

    logger.info('Middleware setup completed', {
      namespace: this.config.namespace,
      requiresAuth: this.config.requiresAuth,
      rateLimiting: !!this.config.rateLimiting,
      customMiddlewareCount: customMiddleware.length,
    });
  }

  private setupEventHandlers(): void {
    this.namespace.on('connection', (socket: Socket) => {
      this.handleConnection(socket);
      
      socket.on('disconnect', (reason) => {
        this.handleDisconnection(socket, reason);
      });

      socket.on('error', (error) => {
        this.handleError(socket, error);
      });

      // Setup custom event handlers from subclasses
      this.setupCustomEventHandlers(socket);
    });
  }

  private createAuthenticationMiddleware(): SocketMiddleware {
    return async (socket: Socket, next: (err?: Error) => void) => {
      try {
        const authData = await this.authenticateSocket(socket);
        
        if (!authData) {
          logger.warn('Authentication failed', {
            namespace: this.config.namespace,
            socketId: socket.id,
            remoteAddress: socket.handshake.address,
          });
          return next(new Error('Authentication failed'));
        }

        // Store authentication data in socket
        socket.data.auth = authData;
        
        logger.debug('Socket authenticated', {
          namespace: this.config.namespace,
          socketId: socket.id,
          userId: authData.userId,
          isHost: authData.isHost,
          isAdmin: authData.isAdmin,
        });

        next();
      } catch (error) {
        logger.error('Authentication error', {
          namespace: this.config.namespace,
          socketId: socket.id,
          error: (error as Error).message,
        });
        next(error as Error);
      }
    };
  }

  private createRateLimitingMiddleware(): SocketMiddleware {
    return (socket: Socket, next: (err?: Error) => void) => {
      const clientId = this.getClientIdentifier(socket);
      const now = Date.now();
      const config = this.config.rateLimiting!;

      // Check connection limits
      if (config.maxConnections) {
        const currentConnections = this.connectionCounts.get(clientId) || 0;
        if (currentConnections >= config.maxConnections) {
          logger.warn('Connection limit exceeded', {
            namespace: this.config.namespace,
            clientId,
            currentConnections,
            maxConnections: config.maxConnections,
          });
          return next(new Error('Connection limit exceeded'));
        }
      }

      // Check event rate limits
      if (config.maxEvents && config.windowMs) {
        const eventData = this.eventCounts.get(clientId);
        if (eventData) {
          if (now < eventData.resetTime) {
            if (eventData.count >= config.maxEvents) {
              logger.warn('Event rate limit exceeded', {
                namespace: this.config.namespace,
                clientId,
                eventCount: eventData.count,
                maxEvents: config.maxEvents,
              });
              return next(new Error('Rate limit exceeded'));
            }
          } else {
            // Reset the counter
            this.eventCounts.set(clientId, { count: 1, resetTime: now + config.windowMs });
          }
        } else {
          this.eventCounts.set(clientId, { count: 1, resetTime: now + config.windowMs });
        }
      }

      next();
    };
  }

  private getClientIdentifier(socket: Socket): string {
    // Use user ID if authenticated, otherwise use IP address
    const auth = socket.data.auth as AuthenticationData;
    return auth?.userId?.toString() || socket.handshake.address;
  }

  private handleConnection(socket: Socket): void {
    const clientId = this.getClientIdentifier(socket);
    const currentCount = this.connectionCounts.get(clientId) || 0;
    this.connectionCounts.set(clientId, currentCount + 1);

    logger.info('Socket connected to namespace', {
      namespace: this.config.namespace,
      socketId: socket.id,
      clientId,
      connectionCount: currentCount + 1,
    });

    // Call subclass connection handler
    this.onConnection(socket);
  }

  private handleDisconnection(socket: Socket, reason: string): void {
    const clientId = this.getClientIdentifier(socket);
    const currentCount = this.connectionCounts.get(clientId) || 0;
    
    if (currentCount > 1) {
      this.connectionCounts.set(clientId, currentCount - 1);
    } else {
      this.connectionCounts.delete(clientId);
    }

    logger.info('Socket disconnected from namespace', {
      namespace: this.config.namespace,
      socketId: socket.id,
      clientId,
      reason,
      remainingConnections: Math.max(0, currentCount - 1),
    });

    // Call subclass disconnection handler
    this.onDisconnection(socket, reason);
  }

  private handleError(socket: Socket, error: Error): void {
    logger.error('Socket error in namespace', {
      namespace: this.config.namespace,
      socketId: socket.id,
      error: error.message,
      stack: error.stack,
    });

    // Call subclass error handler
    this.onError(socket, error);
  }

  // Abstract methods that subclasses must implement
  protected abstract authenticateSocket(socket: Socket): Promise<AuthenticationData | null>;
  protected abstract onConnection(socket: Socket): void;
  protected abstract onDisconnection(socket: Socket, reason: string): void;
  protected abstract setupCustomEventHandlers(socket: Socket): void;

  // Optional methods that subclasses can override
  protected getCustomMiddleware(): SocketMiddleware[] {
    return [];
  }

  protected onError(socket: Socket, error: Error): void {
    // Default implementation - subclasses can override
  }

  // Utility methods for subclasses
  protected emitToSocket(socket: Socket, event: string, data: any): void {
    try {
      socket.emit(event, data);
      logger.debug('Event emitted to socket', {
        namespace: this.config.namespace,
        socketId: socket.id,
        event,
      });
    } catch (error) {
      logger.error('Failed to emit event to socket', {
        namespace: this.config.namespace,
        socketId: socket.id,
        event,
        error: (error as Error).message,
      });
    }
  }

  protected emitToRoom(room: string, event: string, data: any, excludeSocket?: Socket): void {
    try {
      if (excludeSocket) {
        excludeSocket.to(room).emit(event, data);
      } else {
        this.namespace.to(room).emit(event, data);
      }
      
      logger.debug('Event emitted to room', {
        namespace: this.config.namespace,
        room,
        event,
        excludedSocket: excludeSocket?.id,
      });
    } catch (error) {
      logger.error('Failed to emit event to room', {
        namespace: this.config.namespace,
        room,
        event,
        error: (error as Error).message,
      });
    }
  }

  protected emitToAll(event: string, data: any, excludeSocket?: Socket): void {
    try {
      if (excludeSocket) {
        excludeSocket.broadcast.emit(event, data);
      } else {
        this.namespace.emit(event, data);
      }
      
      logger.debug('Event emitted to all sockets', {
        namespace: this.config.namespace,
        event,
        excludedSocket: excludeSocket?.id,
      });
    } catch (error) {
      logger.error('Failed to emit event to all sockets', {
        namespace: this.config.namespace,
        event,
        error: (error as Error).message,
      });
    }
  }

  protected joinRoom(socket: Socket, room: string): void {
    try {
      socket.join(room);
      logger.debug('Socket joined room', {
        namespace: this.config.namespace,
        socketId: socket.id,
        room,
      });
    } catch (error) {
      logger.error('Failed to join room', {
        namespace: this.config.namespace,
        socketId: socket.id,
        room,
        error: (error as Error).message,
      });
    }
  }

  protected leaveRoom(socket: Socket, room: string): void {
    try {
      socket.leave(room);
      logger.debug('Socket left room', {
        namespace: this.config.namespace,
        socketId: socket.id,
        room,
      });
    } catch (error) {
      logger.error('Failed to leave room', {
        namespace: this.config.namespace,
        socketId: socket.id,
        room,
        error: (error as Error).message,
      });
    }
  }

  protected getSocketRooms(socket: Socket): Set<string> {
    return socket.rooms;
  }

  protected getRoomSockets(room: string): Promise<Set<string>> {
    return this.namespace.in(room).allSockets();
  }

  protected getAuthData(socket: Socket): AuthenticationData | null {
    return socket.data.auth || null;
  }

  protected isAuthenticated(socket: Socket): boolean {
    return !!socket.data.auth;
  }

  protected isHost(socket: Socket): boolean {
    const auth = this.getAuthData(socket);
    return auth?.isHost || false;
  }

  protected isAdmin(socket: Socket): boolean {
    const auth = this.getAuthData(socket);
    return auth?.isAdmin || false;
  }

  protected getUserId(socket: Socket): number | null {
    const auth = this.getAuthData(socket);
    return auth?.userId || null;
  }

  // Statistics and monitoring
  public getConnectionStats(): { totalConnections: number; uniqueClients: number } {
    const totalConnections = Array.from(this.connectionCounts.values()).reduce((sum, count) => sum + count, 0);
    const uniqueClients = this.connectionCounts.size;
    
    return { totalConnections, uniqueClients };
  }

  public getNamespaceInfo(): { namespace: string; config: NamespaceHandlerConfig; stats: any } {
    return {
      namespace: this.config.namespace,
      config: this.config,
      stats: this.getConnectionStats(),
    };
  }
}