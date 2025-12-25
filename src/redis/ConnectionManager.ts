import { RedisClientType, RedisClusterType } from 'redis';
import { logger } from '../utils/logger';

export interface ConnectionModel {
  connectionId: string;
  userId: number;
  isHost: boolean;
  isAdmin: boolean;
  seat?: number;
  seatRequested?: number;
  isMuted: boolean;
  isBusy: boolean;
  videoStatus: boolean;
  hold: boolean;
  hostTasksAccepted?: boolean;
  hostRewardWon?: number;
  hostTaskCompletionTime?: Date;
}

export interface ConnectionManager {
  addConnection(roomId: string, connection: ConnectionModel): Promise<void>;
  removeConnection(roomId: string, connectionId: string): Promise<void>;
  getConnections(roomId: string): Promise<ConnectionModel[]>;
  getUserConnection(userId: number): Promise<string | null>;
  cleanupUserConnections(connectionId: string): Promise<void>;
  storeConnectionState(connectionId: string, state: any): Promise<void>;
  getConnectionState(connectionId: string): Promise<any>;
  getConnectionRooms(connectionId: string): Promise<string[]>;
  getRoomConnectionCount(roomId: string): Promise<number>;
  getUsersInRoom(roomId: string): Promise<number[]>;
  isUserInRoom(roomId: string, userId: number): Promise<boolean>;
  getMultipleUserConnections(userIds: number[]): Promise<Map<number, string | null>>;
  getActiveUserConnections(userIds: number[]): Promise<Map<number, string>>;
}

export class RedisConnectionManager implements ConnectionManager {
  private client: RedisClientType | RedisClusterType;
  private readonly ROOM_CONNECTIONS_PREFIX = 'room:connections:';
  private readonly USER_CONNECTION_PREFIX = 'user:connection:';
  private readonly CONNECTION_STATE_PREFIX = 'connection:state:';
  private readonly CONNECTION_ROOMS_PREFIX = 'connection:rooms:';

  constructor(client: RedisClientType | RedisClusterType) {
    this.client = client;
  }

  async addConnection(roomId: string, connection: ConnectionModel): Promise<void> {
    try {
      const roomKey = `${this.ROOM_CONNECTIONS_PREFIX}${roomId}`;
      const userKey = `${this.USER_CONNECTION_PREFIX}${connection.userId}`;
      const connectionRoomsKey = `${this.CONNECTION_ROOMS_PREFIX}${connection.connectionId}`;

      // Use pipeline for atomic operations
      const pipeline = this.client.multi();
      
      // Add connection to room
      pipeline.hSet(roomKey, connection.connectionId, JSON.stringify(connection));
      
      // Map user to connection
      pipeline.set(userKey, connection.connectionId);
      
      // Track which rooms this connection is in
      pipeline.sAdd(connectionRoomsKey, roomId);
      
      // Set expiration for cleanup (24 hours)
      pipeline.expire(roomKey, 86400);
      pipeline.expire(userKey, 86400);
      pipeline.expire(connectionRoomsKey, 86400);

      await pipeline.exec();

      logger.debug('Connection added to room', {
        roomId,
        connectionId: connection.connectionId,
        userId: connection.userId,
      });
    } catch (error) {
      logger.error('Failed to add connection to room', {
        roomId,
        connectionId: connection.connectionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async removeConnection(roomId: string, connectionId: string): Promise<void> {
    try {
      const roomKey = `${this.ROOM_CONNECTIONS_PREFIX}${roomId}`;
      const connectionRoomsKey = `${this.CONNECTION_ROOMS_PREFIX}${connectionId}`;

      // Get connection data before removing to get userId
      const connectionData = await this.client.hGet(roomKey, connectionId);
      
      const pipeline = this.client.multi();
      
      // Remove connection from room
      pipeline.hDel(roomKey, connectionId);
      
      // Remove room from connection's room set
      pipeline.sRem(connectionRoomsKey, roomId);

      if (connectionData) {
        const connection: ConnectionModel = JSON.parse(connectionData);
        const userKey = `${this.USER_CONNECTION_PREFIX}${connection.userId}`;
        
        // Check if this is the user's current connection
        const currentUserConnection = await this.client.get(userKey);
        if (currentUserConnection === connectionId) {
          pipeline.del(userKey);
        }
      }

      await pipeline.exec();

      logger.debug('Connection removed from room', {
        roomId,
        connectionId,
      });
    } catch (error) {
      logger.error('Failed to remove connection from room', {
        roomId,
        connectionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getConnections(roomId: string): Promise<ConnectionModel[]> {
    try {
      const roomKey = `${this.ROOM_CONNECTIONS_PREFIX}${roomId}`;
      const connectionData = await this.client.hGetAll(roomKey);

      const connections: ConnectionModel[] = [];
      for (const [connectionId, data] of Object.entries(connectionData)) {
        try {
          const connection: ConnectionModel = JSON.parse(data);
          connections.push(connection);
        } catch (parseError) {
          logger.warn('Failed to parse connection data', {
            roomId,
            connectionId,
            error: (parseError as Error).message,
          });
        }
      }

      return connections;
    } catch (error) {
      logger.error('Failed to get connections for room', {
        roomId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getUserConnection(userId: number): Promise<string | null> {
    try {
      const userKey = `${this.USER_CONNECTION_PREFIX}${userId}`;
      const connectionId = await this.client.get(userKey);
      return connectionId;
    } catch (error) {
      logger.error('Failed to get user connection', {
        userId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async cleanupUserConnections(connectionId: string): Promise<void> {
    try {
      const connectionRoomsKey = `${this.CONNECTION_ROOMS_PREFIX}${connectionId}`;
      
      // Get all rooms this connection was in
      const rooms = await this.client.sMembers(connectionRoomsKey);
      
      if (rooms.length === 0) {
        return;
      }

      const pipeline = this.client.multi();
      
      // Remove connection from all rooms
      for (const roomId of rooms) {
        const roomKey = `${this.ROOM_CONNECTIONS_PREFIX}${roomId}`;
        
        // Get connection data to find userId
        const connectionData = await this.client.hGet(roomKey, connectionId);
        if (connectionData) {
          const connection: ConnectionModel = JSON.parse(connectionData);
          const userKey = `${this.USER_CONNECTION_PREFIX}${connection.userId}`;
          
          // Remove user connection mapping if it matches this connection
          const currentUserConnection = await this.client.get(userKey);
          if (currentUserConnection === connectionId) {
            pipeline.del(userKey);
          }
        }
        
        pipeline.hDel(roomKey, connectionId);
      }
      
      // Remove connection's room set
      pipeline.del(connectionRoomsKey);
      
      // Remove connection state
      const connectionStateKey = `${this.CONNECTION_STATE_PREFIX}${connectionId}`;
      pipeline.del(connectionStateKey);

      await pipeline.exec();

      logger.info('Cleaned up user connections', {
        connectionId,
        roomsCount: rooms.length,
      });
    } catch (error) {
      logger.error('Failed to cleanup user connections', {
        connectionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async storeConnectionState(connectionId: string, state: any): Promise<void> {
    try {
      const stateKey = `${this.CONNECTION_STATE_PREFIX}${connectionId}`;
      await this.client.setEx(stateKey, 86400, JSON.stringify(state)); // 24 hour expiration
      
      logger.debug('Connection state stored', { connectionId });
    } catch (error) {
      logger.error('Failed to store connection state', {
        connectionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getConnectionState(connectionId: string): Promise<any> {
    try {
      const stateKey = `${this.CONNECTION_STATE_PREFIX}${connectionId}`;
      const stateData = await this.client.get(stateKey);
      
      if (!stateData) {
        return null;
      }

      return JSON.parse(stateData);
    } catch (error) {
      logger.error('Failed to get connection state', {
        connectionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getConnectionRooms(connectionId: string): Promise<string[]> {
    try {
      const connectionRoomsKey = `${this.CONNECTION_ROOMS_PREFIX}${connectionId}`;
      return await this.client.sMembers(connectionRoomsKey);
    } catch (error) {
      logger.error('Failed to get connection rooms', {
        connectionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getRoomConnectionCount(roomId: string): Promise<number> {
    try {
      const roomKey = `${this.ROOM_CONNECTIONS_PREFIX}${roomId}`;
      return await this.client.hLen(roomKey);
    } catch (error) {
      logger.error('Failed to get room connection count', {
        roomId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getUsersInRoom(roomId: string): Promise<number[]> {
    try {
      const connections = await this.getConnections(roomId);
      return connections.map(connection => connection.userId);
    } catch (error) {
      logger.error('Failed to get users in room', {
        roomId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async isUserInRoom(roomId: string, userId: number): Promise<boolean> {
    try {
      const userConnectionId = await this.getUserConnection(userId);
      if (!userConnectionId) {
        return false;
      }

      const roomKey = `${this.ROOM_CONNECTIONS_PREFIX}${roomId}`;
      const connectionExists = await this.client.hExists(roomKey, userConnectionId);
      return connectionExists;
    } catch (error) {
      logger.error('Failed to check if user is in room', {
        roomId,
        userId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getMultipleUserConnections(userIds: number[]): Promise<Map<number, string | null>> {
    try {
      const pipeline = this.client.multi();
      const userConnectionMap = new Map<number, string | null>();

      // Batch get all user connections
      for (const userId of userIds) {
        const userKey = `${this.USER_CONNECTION_PREFIX}${userId}`;
        pipeline.get(userKey);
      }

      const results = await pipeline.exec();
      
      if (results) {
        for (let i = 0; i < userIds.length; i++) {
          const userId = userIds[i];
          const result = results[i];
          // Handle Redis pipeline result format [error, value]
          const connectionId = result && Array.isArray(result) && result.length > 1 ? result[1] as string : null;
          userConnectionMap.set(userId, connectionId);
        }
      }

      return userConnectionMap;
    } catch (error) {
      logger.error('Failed to get multiple user connections', {
        userIds,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async getActiveUserConnections(userIds: number[]): Promise<Map<number, string>> {
    try {
      const allConnections = await this.getMultipleUserConnections(userIds);
      const activeConnections = new Map<number, string>();

      for (const [userId, connectionId] of allConnections.entries()) {
        if (connectionId) {
          activeConnections.set(userId, connectionId);
        }
      }

      return activeConnections;
    } catch (error) {
      logger.error('Failed to get active user connections', {
        userIds,
        error: (error as Error).message,
      });
      throw error;
    }
  }
}