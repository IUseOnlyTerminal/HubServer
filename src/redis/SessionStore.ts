import { RedisClientType, RedisClusterType } from 'redis';
import { logger } from '../utils/logger';

export interface SessionData {
  userId?: number;
  isAuthenticated: boolean;
  userRole?: 'user' | 'host' | 'admin';
  connectionTime: Date;
  lastActivity: Date;
  metadata?: Record<string, any>;
}

export interface SessionStore {
  saveSession(sessionId: string, sessionData: SessionData): Promise<void>;
  findSession(sessionId: string): Promise<SessionData | null>;
  findAllSessions(): Promise<Map<string, SessionData>>;
  deleteSession(sessionId: string): Promise<void>;
  findSessionsByUserId(userId: number): Promise<Map<string, SessionData>>;
  updateSessionActivity(sessionId: string): Promise<void>;
  cleanupExpiredSessions(): Promise<number>;
}

export class RedisSessionStore implements SessionStore {
  private client: RedisClientType | RedisClusterType;
  private readonly SESSION_PREFIX = 'session:';
  private readonly USER_SESSIONS_PREFIX = 'user:sessions:';
  private readonly SESSION_EXPIRY = 86400; // 24 hours in seconds
  private readonly ACTIVITY_UPDATE_INTERVAL = 300; // 5 minutes in seconds

  constructor(client: RedisClientType | RedisClusterType) {
    this.client = client;
  }

  async saveSession(sessionId: string, sessionData: SessionData): Promise<void> {
    try {
      const sessionKey = `${this.SESSION_PREFIX}${sessionId}`;
      const serializedData = JSON.stringify({
        ...sessionData,
        connectionTime: sessionData.connectionTime.toISOString(),
        lastActivity: sessionData.lastActivity.toISOString(),
      });

      const pipeline = this.client.multi();
      
      // Store session data with expiration
      pipeline.setEx(sessionKey, this.SESSION_EXPIRY, serializedData);

      // If user is authenticated, maintain user-to-sessions mapping
      if (sessionData.isAuthenticated && sessionData.userId) {
        const userSessionsKey = `${this.USER_SESSIONS_PREFIX}${sessionData.userId}`;
        pipeline.sAdd(userSessionsKey, sessionId);
        pipeline.expire(userSessionsKey, this.SESSION_EXPIRY);
      }

      await pipeline.exec();

      logger.debug('Session saved', {
        sessionId,
        userId: sessionData.userId,
        isAuthenticated: sessionData.isAuthenticated,
      });
    } catch (error) {
      logger.error('Failed to save session', {
        sessionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async findSession(sessionId: string): Promise<SessionData | null> {
    try {
      const sessionKey = `${this.SESSION_PREFIX}${sessionId}`;
      const sessionData = await this.client.get(sessionKey);

      if (!sessionData) {
        return null;
      }

      const parsed = JSON.parse(sessionData);
      return {
        ...parsed,
        connectionTime: new Date(parsed.connectionTime),
        lastActivity: new Date(parsed.lastActivity),
      };
    } catch (error) {
      logger.error('Failed to find session', {
        sessionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async findAllSessions(): Promise<Map<string, SessionData>> {
    try {
      const pattern = `${this.SESSION_PREFIX}*`;
      const keys = await this.scanKeys(pattern);
      const sessions = new Map<string, SessionData>();

      if (keys.length === 0) {
        return sessions;
      }

      // Get all session data in batch
      const sessionDataArray = await this.client.mGet(keys);

      for (let i = 0; i < keys.length; i++) {
        const key = keys[i];
        const data = sessionDataArray[i];
        
        if (data) {
          try {
            const sessionId = key.replace(this.SESSION_PREFIX, '');
            const parsed = JSON.parse(data);
            sessions.set(sessionId, {
              ...parsed,
              connectionTime: new Date(parsed.connectionTime),
              lastActivity: new Date(parsed.lastActivity),
            });
          } catch (parseError) {
            logger.warn('Failed to parse session data', {
              key,
              error: (parseError as Error).message,
            });
          }
        }
      }

      return sessions;
    } catch (error) {
      logger.error('Failed to find all sessions', {
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async deleteSession(sessionId: string): Promise<void> {
    try {
      const sessionKey = `${this.SESSION_PREFIX}${sessionId}`;
      
      // Get session data to find userId for cleanup
      const sessionData = await this.findSession(sessionId);
      
      const pipeline = this.client.multi();
      
      // Delete session
      pipeline.del(sessionKey);

      // Remove from user sessions if authenticated
      if (sessionData?.isAuthenticated && sessionData.userId) {
        const userSessionsKey = `${this.USER_SESSIONS_PREFIX}${sessionData.userId}`;
        pipeline.sRem(userSessionsKey, sessionId);
      }

      await pipeline.exec();

      logger.debug('Session deleted', {
        sessionId,
        userId: sessionData?.userId,
      });
    } catch (error) {
      logger.error('Failed to delete session', {
        sessionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async findSessionsByUserId(userId: number): Promise<Map<string, SessionData>> {
    try {
      const userSessionsKey = `${this.USER_SESSIONS_PREFIX}${userId}`;
      const sessionIds = await this.client.sMembers(userSessionsKey);
      const sessions = new Map<string, SessionData>();

      if (sessionIds.length === 0) {
        return sessions;
      }

      // Get all session data for this user
      const sessionKeys = sessionIds.map(id => `${this.SESSION_PREFIX}${id}`);
      const sessionDataArray = await this.client.mGet(sessionKeys);

      for (let i = 0; i < sessionIds.length; i++) {
        const sessionId = sessionIds[i];
        const data = sessionDataArray[i];
        
        if (data) {
          try {
            const parsed = JSON.parse(data);
            sessions.set(sessionId, {
              ...parsed,
              connectionTime: new Date(parsed.connectionTime),
              lastActivity: new Date(parsed.lastActivity),
            });
          } catch (parseError) {
            logger.warn('Failed to parse user session data', {
              userId,
              sessionId,
              error: (parseError as Error).message,
            });
          }
        } else {
          // Session key doesn't exist, remove from user sessions set
          await this.client.sRem(userSessionsKey, sessionId);
        }
      }

      return sessions;
    } catch (error) {
      logger.error('Failed to find sessions by user ID', {
        userId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async updateSessionActivity(sessionId: string): Promise<void> {
    try {
      const session = await this.findSession(sessionId);
      
      if (!session) {
        logger.warn('Attempted to update activity for non-existent session', { sessionId });
        return;
      }

      // Only update if enough time has passed to avoid excessive Redis writes
      const now = new Date();
      const timeSinceLastUpdate = now.getTime() - session.lastActivity.getTime();
      
      if (timeSinceLastUpdate < this.ACTIVITY_UPDATE_INTERVAL * 1000) {
        return; // Skip update if less than 5 minutes since last update
      }

      session.lastActivity = now;
      await this.saveSession(sessionId, session);

      logger.debug('Session activity updated', { sessionId });
    } catch (error) {
      logger.error('Failed to update session activity', {
        sessionId,
        error: (error as Error).message,
      });
      throw error;
    }
  }

  async cleanupExpiredSessions(): Promise<number> {
    try {
      const pattern = `${this.SESSION_PREFIX}*`;
      const keys = await this.scanKeys(pattern);
      let cleanedCount = 0;

      if (keys.length === 0) {
        return cleanedCount;
      }

      const now = new Date();
      const expirationThreshold = new Date(now.getTime() - (this.SESSION_EXPIRY * 1000));

      // Process sessions in batches to avoid memory issues
      const batchSize = 100;
      for (let i = 0; i < keys.length; i += batchSize) {
        const batch = keys.slice(i, i + batchSize);
        const sessionDataArray = await this.client.mGet(batch);

        const expiredSessions: string[] = [];
        
        for (let j = 0; j < batch.length; j++) {
          const key = batch[j];
          const data = sessionDataArray[j];
          
          if (data) {
            try {
              const parsed = JSON.parse(data);
              const lastActivity = new Date(parsed.lastActivity);
              
              if (lastActivity < expirationThreshold) {
                const sessionId = key.replace(this.SESSION_PREFIX, '');
                expiredSessions.push(sessionId);
              }
            } catch (parseError) {
              // If we can't parse the session, consider it expired
              const sessionId = key.replace(this.SESSION_PREFIX, '');
              expiredSessions.push(sessionId);
            }
          }
        }

        // Delete expired sessions
        for (const sessionId of expiredSessions) {
          await this.deleteSession(sessionId);
          cleanedCount++;
        }
      }

      if (cleanedCount > 0) {
        logger.info('Cleaned up expired sessions', { count: cleanedCount });
      }

      return cleanedCount;
    } catch (error) {
      logger.error('Failed to cleanup expired sessions', {
        error: (error as Error).message,
      });
      throw error;
    }
  }

  private async scanKeys(pattern: string): Promise<string[]> {
    const keys: string[] = [];
    let cursor = 0;

    do {
      const result = await this.client.scan(cursor, {
        MATCH: pattern,
        COUNT: 100,
      });
      
      cursor = result.cursor;
      keys.push(...result.keys);
    } while (cursor !== 0);

    return keys;
  }

  async getSessionStats(): Promise<{
    totalSessions: number;
    authenticatedSessions: number;
    hostSessions: number;
    adminSessions: number;
  }> {
    try {
      const sessions = await this.findAllSessions();
      
      let authenticatedSessions = 0;
      let hostSessions = 0;
      let adminSessions = 0;

      for (const [, sessionData] of sessions) {
        if (sessionData.isAuthenticated) {
          authenticatedSessions++;
          
          if (sessionData.userRole === 'host') {
            hostSessions++;
          } else if (sessionData.userRole === 'admin') {
            adminSessions++;
          }
        }
      }

      return {
        totalSessions: sessions.size,
        authenticatedSessions,
        hostSessions,
        adminSessions,
      };
    } catch (error) {
      logger.error('Failed to get session stats', {
        error: (error as Error).message,
      });
      throw error;
    }
  }
}