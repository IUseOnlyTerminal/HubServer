import { Socket, Namespace } from 'socket.io';
import { BaseNamespaceHandler, AuthenticationData, NamespaceHandlerConfig } from './BaseNamespaceHandler';
import { ConnectionManager, ConnectionModel } from '../redis/ConnectionManager';
import { logger } from '../utils/logger';

export interface StreamSubscriptionData {
  liveId: number;
  streamType: 'live' | 'audio-party' | 'video-party';
  hostUserId: number;
  isActive: boolean;
}

export interface ChatMessage {
  messageId: string;
  userId: number;
  userName: string;
  message: string;
  timestamp: Date;
  messageType: 'text' | 'emoji' | 'sticker';
  isHost: boolean;
  isAdmin: boolean;
}

export interface GiftEvent {
  giftId: string;
  senderId: number;
  senderName: string;
  receiverId: number;
  receiverName: string;
  giftType: string;
  giftValue: number;
  timestamp: Date;
  streamId: number;
}

export interface SeatRequest {
  userId: number;
  userName: string;
  requestedSeat: number;
  timestamp: Date;
}

export interface PKBattleData {
  battleId: string;
  hostAId: number;
  hostAName: string;
  hostBId: number;
  hostBName: string;
  streamAId: number;
  streamBId: number;
  battleStatus: 'pending' | 'active' | 'ended' | 'cancelled';
  startTime: Date;
  endTime?: Date;
  duration: number; // in seconds
  scoreA: number;
  scoreB: number;
  winnerId?: number;
  winnerName?: string;
}

export interface HostTask {
  taskId: string;
  hostId: number;
  taskType: 'daily' | 'weekly' | 'special' | 'achievement';
  title: string;
  description: string;
  requirements: {
    type: 'streaming_time' | 'viewer_count' | 'gift_received' | 'interaction_count';
    target: number;
    current: number;
  };
  reward: {
    type: 'coins' | 'diamonds' | 'badge' | 'level_points';
    amount: number;
    description: string;
  };
  status: 'available' | 'in_progress' | 'completed' | 'claimed' | 'expired';
  startTime: Date;
  endTime: Date;
  completedTime?: Date;
  claimedTime?: Date;
}

export interface HostTaskEvent {
  eventType: 'task-assigned' | 'task-progress' | 'task-completed' | 'task-claimed' | 'task-expired';
  taskId: string;
  hostId: number;
  timestamp: Date;
  data: any;
}

export interface SeatAllocation {
  seatNumber: number;
  userId: number | null;
  userName: string | null;
  isOccupied: boolean;
  videoStatus: boolean;
  isMuted: boolean;
}

export class StreamingNamespaceHandler extends BaseNamespaceHandler {
  private activeStreams: Map<number, StreamSubscriptionData> = new Map();
  private seatAllocations: Map<number, Map<number, SeatAllocation>> = new Map(); // streamId -> seat -> allocation
  private activePKBattles: Map<string, PKBattleData> = new Map(); // battleId -> battle data
  private hostTasks: Map<number, Map<string, HostTask>> = new Map(); // hostId -> taskId -> task data

  constructor(namespace: Namespace, connectionManager: ConnectionManager) {
    const config: NamespaceHandlerConfig = {
      namespace: '/streaming',
      requiresAuth: true,
      rateLimiting: {
        maxConnections: 10,
        windowMs: 60000, // 1 minute
        maxEvents: 100,
      },
    };

    super(namespace, connectionManager, config);
    logger.info('StreamingNamespaceHandler initialized');
  }

  protected async authenticateSocket(socket: Socket): Promise<AuthenticationData | null> {
    try {
      // Extract authentication data from handshake
      const token = socket.handshake.auth?.token || socket.handshake.query?.token;
      const userId = socket.handshake.auth?.userId || socket.handshake.query?.userId;
      const isHost = socket.handshake.auth?.isHost === 'true' || socket.handshake.query?.isHost === 'true';
      const isAdmin = socket.handshake.auth?.isAdmin === 'true' || socket.handshake.query?.isAdmin === 'true';

      if (!token || !userId) {
        logger.warn('Missing authentication data', {
          socketId: socket.id,
          hasToken: !!token,
          hasUserId: !!userId,
        });
        return null;
      }

      const parsedUserId = parseInt(userId as string, 10);
      if (isNaN(parsedUserId)) {
        logger.warn('Invalid user ID', {
          socketId: socket.id,
          userId,
        });
        return null;
      }

      // TODO: Implement actual token validation with your authentication service
      // For now, we'll accept any token and userId combination
      const authData: AuthenticationData = {
        userId: parsedUserId,
        token: token as string,
        isHost: isHost || false,
        isAdmin: isAdmin || false,
      };

      logger.debug('Socket authenticated for streaming', {
        socketId: socket.id,
        userId: authData.userId,
        isHost: authData.isHost,
        isAdmin: authData.isAdmin,
      });

      return authData;
    } catch (error) {
      logger.error('Authentication error in streaming namespace', {
        socketId: socket.id,
        error: (error as Error).message,
      });
      return null;
    }
  }

  protected onConnection(socket: Socket): void {
    const authData = this.getAuthData(socket);
    if (!authData || !authData.userId) {
      logger.error('Connection without valid authentication data', { socketId: socket.id });
      socket.disconnect(true);
      return;
    }

    logger.info('User connected to streaming namespace', {
      socketId: socket.id,
      userId: authData.userId,
      isHost: authData.isHost,
      isAdmin: authData.isAdmin,
    });

    // Send current active streams to the newly connected user
    this.sendActiveStreamsToSocket(socket);
  }

  protected onDisconnection(socket: Socket, reason: string): void {
    const authData = this.getAuthData(socket);
    if (!authData || !authData.userId) {
      return;
    }

    logger.info('User disconnected from streaming namespace', {
      socketId: socket.id,
      userId: authData.userId,
      reason,
    });

    // Clean up user's connections and subscriptions
    this.cleanupUserSubscriptions(socket);
  }

  protected setupCustomEventHandlers(socket: Socket): void {
    socket.on('GetMessageUpdateEvent', (data) => this.handleGetMessageUpdateEvent(socket, data));

    logger.debug('Custom event handlers setup for streaming namespace', {
      socketId: socket.id,
    });
  }

  // Helper method to get validated auth data with userId
  private getValidatedAuthData(socket: Socket): { userId: number; isHost: boolean; isAdmin: boolean; token: string } | null {
    const authData = this.getAuthData(socket);
    if (!authData || !authData.userId || !authData.token) {
      return null;
    }
    
    return {
      userId: authData.userId,
      isHost: authData.isHost || false,
      isAdmin: authData.isAdmin || false,
      token: authData.token,
    };
  }

  // Helper methods
  private async sendActiveStreamsToSocket(socket: Socket): Promise<void> {
    try {
      const activeStreamsList = Array.from(this.activeStreams.values());
      this.emitToSocket(socket, 'active-streams', { streams: activeStreamsList });
    } catch (error) {
      logger.error('Failed to send active streams', {
        socketId: socket.id,
        error: (error as Error).message,
      });
    }
  }

  private async cleanupUserSubscriptions(socket: Socket): Promise<void> {
    try {
      // Clean up all Redis connections for this socket
      await this.connectionManager.cleanupUserConnections(socket.id);
      
      // Remove from any seat allocations
      const authData = this.getAuthData(socket);
      if (authData) {
        for (const [streamId, seats] of this.seatAllocations.entries()) {
          for (const [seatNumber, allocation] of seats.entries()) {
            if (allocation.userId === authData.userId) {
              allocation.userId = null;
              allocation.userName = null;
              allocation.isOccupied = false;
              allocation.videoStatus = false;
              allocation.isMuted = false;
              
              // Notify room about seat being freed
              const roomId = `stream:${streamId}`;
              this.emitToRoom(roomId, 'seat-freed', {
                streamId,
                seatNumber,
                userId: authData.userId,
                timestamp: new Date(),
              });
            }
          }
        }
      }
    } catch (error) {
      logger.error('Failed to cleanup user subscriptions', {
        socketId: socket.id,
        error: (error as Error).message,
      });
    }
  }
  // Handle GetMessageUpdateEvent from backend service (matches .NET GetMessageUpdateEvent)
  // This matches StreamingHubRedis.cs GetMessageUpdateEvent method behavior
  private async handleGetMessageUpdateEvent(socket: Socket, model: any): Promise<void> {
    try {
      logger.info('GetMessageUpdateEvent received', {
        socketId: socket.id,
        liveId: model.LiveId,
        messageType: model.MessageType,
      });

      const { LiveId, MessageType } = model;

      // Validate required fields
      if (!LiveId || typeof LiveId !== 'number') {
        logger.warn('GetMessageUpdateEvent: Invalid LiveId', { socketId: socket.id, model });
        return;
      }

      // Skip if MessageType is Join (matching .NET logic: model.MessageType != (byte)MessageType.Join)
      // In .NET enum: Comment=0, Follow=1, Gift=2, System=3, CommentMute=4, Join=5, Host=6, Leave=7...
      // So Join = 5 in .NET enum
      const JOIN_MESSAGE_TYPE = 5; // Join message type value (matches .NET MessageType.Join)
      const GIFT_MESSAGE_TYPE = 2; // Gift message type value (matches .NET MessageType.Gift)
      if (MessageType === JOIN_MESSAGE_TYPE) {
        logger.debug('GetMessageUpdateEvent: Skipping Join message type', {
          socketId: socket.id,
          liveId: LiveId,
        });
        return;
      }

      // Get all connections for this LiveId (matching TryGetValueAsync behavior)
      const roomId = `stream:${LiveId}`;
      const connections = await this.connectionManager.getConnections(roomId);

      if (connections.length === 0) {
        logger.debug('GetMessageUpdateEvent: No connections found for LiveId', {
          socketId: socket.id,
          liveId: LiveId,
        });
        return;
      }

      // Calculate ViewersCount (matching .NET logic)
      // Since we skip Join messages above, ViewersCount = connections.Count - 1 for all processed messages
      // (This matches the actual behavior of .NET code, even though .NET has a redundant Join check inside)
      model.ViewersCount = connections.length - 1;

      // Broadcast CommentsRecieved event to all clients in the room (note: typo matches .NET)
      // Matching: Clients.Clients(connections.Select(x => x.ConnectionId).ToArray()).SendAsync("CommentsRecieved", model)
      this.emitToRoom(roomId, 'CommentsRecieved', model);

      logger.info('GetMessageUpdateEvent: CommentsRecieved broadcasted', {
        socketId: socket.id,
        liveId: LiveId,
        messageType: MessageType,
        viewersCount: model.ViewersCount,
        connectionCount: connections.length,
      });

      // Note: .NET Redis version calls NotifySeatPositions if MessageType is Gift
      // This would notify seat positions after a gift is received
      // NotifySeatPositions is not implemented in the Node.js version yet
      if (MessageType === GIFT_MESSAGE_TYPE) {
        logger.debug('GetMessageUpdateEvent: Gift message type - NotifySeatPositions would be called here', {
          socketId: socket.id,
          liveId: LiveId,
        });
      }

    } catch (error) {
      logger.error('GetMessageUpdateEvent error', {
        socketId: socket.id,
        error: (error as Error).message,
        stack: (error as Error).stack,
        model,
      });
    }
  }

}