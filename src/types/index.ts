export interface ServerConfig {
  port: number;
  nodeEnv: string;
  redis: {
    host: string;
    port: number;
    password?: string;
    db: number;
    cluster?: {
      enabled: boolean;
      nodes?: Array<{ host: string; port: number }>;
    };
    pool?: {
      min: number;
      max: number;
    };
    retryDelayOnFailover: number;
    maxRetriesPerRequest: number;
  };
  cors: {
    origin: string;
  };
  logging: {
    level: string;
  };
}

export interface SocketMiddleware {
  (socket: any, next: (err?: Error) => void): void;
}

export interface Logger {
  info(message: string, meta?: any): void;
  error(message: string, meta?: any): void;
  warn(message: string, meta?: any): void;
  debug(message: string, meta?: any): void;
}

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