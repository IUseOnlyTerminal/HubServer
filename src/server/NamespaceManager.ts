import { Server as SocketIOServer, Namespace } from 'socket.io';
import { logger } from '../utils/logger';

export interface NamespaceConfig {
  name: string;
  path: string;
  description: string;
  enabled: boolean;
}

export interface NamespaceManager {
  registerNamespace(config: NamespaceConfig): Namespace;
  getNamespace(name: string): Namespace | null;
  getAllNamespaces(): Map<string, Namespace>;
  enableNamespace(name: string): void;
  disableNamespace(name: string): void;
  isNamespaceEnabled(name: string): boolean;
}

export class SocketIONamespaceManager implements NamespaceManager {
  private io: SocketIOServer;
  private namespaces: Map<string, Namespace> = new Map();
  private namespaceConfigs: Map<string, NamespaceConfig> = new Map();

  constructor(io: SocketIOServer) {
    this.io = io;
    this.setupDefaultNamespaces();
  }

  private setupDefaultNamespaces(): void {
    // Define the default namespaces based on the existing SignalR hubs
    const defaultNamespaces: NamespaceConfig[] = [
      {
        name: 'streaming',
        path: '/streaming',
        description: 'Live streaming, chat, PK battles, and seat management',
        enabled: true,
      },
      {
        name: 'user',
        path: '/user',
        description: 'User presence and state management',
        enabled: true,
      },
      {
        name: 'car-racing',
        path: '/car-racing',
        description: 'Car racing game functionality',
        enabled: true,
      },
      {
        name: 'greedy',
        path: '/greedy',
        description: 'Greedy game functionality',
        enabled: true,
      },
      {
        name: 'lucky-number',
        path: '/lucky-number',
        description: 'Lucky number game functionality',
        enabled: true,
      },
      {
        name: 'teen-patti',
        path: '/teen-patti',
        description: 'Teen Patti game functionality',
        enabled: true,
      },
    ];

    // Register all default namespaces
    defaultNamespaces.forEach(config => {
      this.registerNamespace(config);
    });

    logger.info('Default namespaces registered', {
      count: defaultNamespaces.length,
      namespaces: defaultNamespaces.map(ns => ns.name),
    });
  }

  registerNamespace(config: NamespaceConfig): Namespace {
    if (this.namespaces.has(config.name)) {
      logger.warn('Namespace already exists, skipping registration', {
        namespace: config.name,
      });
      return this.namespaces.get(config.name)!;
    }

    // Create the namespace
    const namespace = this.io.of(config.path);
    
    // Store the namespace and its configuration
    this.namespaces.set(config.name, namespace);
    this.namespaceConfigs.set(config.name, config);

    // Add namespace-level logging
    namespace.use((socket, next) => {
      logger.debug('Socket connecting to namespace', {
        namespace: config.name,
        socketId: socket.id,
        remoteAddress: socket.handshake.address,
      });
      next();
    });

    namespace.on('connection', (socket) => {
      logger.info('Socket connected to namespace', {
        namespace: config.name,
        socketId: socket.id,
        remoteAddress: socket.handshake.address,
      });

      socket.on('disconnect', (reason) => {
        logger.info('Socket disconnected from namespace', {
          namespace: config.name,
          socketId: socket.id,
          reason,
        });
      });

      socket.on('error', (error) => {
        logger.error('Socket error in namespace', {
          namespace: config.name,
          socketId: socket.id,
          error: error.message,
        });
      });
    });

    logger.info('Namespace registered successfully', {
      name: config.name,
      path: config.path,
      description: config.description,
      enabled: config.enabled,
    });

    return namespace;
  }

  getNamespace(name: string): Namespace | null {
    const namespace = this.namespaces.get(name);
    
    if (!namespace) {
      logger.warn('Namespace not found', { namespace: name });
      return null;
    }

    const config = this.namespaceConfigs.get(name);
    if (config && !config.enabled) {
      logger.warn('Namespace is disabled', { namespace: name });
      return null;
    }

    return namespace;
  }

  getAllNamespaces(): Map<string, Namespace> {
    // Return only enabled namespaces
    const enabledNamespaces = new Map<string, Namespace>();
    
    for (const [name, namespace] of this.namespaces) {
      const config = this.namespaceConfigs.get(name);
      if (config && config.enabled) {
        enabledNamespaces.set(name, namespace);
      }
    }

    return enabledNamespaces;
  }

  enableNamespace(name: string): void {
    const config = this.namespaceConfigs.get(name);
    if (!config) {
      logger.error('Cannot enable namespace: configuration not found', {
        namespace: name,
      });
      return;
    }

    config.enabled = true;
    logger.info('Namespace enabled', { namespace: name });
  }

  disableNamespace(name: string): void {
    const config = this.namespaceConfigs.get(name);
    if (!config) {
      logger.error('Cannot disable namespace: configuration not found', {
        namespace: name,
      });
      return;
    }

    config.enabled = false;
    
    // Disconnect all sockets from the disabled namespace
    const namespace = this.namespaces.get(name);
    if (namespace) {
      namespace.disconnectSockets(true);
    }

    logger.info('Namespace disabled', { namespace: name });
  }

  isNamespaceEnabled(name: string): boolean {
    const config = this.namespaceConfigs.get(name);
    return config ? config.enabled : false;
  }

  getNamespaceConfig(name: string): NamespaceConfig | null {
    return this.namespaceConfigs.get(name) || null;
  }

  getNamespaceStats(): Array<{ name: string; path: string; enabled: boolean; connectionCount: number }> {
    const stats: Array<{ name: string; path: string; enabled: boolean; connectionCount: number }> = [];
    
    for (const [name, namespace] of this.namespaces) {
      const config = this.namespaceConfigs.get(name);
      if (config) {
        stats.push({
          name,
          path: config.path,
          enabled: config.enabled,
          connectionCount: namespace.sockets.size,
        });
      }
    }

    return stats;
  }
}