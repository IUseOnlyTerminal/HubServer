# Complete Code Flow Documentation

This document provides a comprehensive explanation of the entire codebase flow from the initial entry point to event handling and data management.

## Table of Contents

1. [Entry Point](#entry-point)
2. [Server Initialization Flow](#server-initialization-flow)
3. [Redis Connection Flow](#redis-connection-flow)
4. [Namespace Setup Flow](#namespace-setup-flow)
5. [Client Connection Flow](#client-connection-flow)
6. [Event Handling Flow](#event-handling-flow)
7. [Data Flow Architecture](#data-flow-architecture)
8. [Component Interactions](#component-interactions)

---

## Entry Point

**File:** `src/server.ts`

### Flow Diagram

```
┌─────────────────────────────────────────┐
│  Node.js Process Starts                 │
│  Executes: node dist/server.js          │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  main() function called                │
│  - Loads serverConfig from config      │
│  - Initializes logger                  │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Creates SocketIOServerImpl instance   │
│  - Passes serverConfig                  │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Calls server.start(port)              │
│  - Connects to Redis                   │
│  - Starts HTTP server                   │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Server Ready                           │
│  - Accepting connections                │
└─────────────────────────────────────────┘
```

### Code Execution

```typescript
// Step 1: Entry point
async function main() {
  // Step 2: Log startup information
  logger.info('Starting Socket.io Migration Server', {
    nodeEnv: serverConfig.nodeEnv,
    port: serverConfig.port,
  });

  // Step 3: Create server instance
  const server = new SocketIOServerImpl(serverConfig);
  
  // Step 4: Start the server
  await server.start(serverConfig.port);

  // Step 5: Server is ready
  logger.info('Server is ready to accept connections');
}
```

**Key Points:**
- Configuration is loaded from `src/config/index.ts` via environment variables
- Logger is initialized with default settings
- Error handling catches any startup failures and exits the process

---

## Server Initialization Flow

**File:** `src/server/SocketServer.ts`

### Constructor Flow

```
┌─────────────────────────────────────────┐
│  new SocketIOServerImpl(config)        │
└──────────────┬──────────────────────────┘
               │
               ├─► Creates Express app
               ├─► Creates HTTP server
               ├─► Creates RedisClient instance
               │
               ▼
┌─────────────────────────────────────────┐
│  setupExpress()                         │
│  - Configures CORS                     │
│  - Sets up /health endpoint             │
│  - Sets up / endpoint                   │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  setupSocketIO()                        │
│  - Creates Socket.io server             │
│  - Initializes NamespaceManager         │
│  - Sets up global middleware            │
│  - Sets up connection logging            │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  setupGracefulShutdown()                │
│  - Handles SIGTERM                      │
│  - Handles SIGINT                       │
│  - Handles uncaught exceptions          │
│  - Handles unhandled rejections         │
└─────────────────────────────────────────┘
```

### Detailed Steps

#### 1. Constructor Execution

```typescript
constructor(config: ServerConfig) {
  this.config = config;
  this.app = express();                    // Create Express application
  this.httpServer = createServer(this.app); // Create HTTP server
  this.redisClient = new RedisClient(config.redis); // Initialize Redis client
  
  this.setupExpress();      // Configure Express routes
  this.setupSocketIO();     // Configure Socket.io
  this.setupGracefulShutdown(); // Setup shutdown handlers
}
```

#### 2. Express Setup (`setupExpress()`)

**Purpose:** Configure HTTP endpoints and middleware

**Steps:**
1. **CORS Configuration**
   ```typescript
   this.app.use(cors({
     origin: this.config.cors.origin,
     credentials: true,
   }));
   ```

2. **Health Check Endpoint** (`GET /health`)
   - Checks Redis connectivity
   - Returns server status, uptime, and Redis connection status
   - Used for monitoring and load balancer health checks

3. **Info Endpoint** (`GET /`)
   - Returns basic server information
   - Name, version, and status

#### 3. Socket.io Setup (`setupSocketIO()`)

**Purpose:** Initialize Socket.io server and namespace management

**Steps:**
1. **Create Socket.io Server**
   ```typescript
   this.io = new SocketIOServer(this.httpServer, {
     cors: { origin: this.config.cors.origin, ... },
     transports: ['websocket', 'polling'],
   });
   ```

2. **Initialize Namespace Manager**
   ```typescript
   this.namespaceManager = new SocketIONamespaceManager(this.io);
   ```
   - This automatically registers all default namespaces

3. **Global Middleware**
   - Logs all connection attempts
   - Applied to all namespaces

4. **Global Connection Handlers**
   - Logs connections/disconnections
   - Handles errors

#### 4. Graceful Shutdown Setup

**Purpose:** Ensure clean shutdown on termination signals

**Handlers:**
- `SIGTERM` - Termination signal (from process manager)
- `SIGINT` - Interrupt signal (Ctrl+C)
- `uncaughtException` - Unhandled exceptions
- `unhandledRejection` - Unhandled promise rejections

---

## Redis Connection Flow

**File:** `src/redis/client.ts`

### Connection Initialization

```
┌─────────────────────────────────────────┐
│  new RedisClient(config)                │
└──────────────┬──────────────────────────┘
               │
               ├─► Check if cluster mode enabled
               │
               ├─► YES: Create Redis Cluster
               │   - Uses cluster.nodes config
               │   - Configures replica usage
               │
               ├─► NO: Create single Redis client
               │   - Uses host:port config
               │
               ▼
┌─────────────────────────────────────────┐
│  setupEventHandlers()                   │
│  - error handler                        │
│  - connect handler                      │
│  - ready handler                        │
│  - reconnecting handler                 │
│  - (cluster) node-error handler        │
│  - (cluster) failover handler          │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  initializeConnectionPool()             │
│  - Creates pool of Redis clients        │
│  - Pool size: config.pool.max (default: 10)
│  - Each client has same config          │
└─────────────────────────────────────────┘
```

### Connection Process

#### 1. Redis Client Creation

**Single Instance Mode:**
```typescript
this.client = createClient({
  socket: { host, port, reconnectStrategy },
  password: config.password,
  database: config.db,
});
```

**Cluster Mode:**
```typescript
this.client = createCluster({
  rootNodes: config.cluster.nodes.map(...),
  defaults: { password, socket: { reconnectStrategy } },
  useReplicas: true,
});
```

#### 2. Connection Pool Initialization

**Purpose:** Create multiple Redis connections for concurrent operations

**Process:**
1. Determine pool size from config (default: 10)
2. Create N Redis clients (same config as main client)
3. Store in `connectionPool` array
4. Each pool client has its own event handlers

#### 3. Connection Establishment (`connect()`)

**Flow:**
```
┌─────────────────────────────────────────┐
│  server.start() called                  │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  redisClient.connect()                  │
│  - Connects main client                 │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Connect all pool clients               │
│  - Parallel connection attempts          │
│  - Uses Promise.allSettled()            │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Connection Established                  │
│  - Main client: connected               │
│  - Pool clients: connected (or failed)  │
└─────────────────────────────────────────┘
```

**Reconnection Strategy:**
- Exponential backoff with jitter
- Formula: `min(delay * 2^retries, 30000) + random(0-1000)`
- Maximum delay: 30 seconds

---

## Namespace Setup Flow

**File:** `src/server/NamespaceManager.ts`

### Namespace Registration Process

```
┌─────────────────────────────────────────┐
│  new SocketIONamespaceManager(io)       │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  setupDefaultNamespaces()                │
│  - Defines 6 default namespaces          │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  For each namespace config:              │
│  ┌──────────────────────────────────┐  │
│  │ registerNamespace(config)          │  │
│  │ 1. Create namespace: io.of(path)  │  │
│  │ 2. Store in namespaces Map        │  │
│  │ 3. Store config in configs Map    │  │
│  │ 4. Add namespace middleware        │  │
│  │ 5. Add connection handlers        │  │
│  └──────────────────────────────────┘  │
└─────────────────────────────────────────┘
```

### Default Namespaces

1. **`/streaming`** - Live streaming, chat, PK battles, seat management
2. **`/user`** - User presence and state management
3. **`/car-racing`** - Car racing game
4. **`/greedy`** - Greedy game
5. **`/lucky-number`** - Lucky number game
6. **`/teen-patti`** - Teen Patti game

### Namespace Registration Details

**Step 1: Create Namespace**
```typescript
const namespace = this.io.of(config.path);
```
- Creates a new Socket.io namespace at the specified path
- Namespaces are isolated communication channels

**Step 2: Store References**
```typescript
this.namespaces.set(config.name, namespace);
this.namespaceConfigs.set(config.name, config);
```

**Step 3: Add Namespace Middleware**
```typescript
namespace.use((socket, next) => {
  logger.debug('Socket connecting to namespace', {...});
  next();
});
```

**Step 4: Add Connection Handlers**
- Logs connections to the namespace
- Logs disconnections
- Handles errors

**Note:** At this point, namespaces are created but **no handlers are attached yet**. Handlers would be attached by namespace handler classes (e.g., `StreamingNamespaceHandler`).

---

## Client Connection Flow

### Complete Connection Journey

```
┌─────────────────────────────────────────┐
│  Client initiates WebSocket connection  │
│  ws://server:port/streaming             │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Socket.io Handshake                    │
│  - Transport negotiation                │
│  - CORS validation                      │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Global Middleware (SocketServer)       │
│  - Logs connection attempt              │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Namespace Middleware (NamespaceManager)│
│  - Logs namespace connection            │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Namespace Handler Middleware           │
│  (BaseNamespaceHandler)                 │
│  ┌──────────────────────────────────┐  │
│  │ 1. Authentication Middleware     │  │
│  │    - Extracts token/userId        │  │
│  │    - Validates (if required)      │  │
│  │    - Stores in socket.data.auth   │  │
│  └──────────────────────────────────┘  │
│  ┌──────────────────────────────────┐  │
│  │ 2. Rate Limiting Middleware       │  │
│  │    - Checks connection limits     │  │
│  │    - Checks event rate limits     │  │
│  └──────────────────────────────────┘  │
│  ┌──────────────────────────────────┐  │
│  │ 3. Custom Middleware             │  │
│  │    (from subclass)               │  │
│  └──────────────────────────────────┘  │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Connection Established                  │
│  - socket.id assigned                   │
│  - socket.data.auth populated           │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  onConnection() called                  │
│  (BaseNamespaceHandler)                 │
│  - Tracks connection count              │
│  - Calls subclass onConnection()        │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  setupCustomEventHandlers()              │
│  (Subclass, e.g., StreamingNamespace)  │
│  - Registers event listeners            │
│  - subscribe-comments                   │
│  - get-message-update-event             │
│  - stream-gift-received                 │
│  - etc.                                 │
└─────────────────────────────────────────┘
```

### Authentication Flow (Streaming Namespace)

**File:** `src/server/StreamingNamespaceHandler.ts`

```
┌─────────────────────────────────────────┐
│  authenticateSocket(socket)             │
└──────────────┬──────────────────────────┘
               │
               ├─► Extract from handshake:
               │   - token (auth.token or query.token)
               │   - userId (auth.userId or query.userId)
               │   - isHost (auth.isHost or query.isHost)
               │   - isAdmin (auth.isAdmin or query.isAdmin)
               │
               ▼
┌─────────────────────────────────────────┐
│  Validate Required Fields               │
│  - token must exist                    │
│  - userId must exist and be numeric    │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  TODO: Token Validation                │
│  (Currently accepts any token)          │
│  Should validate with auth service     │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Create AuthenticationData              │
│  - userId: number                       │
│  - token: string                        │
│  - isHost: boolean                      │
│  - isAdmin: boolean                     │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Store in socket.data.auth              │
│  - Available throughout socket lifetime │
└─────────────────────────────────────────┘
```

---

## Event Handling Flow

### Example: Chat Message Flow

**Event:** `get-message-update-event`

```
┌─────────────────────────────────────────┐
│  Client emits: get-message-update-event│
│  { liveId, message, userName, ... }     │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  handleChatMessage(socket, data)       │
│  (StreamingNamespaceHandler)           │
└──────────────┬──────────────────────────┘
               │
               ├─► Validate authentication
               │   - Check socket.data.auth
               │   - Extract userId, isHost, isAdmin
               │
               ▼
┌─────────────────────────────────────────┐
│  Validate Input Data                    │
│  - liveId (number, required)           │
│  - message (string, required)          │
│  - userName (string, required)         │
│  - messageType (text/emoji/sticker)    │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  validateAndSanitizeMessage()          │
│  - Check length (max 500 chars)        │
│  - Validate message type               │
│  - Sanitize HTML tags                  │
│  - Validate emoji/sticker format       │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Check User in Room                     │
│  - Query Redis: isUserInRoom()          │
│  - Verify user subscribed to stream     │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Check User Muted Status                │
│  - Get connection from Redis            │
│  - Check isMuted flag                  │
│  - Admins can bypass mute               │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Create ChatMessage Object              │
│  - messageId (generated)               │
│  - userId, userName                    │
│  - message (sanitized)                 │
│  - timestamp                           │
│  - messageType                         │
│  - isHost, isAdmin                     │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Format Message for Broadcast           │
│  - Add formattedTimestamp              │
│  - Add userRole                        │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Broadcast to Room                      │
│  emitToRoom(roomId, 'message-received')│
│  - Gets all sockets in room            │
│  - Emits to all except sender          │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Send Confirmation to Sender            │
│  emitToSocket(socket, 'message-sent')   │
│  - Confirms delivery                   │
└─────────────────────────────────────────┘
```

### Example: Stream Subscription Flow

**Event:** `subscribe-comments`

```
┌─────────────────────────────────────────┐
│  Client emits: subscribe-comments       │
│  { liveId, streamType }                 │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  handleSubscribeToStream()              │
└──────────────┬──────────────────────────┘
               │
               ├─► Validate auth & input
               │
               ▼
┌─────────────────────────────────────────┐
│  Create ConnectionModel                 │
│  - connectionId: socket.id              │
│  - userId, isHost, isAdmin             │
│  - isMuted, isBusy, videoStatus, hold  │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Add to Redis                           │
│  connectionManager.addConnection()      │
│  ┌──────────────────────────────────┐  │
│  │ 1. Store in room:connections:    │  │
│  │ 2. Map user:connection:userId    │  │
│  │ 3. Track connection:rooms:        │  │
│  │ 4. Set 24h expiration            │  │
│  └──────────────────────────────────┘  │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Join Socket.io Room                    │
│  socket.join(`stream:${liveId}`)       │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Track Active Stream                    │
│  activeStreams.set(liveId, {...})      │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Get Current Stream Data                │
│  - Connections from Redis               │
│  - Stream info from memory              │
│  - Seat allocations                     │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Send Stream Data to Client              │
│  emitToSocket(socket, 'stream-data')    │
└──────────────┬──────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────┐
│  Notify Room of New User                │
│  emitToRoom(roomId, 'user-joined-stream')│
└─────────────────────────────────────────┘
```

---

## Data Flow Architecture

### Redis Data Structure

```
Redis Keys Structure:
├── room:connections:{roomId}
│   └── Hash: { connectionId -> ConnectionModel JSON }
│
├── user:connection:{userId}
│   └── String: connectionId
│
├── connection:state:{connectionId}
│   └── String: state JSON (24h TTL)
│
└── connection:rooms:{connectionId}
    └── Set: [roomId1, roomId2, ...] (24h TTL)
```

### Connection Model Structure

```typescript
interface ConnectionModel {
  connectionId: string;      // Socket.io socket.id
  userId: number;            // User identifier
  isHost: boolean;          // Host status
  isAdmin: boolean;         // Admin status
  seat?: number;            // Seat number (for audio/video parties)
  seatRequested?: number;   // Requested seat
  isMuted: boolean;         // Mute status
  isBusy: boolean;          // Busy status
  videoStatus: boolean;      // Video enabled
  hold: boolean;            // On hold
  hostTasksAccepted?: boolean;
  hostRewardWon?: number;
  hostTaskCompletionTime?: Date;
}
```

### Data Flow Diagram

```
┌──────────────┐
│   Client     │
│  (Browser)   │
└──────┬───────┘
       │ WebSocket
       │
       ▼
┌─────────────────────────────────────┐
│     Socket.io Server                │
│  ┌───────────────────────────────┐ │
│  │  Namespace Handler             │ │
│  │  - Validates input             │ │
│  │  - Processes business logic    │ │
│  └───────────┬───────────────────┘ │
└──────────────┼──────────────────────┘
               │
               ├─► Read/Write
               │
       ┌───────▼───────┐
       │     Redis     │
       │  - Connections │
       │  - State       │
       │  - Rooms       │
       └───────────────┘
               │
               ├─► (Future) Database
               │   - User data
               │   - Transactions
               │   - Statistics
```

---

## Component Interactions

### Class Hierarchy

```
SocketIOServerImpl
├── Express Application
├── HTTP Server
├── Socket.io Server
├── RedisClient
│   ├── Main Client
│   └── Connection Pool (N clients)
└── NamespaceManager
    └── Namespaces Map
        └── Namespace (Socket.io)
            └── BaseNamespaceHandler
                ├── ConnectionManager (Redis)
                └── StreamingNamespaceHandler
                    ├── Active Streams (Memory)
                    ├── Seat Allocations (Memory)
                    ├── PK Battles (Memory)
                    └── Host Tasks (Memory)
```

### Interaction Sequence

```
1. Server Startup
   SocketIOServerImpl
   ├─► RedisClient.connect()
   ├─► NamespaceManager.setupDefaultNamespaces()
   └─► HTTP Server.listen()

2. Client Connection
   Client
   ├─► Socket.io Handshake
   ├─► Global Middleware (SocketServer)
   ├─► Namespace Middleware (NamespaceManager)
   ├─► Auth Middleware (BaseNamespaceHandler)
   ├─► Rate Limit Middleware (BaseNamespaceHandler)
   └─► Connection Handler (BaseNamespaceHandler)

3. Event Handling
   Client Event
   ├─► Event Handler (StreamingNamespaceHandler)
   ├─► Validation
   ├─► Business Logic
   ├─► Redis Update (ConnectionManager)
   └─► Broadcast (Socket.io)

4. Disconnection
   Client Disconnect
   ├─► Disconnect Handler (BaseNamespaceHandler)
   ├─► Cleanup (StreamingNamespaceHandler)
   ├─► Redis Cleanup (ConnectionManager)
   └─► Room Leave (Socket.io)
```

---

## Key Design Patterns

### 1. **Template Method Pattern**
- `BaseNamespaceHandler` defines the skeleton of connection handling
- Subclasses (e.g., `StreamingNamespaceHandler`) implement specific behavior

### 2. **Strategy Pattern**
- Different namespace handlers for different functionalities
- Pluggable authentication strategies

### 3. **Observer Pattern**
- Socket.io event system
- Redis event handlers

### 4. **Singleton Pattern**
- Logger instance
- Configuration instance

### 5. **Factory Pattern**
- Namespace creation via `NamespaceManager`
- Redis client creation

---

## Error Handling Flow

```
┌─────────────────────────────────────────┐
│  Error Occurs                          │
└──────────────┬──────────────────────────┘
               │
               ├─► Try-Catch Block
               │   └─► Log error with context
               │       └─► Emit error to client
               │
               ├─► Uncaught Exception
               │   └─► Global handler
               │       └─► Log & exit
               │
               ├─► Unhandled Rejection
               │   └─► Global handler
               │       └─► Log & exit
               │
               └─► Redis Error
                   └─► Retry with backoff
                       └─► Fallback or fail
```

---

## Performance Considerations

### 1. **Connection Pooling**
- Multiple Redis connections for concurrent operations
- Round-robin selection for load distribution

### 2. **Memory Management**
- Active streams stored in memory (fast access)
- Redis for persistent state
- TTL on Redis keys (24 hours) for automatic cleanup

### 3. **Rate Limiting**
- Per-client connection limits
- Event rate limits with sliding window

### 4. **Efficient Broadcasting**
- Room-based broadcasting (only to relevant clients)
- Exclude sender option to avoid echo

---

## Future Integration Points

### Database Integration
- User authentication validation
- Gift transaction processing
- Stream statistics persistence
- Host task management
- PK battle results storage

### External Services
- Authentication service for token validation
- Payment service for gift transactions
- Analytics service for metrics

### Scaling Considerations
- Horizontal scaling with Redis pub/sub
- Load balancing across multiple server instances
- Session affinity for WebSocket connections

---

## Summary

This codebase implements a comprehensive real-time communication server with:

1. **Modular Architecture**: Namespace-based separation of concerns
2. **Scalable Design**: Redis for state management, connection pooling
3. **Robust Error Handling**: Multiple layers of error catching and logging
4. **Type Safety**: Full TypeScript implementation
5. **Extensibility**: Base classes for easy extension
6. **Production Ready**: Health checks, graceful shutdown, monitoring

The flow is designed to handle high concurrency, provide real-time updates, and maintain state consistency across distributed systems.

