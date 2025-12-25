# Socket.io Migration Server

A Node.js Socket.io server for migrating from SignalR to Socket.io, maintaining all existing real-time functionality for live streaming, gaming, and user presence management.

## Features

- **Multi-namespace Architecture**: Separate namespaces for streaming, gaming, and user management
- **Redis Integration**: Connection state persistence and clustering support
- **TypeScript**: Full type safety and modern development experience
- **Graceful Shutdown**: Proper cleanup and connection handling
- **Health Monitoring**: Built-in health check endpoints
- **Structured Logging**: Consistent logging format with configurable levels

## Quick Start

1. **Install Dependencies**
   ```bash
   npm install
   ```

2. **Configure Environment**
   ```bash
   cp .env.example .env
   # Edit .env with your configuration
   ```

3. **Build the Project**
   ```bash
   npm run build
   ```

4. **Start the Server**
   ```bash
   npm start
   ```

   For development:
   ```bash
   npm run dev
   ```

## Configuration

The server uses environment variables for configuration:

- `PORT`: Server port (default: 3000)
- `NODE_ENV`: Environment (development/production)
- `REDIS_HOST`: Redis server host
- `REDIS_PORT`: Redis server port
- `REDIS_PASSWORD`: Redis password (optional)
- `CORS_ORIGIN`: CORS origin setting
- `LOG_LEVEL`: Logging level (debug/info/warn/error)

## API Endpoints

- `GET /`: Server information
- `GET /health`: Health check with Redis connectivity status

## Namespaces

- `/streaming`: Live streaming, chat, PK battles, seat management
- `/user`: User presence and direct messaging
- `/car-racing`: Car racing game
- `/greedy`: Greedy game
- `/lucky-number`: Lucky number game
- `/teen-patti`: Teen Patti game

## Testing

```bash
# Run all tests
npm test

# Run tests in watch mode
npm run test:watch
```

## Development

The project uses TypeScript with strict type checking. All source code is in the `src/` directory:

- `src/server/`: Main server implementation
- `src/types/`: TypeScript type definitions
- `src/config/`: Configuration management
- `src/utils/`: Utility functions
- `src/redis/`: Redis client and integration

## Architecture

The server follows a modular architecture with:

- **SocketServer**: Main server class managing Express and Socket.io
- **RedisClient**: Redis connection and state management
- **Namespace Handlers**: Specialized handlers for different functionalities
- **Connection Manager**: User connection and room management
- **Structured Logging**: Consistent error handling and logging

## Migration from SignalR

This server maintains full compatibility with existing SignalR clients by:

- Preserving event names and data structures
- Supporting the same authentication mechanisms
- Maintaining identical API contracts
- Providing equivalent real-time functionality