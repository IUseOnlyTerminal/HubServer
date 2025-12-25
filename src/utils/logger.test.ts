import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { fc, test } from '@fast-check/vitest';
import { logger } from './logger';

// Feature: signalr-to-socketio-migration, Property 3: Error Logging Consistency
describe('Logger Property Tests', () => {
  let consoleSpy: any;

  beforeEach(() => {
    // Spy on console methods
    consoleSpy = {
      log: vi.spyOn(console, 'log').mockImplementation(() => {}),
      error: vi.spyOn(console, 'error').mockImplementation(() => {}),
      warn: vi.spyOn(console, 'warn').mockImplementation(() => {}),
      debug: vi.spyOn(console, 'debug').mockImplementation(() => {}),
    };
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  test.prop([
    fc.string({ minLength: 1, maxLength: 100 }),
    fc.oneof(
      fc.constant(undefined),
      fc.record({
        error: fc.string(),
        socketId: fc.string(),
        userId: fc.integer(),
      })
    )
  ], { numRuns: 100 })('should generate consistent log format for any error message and metadata', (message, meta) => {
    // **Property 3: Error Logging Consistency**
    // **Validates: Requirements 1.5**
    
    // Act: Log an error with the generated message and metadata
    logger.error(message, meta);

    // Assert: Verify that a log entry was generated
    expect(consoleSpy.error).toHaveBeenCalledTimes(1);
    
    const logCall = consoleSpy.error.mock.calls[0][0];
    
    // Verify the log format contains required elements
    expect(logCall).toMatch(/^\[\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z\] \[ERROR\]/);
    expect(logCall).toContain(message);
    
    if (meta) {
      expect(logCall).toContain(JSON.stringify(meta));
    }

    // Reset spy for next iteration
    consoleSpy.error.mockClear();
  });

  test.prop([
    fc.string({ minLength: 1, maxLength: 100 }),
    fc.oneof(
      fc.constant('info'),
      fc.constant('warn'),
      fc.constant('error'),
      fc.constant('debug')
    )
  ], { numRuns: 100 })('should generate consistent log format for any log level', (message, level) => {
    // **Property 3: Error Logging Consistency**
    // **Validates: Requirements 1.5**
    
    // Act: Log with the specified level
    (logger as any)[level](message);

    // Assert: Verify that a log entry was generated with consistent format
    const expectedSpy = level === 'debug' ? consoleSpy.debug :
                       level === 'warn' ? consoleSpy.warn :
                       level === 'error' ? consoleSpy.error :
                       consoleSpy.log;

    expect(expectedSpy).toHaveBeenCalledTimes(1);
    
    const logCall = expectedSpy.mock.calls[0][0];
    
    // Verify the log format is consistent across all levels
    expect(logCall).toMatch(/^\[\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z\] \[/);
    expect(logCall).toContain(`[${level.toUpperCase()}]`);
    expect(logCall).toContain(message);

    // Reset spy for next iteration
    expectedSpy.mockClear();
  });
});