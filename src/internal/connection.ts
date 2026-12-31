import type { ConnectionOptions, RedisOptions } from 'bullmq';

const MAX_RETRY_DELAY = 1_000;

// BullMQ checks this only for a client. With options the keys would end up in places where neither
// BullMQ nor the cleanup looks for them.
export const assertNoKeyPrefix = (connection: ConnectionOptions): void => {
  if (!('keyPrefix' in connection) || !connection.keyPrefix) return;
  throw new TypeError(
    'BullMQ does not support "keyPrefix" of the connection, use "prefix" instead',
  );
};

// Returns undefined for clients that cannot be recreated from their options: a cluster and clients
// other than ioredis. Only ioredis always fills in maxRetriesPerRequest. The options of another client
// would be ignored, and the copy would connect to the default address, which may be a different Redis.
const readRedisOptions = (connection: ConnectionOptions): RedisOptions | undefined => {
  if (!('duplicate' in connection)) return connection;
  const { options } = connection as { options?: RedisOptions };
  return options && 'maxRetriesPerRequest' in options ? options : undefined;
};

// BullMQ rejects a shared ioredis client in workers and event readers unless maxRetriesPerRequest is
// null, which producers rarely set. Copying the options gives them their own, correct connection.
export const toBlockingConnection = (connection: ConnectionOptions): ConnectionOptions => {
  const options = readRedisOptions(connection);
  return options ? { ...options, maxRetriesPerRequest: null } : connection;
};

// BullMQ closes a connection only after it was established. A reader that is closed while Redis is
// down would otherwise keep reconnecting and hold the test process open.
export const toDisposableConnection = (
  connection: ConnectionOptions,
  isClosed: () => boolean,
): ConnectionOptions => {
  const options = readRedisOptions(connection);
  if (!options) return connection;
  return {
    ...options,
    maxRetriesPerRequest: null,
    retryStrategy: (attempt) => (isClosed() ? null : Math.min(attempt * 50, MAX_RETRY_DELAY)),
  };
};
