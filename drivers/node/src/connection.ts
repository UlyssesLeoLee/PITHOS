/**
 * Connection class - alias for ClientBase
 */

import { ClientBase, ClientConfig, ConnectionConfig, ConnectionParameters, QueryConfig, QueryResult, QueryResultRow } from './client';

// Re-export types
export type { ClientConfig, ConnectionConfig, ConnectionParameters, QueryConfig, QueryResult, QueryResultRow };

// Connection is an alias for ClientBase for compatibility
export { ClientBase as Connection };

// Default export
export default ClientBase;