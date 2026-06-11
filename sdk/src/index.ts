/**
 * @roomcast/client — typed client SDK for the roomcast collaboration engine.
 *
 * @packageDocumentation
 */

export { RoomcastClient } from "./client.js";
export type {
  RoomcastOptions,
  StateListener,
  PresenceListener,
} from "./client.js";
export { LWWMap, tsAfter } from "./lww.js";
export { WebSocketTransport } from "./transport.js";
export type { Transport } from "./transport.js";
export type {
  Envelope,
  MsgType,
  Op,
  Presence,
  Timestamp,
} from "./protocol.js";
