// Package notifykit is a client for a NotifyKit server: publish
// notifications from a service ([Client.Publish]), read a user's inbox
// ([Client.Inbox]), and stream a user's notifications live
// ([Client.Subscribe]) over Server-Sent Events, resuming after the last
// cursor when the connection drops, backing off, detecting silent
// connections and renewing expiring tokens.
//
// Requests that are safe to repeat (inbox calls and durable publishes,
// which always carry an idempotency key) are retried on connection errors,
// 408, 429 and 5xx. Errors are *[APIError], *[ConnectionError] or
// *[ProtocolError], all implementing [Error].
package notifykit
