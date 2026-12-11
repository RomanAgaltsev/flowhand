// Package dispatch connects workers to the control plane over gRPC.
// This transport layer imports the generated dispatch protocol and domain task
// types. The CLI supplies the worker invocation and the result and heartbeat
// consumers. Persistence belongs behind those consumers.
package dispatch
