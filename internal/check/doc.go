// Package check decides whether a recorded history of client operations could
// have come from one single, correct copy of the data.
//
// A replicated database promises to behave as if every operation happened at
// one instant, somewhere between the moment the client sent it and the moment
// the client got the answer. This property is called linearizability. To test
// it, record what clients asked, when, and what they were told, and then look
// for an order of the operations that respects those times and explains every
// answer. If no such order exists, the database broke its promise.
//
// Keys do not affect each other, so each key is checked on its own as a
// register that starts out absent and supports get, put, delete and
// compare-and-swap.
//
// The search tries operations one by one and backs out of dead ends, as
// described by Wing and Gong ("Testing and Verifying Concurrent Objects",
// 1993). It remembers the situations it has already ruled out, an idea from
// Lowe ("Testing for Linearizability", 2017). Finding an order is a hard
// problem in the worst case, so the search has a step budget and may give up,
// but it never guesses: Consistent and Violation are both proofs.
package check
