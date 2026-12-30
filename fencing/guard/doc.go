// Package guard provides server-side fencing token validation for protected
// resources such as databases and external APIs.
//
// A Guard tracks the highest fencing token it has ever accepted. Any request
// carrying a token lower than that high-water mark is rejected with
// fencing.ErrTokenStale, which prevents stale owners (zombie lock holders or
// zombie leaders) from corrupting shared state even after their lease has
// expired.
//
// Guard is safe for concurrent use and can be shared across goroutines.
//
// Guard is a simple in-memory implementation intended for demos and examples;
// it does not provide strict safety: each replica of a resource has its own
// mark, the mark is lost on restart, and a token can go stale between the check
// and the resource's own write. Strict safety requires the resource to check the
// token and advance the high-water mark in the same transaction as its write, in
// its own consistent storage. See "Protecting a resource" in the README and
// examples/lock/db and examples/lock/etcd.
package guard
