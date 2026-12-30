// Command db demonstrates how to protect a database resource using fencing
// tokens. Unlike the HTTP/gRPC examples where a guard middleware sits in front
// of the resource, strict protection requires verifying the fencing token
// atomically within the same transaction as the write.
//
// disco does not wrap your storage: the resource does the check itself, inside
// its own transaction (see Database.fenced). The high-water mark is stored next
// to the data, in the resource's own consistent storage, so every replica of
// the resource that shares that storage shares the mark. The pattern, in one
// transaction:
//
//  1. lock the fence row and read the mark;
//  2. if token < mark, roll back and return fencing.ErrTokenStale;
//  3. do the data write;
//  4. if token > mark, store token as the new mark;
//  5. commit.
//
// This example uses an in-memory database to remain self-contained (and to keep
// a SQL driver out of this module's dependencies); a mutex stands in for the
// row lock, and the data and the mark are applied together at "commit". Against
// a real SQL database the same steps are:
//
//	BEGIN;
//	SELECT token FROM fence WHERE id = 'x' FOR UPDATE;   -- 1: lock + read the mark
//	-- 2: if token < mark: ROLLBACK and return ErrTokenStale (compare in your
//	--    code, not via an UPDATE's affected-row count: MySQL reports 0 changed
//	--    rows when a value is set to itself)
//	UPDATE orders SET status = 'shipped' WHERE id = 42;  -- 3: the data write
//	UPDATE fence SET token = $1 WHERE id = 'x';          -- 4: only if token > mark
//	COMMIT;                                              -- 5
//
// See "Protecting a resource" in the README for the full list of requirements.
//
// When this pattern is actually warranted: a database's native concurrency
// control (row locks, SELECT ... FOR UPDATE, serializable transactions)
// only serializes access that is concurrent at the DB engine. It does
// nothing for the zombie scenario below, because by the time Client A wakes
// up there is no contention left to arbitrate — B's write already committed,
// and A's stale write arrives afterward as an ordinary, uncontended
// statement. The database has no way to know A's authorization already
// expired; a fencing token gives it one. If the only coordination need is
// serializing writes from directly-connected app instances to one database,
// a unique constraint, SELECT ... FOR UPDATE, or an app-managed optimistic
// concurrency column is usually simpler and sufficient — reach for an
// external lock like this when the database is one of several resources
// gated by the same authorization, or when the "who's currently allowed to
// act" decision is inherently made outside the database (e.g. leader
// election among service replicas, or multiple DB shards/replicas that
// don't share a transaction manager).
//
// Scenario:
//  1. Client A acquires the lock with a 5s TTL.
//  2. Client A gets stuck — keepalives stop, etcd expires the lease after 5s.
//  3. Client B acquires the lock with a strictly higher token and writes to the DB.
//  4. Client A wakes up and tries to write with its stale token — rejected by the DB.
//
// Prerequisites:
//
//   - A running etcd cluster reachable at localhost:2379.
//
//     go run ./examples/lock/db
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ahrtr/disco/fencing"
	etcdprovider "github.com/ahrtr/disco/provider/etcd"
)

// Database is an in-memory resource that fences its own writes. mark is the
// high-water mark; it lives next to the data and changes only together with it.
type Database struct {
	mu   sync.Mutex // stands in for the fence row lock held until commit
	mark int64
	data string
}

// tx stages a transaction's writes; they are applied only on commit.
type tx struct{ data *string }

func (t *tx) setData(v string) { t.data = &v }

// Write stores data if the fencing token is current. See fenced.
func (d *Database) Write(token fencing.Token, data string) error {
	return d.fenced(token, func(t *tx) error { t.setData(data); return nil })
}

// fenced checks the fencing token, runs write, and advances the high-water
// mark in ONE transaction, so a stale owner can never write, even if its token
// went stale an instant earlier. It returns fencing.ErrTokenStale if the token
// is lower than the stored mark. If write fails, nothing is applied and the
// mark does not advance.
func (d *Database) fenced(token fencing.Token, write func(*tx) error) error {
	if token <= fencing.Zero { // backends only issue positive tokens: fail closed
		return fencing.ErrNoToken
	}
	// 1. Take the lock and read the mark under it. Releasing on return also
	//    covers a panic in write.
	d.mu.Lock()
	defer d.mu.Unlock()
	t := int64(token)

	// 2. Compare. An equal token is valid: a lock holder writes many times.
	if t < d.mark {
		return fmt.Errorf("%w (got %d, db high-water=%d)", fencing.ErrTokenStale, token, d.mark)
	}
	// 3. The data write, staged on the transaction. If it fails we return here:
	//    nothing was applied and the mark does not advance.
	var staged tx
	if err := write(&staged); err != nil {
		return err
	}
	// 4 + 5. Commit: apply the data and advance the mark together.
	if staged.data != nil {
		d.data = *staged.data
	}
	if t > d.mark {
		d.mark = t
	}
	return nil
}

// State returns the current data for diagnostics.
func (d *Database) State() (data string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.data
}

const lockKey = "/locks/my-db-resource"

func main() {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("create etcd client: %v", err)
	}
	defer cli.Close()

	db := &Database{}

	// Provider A uses a short TTL and a cancellable context.
	// Cancelling the context stops keepalives; etcd expires the lease after
	// the TTL — simulating a process freeze (GC pause, network partition, etc.).
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	providerA, err := etcdprovider.NewLock(cli, lockKey,
		etcdprovider.WithContext(ctxA),
		etcdprovider.WithDefaultTTL(5*time.Second),
	)
	if err != nil {
		log.Fatalf("create provider A: %v", err)
	}
	defer providerA.Close()

	providerB, err := etcdprovider.NewLock(cli, lockKey)
	if err != nil {
		log.Fatalf("create provider B: %v", err)
	}
	defer providerB.Close()

	ctx := context.Background()

	// ── Step 1: Client A acquires the lock
	log.Println("Client A: acquiring lock …")
	grantA, err := providerA.Lock(ctx)
	if err != nil {
		log.Fatalf("client A lock: %v", err)
	}
	log.Printf("Client A: lock acquired  fencing_token=%d  TTL=5s", grantA.FencingToken)

	// ── Step 2: Client B waits for the lock in a separate goroutine
	bWritten := make(chan struct{})
	go func() {
		log.Println("Client B: waiting for the lock …")
		grantB, err := providerB.Lock(ctx)
		if err != nil {
			log.Fatalf("client B lock: %v", err)
		}
		log.Printf("Client B: lock acquired  fencing_token=%d", grantB.FencingToken)

		if err := db.Write(grantB.Token(), "hello from client B"); err != nil {
			log.Printf("Client B: write rejected: %v", err)
		} else {
			log.Printf("Client B: write accepted — data=%q", db.State())
		}
		close(bWritten)

		if err := providerB.Unlock(ctx); err != nil {
			log.Printf("client B unlock: %v", err)
		} else {
			log.Println("Client B: lock released")
		}
	}()

	// ── Step 3: Client A gets stuck
	// cancelA stops the keepalive goroutine. etcd expires the lease after the
	// TTL, which releases the lock and unblocks Client B.
	log.Println("Client A: got stuck (keepalives stopped — lease expires in 5s) …")
	cancelA()

	// ── Step 4: Wait for Client B to write
	// Blocks until B has acquired the lock (after A's lease expires ~5s from
	// now) and written to the DB, advancing the stored fencing token to T'.
	<-bWritten

	// ── Step 5: Client A wakes up and tries to write with its stale token
	// The DB rejects it because A's token is lower than the stored high-water
	// mark — no in-memory guard or middleware needed.
	log.Println("Client A: woke up — attempting write with stale token …")
	if err := db.Write(grantA.Token(), "hello from client A"); err != nil {
		if errors.Is(err, fencing.ErrTokenStale) {
			log.Printf("Client A: write rejected by DB — %v", err)
		} else {
			log.Printf("Client A: write error: %v", err)
		}
	} else {
		log.Println("Client A: write accepted (BUG — should have been rejected!)")
	}
}
