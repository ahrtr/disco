// Command etcd demonstrates a resource server whose data lives in etcd. disco
// does not wrap your storage: the resource does the fencing check itself,
// atomically with its write, in one etcd transaction (see fencedPut). The
// high-water mark is just another key in the same etcd cluster, so every
// replica of the resource shares it.
//
// etcd transactions cannot read mid-way, so the pattern is optimistic:
//
//  1. read the mark key and remember its ModRevision;
//  2. if token < mark, return fencing.ErrTokenStale;
//  3. commit "data write + new mark" with the condition "mark key unchanged";
//  4. if that condition fails, another writer advanced the mark: start over.
//
// Scenario: owner B (token 2 > token 1) writes through replica 2; owner A then
// wakes up with its stale token and is rejected by replica 1, with nothing
// written.
//
// Prerequisites: a running etcd at localhost:2379.
//
//	go run ./examples/lock/etcd
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ahrtr/disco/fencing"
	etcdprovider "github.com/ahrtr/disco/provider/etcd"
)

const (
	dataKey  = "/example/orders/42"
	fenceKey = "/example/fence/orders"
)

// fencedPut sets key=val and advances the fence mark to token in ONE etcd
// transaction, but only if token >= the stored mark. It returns
// fencing.ErrTokenStale if the token is lower.
func fencedPut(ctx context.Context, cli *clientv3.Client, fenceKey string, token fencing.Token, key, val string) error {
	if token <= fencing.Zero { // backends only issue positive tokens
		return fencing.ErrNoToken
	}
	for {
		// 1. Read the mark. A missing key means "no mark yet" (zero).
		resp, err := cli.Get(ctx, fenceKey)
		if err != nil {
			return err
		}
		var (
			mark      int64
			unchanged = clientv3.Compare(clientv3.CreateRevision(fenceKey), "=", 0) // key still absent
		)
		if len(resp.Kvs) > 0 {
			kv := resp.Kvs[0]
			if mark, err = strconv.ParseInt(string(kv.Value), 10, 64); err != nil {
				return fmt.Errorf("corrupt fence value %q: %w", kv.Value, err)
			}
			unchanged = clientv3.Compare(clientv3.ModRevision(fenceKey), "=", kv.ModRevision) // key not rewritten
		}
		// 2. Reject stale owners. An equal token is valid: a holder writes many times.
		if int64(token) < mark {
			return fmt.Errorf("%w (got %d, high-water=%d)", fencing.ErrTokenStale, token, mark)
		}
		// 3. Data write + new mark, committed only if nobody moved the mark since step 1.
		ops := []clientv3.Op{clientv3.OpPut(key, val)}
		if int64(token) > mark || len(resp.Kvs) == 0 {
			ops = append(ops, clientv3.OpPut(fenceKey, strconv.FormatInt(int64(token), 10)))
		}
		txn, err := cli.Txn(ctx).If(unchanged).Then(ops...).Commit()
		if err != nil {
			return err // outcome unknown: do not assume the write happened
		}
		if txn.Succeeded {
			return nil
		}
		// 4. The mark changed concurrently: re-read and re-check.
	}
}

// newReplica starts one replica of the resource server. All replicas share the
// same fence key in etcd, so they agree on the high-water mark.
func newReplica(cli *clientv3.Client) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, err := fencing.ExtractHTTP(r)
		if err != nil { // missing or malformed token: fail closed
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Bound the optimistic retry loop in fencedPut with a deadline.
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		switch err := fencedPut(ctx, cli, fenceKey, token, dataKey, r.URL.Query().Get("v")); {
		case err == nil:
			w.WriteHeader(http.StatusOK)
		case errors.Is(err, fencing.ErrTokenStale):
			http.Error(w, err.Error(), http.StatusConflict)
		default:
			log.Printf("write failed: %v", err) // do not leak storage internals to the client
			http.Error(w, "write failed", http.StatusInternalServerError)
		}
	}))
}

func put(srv *httptest.Server, tok fencing.Token, v string) int {
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/?v="+v, nil)
	fencing.InjectHTTP(req, tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func main() {
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"localhost:2379"}, DialTimeout: 5 * time.Second})
	if err != nil {
		log.Fatalf("create etcd client: %v", err)
	}
	defer cli.Close()
	ctx := context.Background()

	replica1, replica2 := newReplica(cli), newReplica(cli)
	defer replica1.Close()
	defer replica2.Close()

	// Real tokens come from a lock; two sequential acquisitions give
	// strictly increasing tokens.
	lock, err := etcdprovider.NewLock(cli, "/example/locks/orders")
	if err != nil {
		log.Fatalf("lock: %v", err)
	}
	defer lock.Close()
	gA, err := lock.Lock(ctx)
	if err != nil {
		log.Fatalf("lock A: %v", err)
	}
	tokenA := gA.Token()
	_ = lock.Unlock(ctx)
	gB, err := lock.Lock(ctx)
	if err != nil {
		log.Fatalf("lock B: %v", err)
	}
	tokenB := gB.Token()
	defer lock.Unlock(ctx)

	log.Printf("Owner B (token %d) -> replica 2: HTTP %d", tokenB, put(replica2, tokenB, "from-B"))
	log.Printf("Owner A (stale token %d) -> replica 1: HTTP %d (409 = rejected)", tokenA, put(replica1, tokenA, "from-A"))

	resp, _ := cli.Get(ctx, dataKey)
	log.Printf("data = %q", resp.Kvs[0].Value)
}
