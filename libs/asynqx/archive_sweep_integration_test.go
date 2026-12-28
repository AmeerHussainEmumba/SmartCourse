//go:build integration

// Inspector.DeleteArchivedOfType against a real Redis: it deletes archived
// tasks of one type only, in one namespace's queue, looking at no more than
// its limit per call. identity-worker sweeps archived link mails with it.
// A subtest of TestNamespace; shares its helpers.
package asynqx_test

import (
	"fmt"
	"testing"

	"github.com/hibiken/asynq"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
)

func testDeleteArchivedOfType(t *testing.T, redis asynqx.RedisOpt) {
	const secret, other = "test:secret", "test:other"
	raw := asynq.NewInspector(redis)
	t.Cleanup(func() { _ = raw.Close() })

	// archive enqueues a task in ns's critical queue and archives it at once,
	// as Asynq's recoverer does after a lease expiry.
	archive := func(ns, typ, id string) {
		t.Helper()
		mustEnqueue(t, nsClient(t, redis, ns), asynqx.Job{Type: typ, ID: id, Queue: asynqx.QueueCritical, Payload: []byte(`{"token":"secret"}`)})
		if err := raw.ArchiveTask(asynqx.QueueName(ns, asynqx.QueueCritical), id); err != nil {
			t.Fatalf("archive %s/%s: %v", ns, id, err)
		}
	}
	// The archive is listed by archive time in whole seconds, then by id, so
	// the ids sort in archive order: t1-secret, t2-other, t3-secret, t4-other,
	// t5-secret, whether or not they share a second.
	ids := map[string][]string{}
	for n := 1; n <= 5; n++ {
		typ, kind := secret, "secret"
		if n%2 == 0 {
			typ, kind = other, "other"
		}
		id := fmt.Sprintf("t%d-%s", n, kind)
		archive("alpha", typ, id)
		ids[kind] = append(ids[kind], id)
	}
	archive("beta", secret, "beta-secret") // another service's task

	insp := nsInspector(t, redis, "alpha")
	// A limit of 2 looks at t1-secret and t2-other only.
	n, err := insp.DeleteArchivedOfType(asynqx.QueueCritical, secret, 2)
	if err != nil || n != 1 {
		t.Fatalf("first sweep = %d, %v; want 1 (bounded by the limit)", n, err)
	}
	n, err = insp.DeleteArchivedOfType(asynqx.QueueCritical, secret, 100)
	if err != nil || n != 2 {
		t.Fatalf("second sweep = %d, %v; want the other 2", n, err)
	}
	n, err = insp.DeleteArchivedOfType(asynqx.QueueCritical, secret, 100)
	if err != nil || n != 0 {
		t.Fatalf("third sweep = %d, %v; want 0", n, err)
	}
	for _, id := range ids["secret"] {
		if s := state(t, insp, asynqx.QueueCritical, id); s != "absent" {
			t.Errorf("%s is %s, want deleted", id, s)
		}
	}
	for _, id := range ids["other"] {
		if s := state(t, insp, asynqx.QueueCritical, id); s != "archived" {
			t.Errorf("%s is %s, want left archived", id, s)
		}
	}
	if s := state(t, nsInspector(t, redis, "beta"), asynqx.QueueCritical, "beta-secret"); s != "archived" {
		t.Errorf("another namespace's task is %s, want left archived", s)
	}

	// A queue that has never held a task deletes nothing.
	if n, err := insp.DeleteArchivedOfType(asynqx.QueueLow, secret, 100); err != nil || n != 0 {
		t.Errorf("empty queue sweep = %d, %v; want 0, nil", n, err)
	}
	if _, err := insp.DeleteArchivedOfType(asynqx.QueueLow, "", 100); err == nil {
		t.Error("an empty task type was accepted")
	}
}
