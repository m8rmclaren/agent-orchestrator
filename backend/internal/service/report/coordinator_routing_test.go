package report

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aoagents/agent-orchestrator/backend/internal/domain"
)

// childOf is a worker spawned by parent: its reports go to parent while parent
// is a live worker.
func childOf(id, parent domain.SessionID, state domain.ActivityState, at time.Time) domain.SessionRecord {
	rec := earlyWorker(id, state, at)
	rec.ParentID = parent
	return rec
}

func TestCoordinatorRoutesChildReportsToLiveParentWorker(t *testing.T) {
	start := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	for _, mode := range []domain.SessionMode{domain.SessionModeTUI, domain.SessionModeChat} {
		t.Run(string(mode), func(t *testing.T) {
			h := newEarlyFlushHarness(start)
			parent := earlyWorker("parent", domain.ActivityActive, start)
			parent.ParentID, parent.Mode = "orch", mode
			h.store.setSessions(earlyOrchestrator(), parent, childOf("child", "parent", domain.ActivityIdle, start))
			h.store.add(doneAt("done-child", "child", start, "child finished on branch child-branch"))

			h.now = start.Add(domain.ReportSettlementWindow)
			h.run(t)
			got := h.delivery.submitted()
			if len(got) != 1 || got[0].target != "parent" || !strings.Contains(got[0].message, "child-branch") {
				t.Fatalf("submissions = %#v, want the child's report at its parent worker", got)
			}
			if h.store.reports[0].DeliveryState != domain.ReportAcknowledged {
				t.Fatalf("state = %s, want acknowledged", h.store.reports[0].DeliveryState)
			}
		})
	}
}

func TestCoordinatorSplitsAProjectsReportsByRecipient(t *testing.T) {
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	h := newEarlyFlushHarness(start)
	h.store.setSessions(
		earlyOrchestrator(),
		earlyWorker("parent", domain.ActivityActive, start),
		childOf("child", "parent", domain.ActivityActive, start),
	)
	h.store.add(
		reportAt("parent-note", "parent", start, start, "parent progress"),
		reportAt("child-note", "child", start.Add(time.Second), start, "child progress"),
	)
	h.run(t)
	got := h.delivery.submitted()
	if len(got) != 2 {
		t.Fatalf("submissions = %#v, want one batch per recipient", got)
	}
	byTarget := map[domain.SessionID]string{}
	for _, submission := range got {
		byTarget[submission.target] = submission.message
	}
	if msg := byTarget["orch"]; !strings.Contains(msg, "parent progress") || strings.Contains(msg, "child progress") {
		t.Fatalf("orchestrator batch = %q, want only the parent's report", msg)
	}
	if msg := byTarget["parent"]; !strings.Contains(msg, "child progress") || strings.Contains(msg, "parent progress") {
		t.Fatalf("parent batch = %q, want only the child's report", msg)
	}
}

func TestCoordinatorFallsBackToOrchestratorWhenParentEnds(t *testing.T) {
	start := time.Date(2026, 11, 30, 11, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		ended func(*domain.SessionRecord)
	}{
		{"terminated", func(rec *domain.SessionRecord) { rec.IsTerminated = true }},
		{"agent exited", func(rec *domain.SessionRecord) { rec.Activity.State = domain.ActivityExited }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newEarlyFlushHarness(start)
			parent := earlyWorker("parent", domain.ActivityIdle, start)
			tc.ended(&parent)
			h.store.setSessions(earlyOrchestrator(), parent, childOf("child", "parent", domain.ActivityIdle, start))
			h.store.add(doneAt("done-child", "child", start, "child finished"))

			h.now = start.Add(domain.ReportSettlementWindow)
			h.run(t)
			if got := h.delivery.submitted(); len(got) != 1 || got[0].target != "orch" {
				t.Fatalf("submissions = %#v, want the orchestrator once the parent ended", got)
			}
		})
	}
}

func TestCoordinatorHoldsChildReportsWithoutParentOrOrchestrator(t *testing.T) {
	start := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	h := newEarlyFlushHarness(start)
	parent := earlyWorker("parent", domain.ActivityIdle, start)
	parent.IsTerminated = true
	h.store.setSessions(parent, childOf("child", "parent", domain.ActivityIdle, start))
	h.store.add(doneAt("done-child", "child", start, "child finished"))

	h.now = start.Add(time.Minute)
	if delay := h.run(t); delay != domain.ReportSettlementWindow-time.Minute {
		t.Fatalf("delay = %v, want the settlement deadline kept with no early flush", delay)
	}
	h.now = start.Add(domain.ReportSettlementWindow)
	if _, err := h.c.RunDue(context.Background()); err == nil {
		t.Fatal("due report with no recipient was not held")
	}
	if len(h.delivery.submitted()) != 0 || h.store.reports[0].DeliveryState != domain.ReportPending {
		t.Fatalf("submissions = %#v, state = %s; want the report held pending", h.delivery.submitted(), h.store.reports[0].DeliveryState)
	}

	// An orchestrator that starts later receives it.
	h.store.setSessions(earlyOrchestrator(), parent, childOf("child", "parent", domain.ActivityIdle, start))
	h.run(t)
	if got := h.delivery.submitted(); len(got) != 1 || got[0].target != "orch" {
		t.Fatalf("submissions = %#v, want the held report at the new orchestrator", got)
	}
}

// A child's done batch waits only for its parent's other children: unrelated
// top-level workers, and the parent itself, report to the orchestrator.
func TestCoordinatorEarlyFlushWaitsOnlyForSiblings(t *testing.T) {
	start := time.Date(2026, 11, 30, 13, 0, 0, 0, time.UTC)
	h := newEarlyFlushHarness(start)
	h.store.setSessions(
		earlyOrchestrator(),
		earlyWorker("parent", domain.ActivityActive, start),
		earlyWorker("other", domain.ActivityActive, start),
		childOf("child", "parent", domain.ActivityIdle, start),
		childOf("sibling", "parent", domain.ActivityActive, start),
	)
	h.store.add(doneAt("done-child", "child", start, "child finished"))

	h.now = start.Add(domain.ReportEarlyFlushDebounce)
	h.run(t)
	if got := h.delivery.submitted(); len(got) != 0 {
		t.Fatalf("submissions = %#v, want the batch held while a sibling works", got)
	}
	idle := start.Add(time.Minute)
	h.store.setSessions(
		earlyOrchestrator(),
		earlyWorker("parent", domain.ActivityActive, start),
		earlyWorker("other", domain.ActivityActive, start),
		childOf("child", "parent", domain.ActivityIdle, start),
		childOf("sibling", "parent", domain.ActivityIdle, idle),
	)
	h.now = idle.Add(domain.ReportEarlyFlushDebounce)
	h.run(t)
	if got := h.delivery.submitted(); len(got) != 1 || got[0].target != "parent" {
		t.Fatalf("submissions = %#v, want an early flush to the parent once its children stopped", got)
	}
}

func TestCoordinatorPiggybacksReportsForTheirRecipientOnly(t *testing.T) {
	now := time.Date(2026, 11, 30, 14, 0, 0, 0, time.UTC)
	store := newCoordinatorStore(now)
	parent := earlyWorker("parent", domain.ActivityIdle, now)
	parent.Mode = domain.SessionModeChat
	store.setSessions(earlyOrchestrator(), parent, childOf("child", "parent", domain.ActivityIdle, now))
	store.add(
		reportAt("parent-note", "parent", now, now.Add(time.Hour), "parent progress"),
		reportAt("child-note", "child", now, now.Add(time.Hour), "child progress"),
	)
	c := NewCoordinator(CoordinatorDeps{Store: store, Delivery: &coordinatorDelivery{}, Now: func() time.Time { return now }})

	batch, err := c.PreparePiggyback(context.Background(), "parent")
	if err != nil || len(batch.Reports) != 1 || batch.Reports[0].ID != "child-note" {
		t.Fatalf("parent piggyback = %#v, err = %v; want only its child's report", batch.Reports, err)
	}
	if err := c.AcceptPiggyback(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	batch, err = c.PreparePiggyback(context.Background(), "orch")
	if err != nil || len(batch.Reports) != 1 || batch.Reports[0].ID != "parent-note" {
		t.Fatalf("orchestrator piggyback = %#v, err = %v; want only the top-level report", batch.Reports, err)
	}
	if empty, err := c.PreparePiggyback(context.Background(), "child"); err != nil || len(empty.Reports) != 0 {
		t.Fatalf("childless worker piggyback = %#v, err = %v; want nothing", empty.Reports, err)
	}
}
