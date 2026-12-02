// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;

/** A finite client-side operation plan. Actors may run concurrently while the control lane
 * advances in declaration order. The scenario runner still owns faults, witnesses and verdicts.
 * No backend connection is an actor. A checkpoint stops the control lane, not background polling
 * or outstanding Produce operations. */
public record ActorWorkload(String topic, List<Actor> actors, List<Action> actions) {
    public enum Role { PRODUCER, CONSUMER }
    public record Actor(String id, Role role, String group, boolean cooperative, int maxInflight) {
        public Actor {
            name(id); Objects.requireNonNull(role); Objects.requireNonNull(group);
            if (role == Role.PRODUCER ? !group.isEmpty() || cooperative || maxInflight < 1 || maxInflight > 5
                    : group.isBlank() || maxInflight != 0) throw new IllegalArgumentException("invalid actor settings: " + id);
        }
        public static Actor producer(String id, int maxInflight) { return new Actor(id,Role.PRODUCER,"",false,maxInflight); }
        public static Actor consumer(String id, String group, boolean cooperative) { return new Actor(id,Role.CONSUMER,group,cooperative,0); }
    }
    public sealed interface Partition permits Fixed, Bound {}
    public record Fixed(int partition) implements Partition { public Fixed { if (partition < 0) throw new IllegalArgumentException("negative partition"); } }
    public record Bound(String name) implements Partition { public Bound { ActorWorkload.name(name); } }
    public record Record(Partition partition, String value) {
        public Record { Objects.requireNonNull(partition); Objects.requireNonNull(value); }
    }
    public sealed interface Action permits Open, Close, Metadata, Produce, QueueProduce, AwaitAcks, NoAcks, AwaitAssignment, BindPartition, AwaitValues, CheckRevocations, Readback, Checkpoint {}
    public record Open(String actor) implements Action {}
    public record Close(String actor) implements Action {}
    public record Metadata(String actor) implements Action {}
    public record Produce(String actor, List<Record> records) implements Action { public Produce { records=nonempty(records); } }
    public record QueueProduce(String actor, List<Record> records) implements Action { public QueueProduce { records=nonempty(records); } }
    public record AwaitAcks(String actor, int timeoutMillis) implements Action { public AwaitAcks { timeout(timeoutMillis); } }
    /** Observe a required negative interval while a fault is held, not a synchronization sleep. */
    public record NoAcks(String actor, int durationMillis) implements Action { public NoAcks { timeout(durationMillis); } }
    public record Assignment(String actor, int count) { public Assignment { name(actor); if(count<1 || count>256) throw new IllegalArgumentException("invalid assignment count"); } }
    /** Named actors must form a disjoint complete ownership of these partitions. */
    public record AwaitAssignment(List<Assignment> assignments, List<Integer> partitions, int timeoutMillis) implements Action {
        public AwaitAssignment {
            assignments=nonempty(assignments); partitions=nonempty(partitions); timeout(timeoutMillis);
            if (assignments.stream().map(Assignment::actor).distinct().count()!=assignments.size()
                    || partitions.stream().anyMatch(p->p<0) || partitions.stream().distinct().count()!=partitions.size()
                    || assignments.stream().mapToInt(Assignment::count).sum()!=partitions.size()) throw new IllegalArgumentException("invalid assignment expectation");
        }
    }
    public record BindPartition(String actor, String name) implements Action { public BindPartition { ActorWorkload.name(name); } }
    public record AwaitValues(String actor, List<String> values, int timeoutMillis) implements Action {
        public AwaitValues { values=nonempty(values); timeout(timeoutMillis); }
    }
    /** Exact nonempty revocation callbacks in observation order; empty callbacks are ignored. */
    public record CheckRevocations(String actor, List<List<Partition>> events) implements Action {
        public CheckRevocations { events=events.stream().map(ActorWorkload::nonempty).toList(); }
    }
    /** Fresh read-uncommitted consumer's expected visible prefix, independently checked by the binding. */
    public record Readback(List<Catalogue.ExpectedRecord> records) implements Action { public Readback { records=nonempty(records); new Catalogue.Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,records); } }
    public record Checkpoint(String name) implements Action { public Checkpoint { ActorWorkload.name(name); } }

    public ActorWorkload {
        Objects.requireNonNull(topic); if(topic.isBlank()) throw new IllegalArgumentException("workload topic is required");
        actors=nonempty(actors); actions=nonempty(actions);
        if(actors.size()>16 || actions.size()>256) throw new IllegalArgumentException("actor plan exceeds bounds");
        Map<String,Actor> declarations=new HashMap<>();
        for(var actor:actors) if(declarations.put(actor.id(),actor)!=null) throw new IllegalArgumentException("duplicate actor " + actor.id());
        Set<String> opened=new HashSet<>(), closed=new HashSet<>(), bound=new HashSet<>(), checkpoints=new HashSet<>();
        Map<String,Integer> pending=new HashMap<>();
        for(var action:actions) {
            if(action instanceof Open a) {
                if(!declarations.containsKey(a.actor()) || !opened.add(a.actor())) throw new IllegalArgumentException("invalid open " + a.actor());
            } else if(action instanceof Close a) {
                active(declarations,opened,closed,a.actor(),null);
                if(pending.getOrDefault(a.actor(),0)!=0) throw new IllegalArgumentException("closing actor with pending Produce");
                closed.add(a.actor());
            } else if(action instanceof Metadata a) {
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);
            } else if(action instanceof Produce a) {
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);
                if(pending.getOrDefault(a.actor(),0)!=0) throw new IllegalArgumentException("synchronous Produce with outstanding work");
                a.records().forEach(r->partition(r.partition(),bound));
            } else if(action instanceof QueueProduce a) {
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);
                a.records().forEach(r->partition(r.partition(),bound));
                if(pending.merge(a.actor(),a.records().size(),Integer::sum)>256) throw new IllegalArgumentException("too many pending records");
            } else if(action instanceof AwaitAcks a) {
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);
                if(pending.getOrDefault(a.actor(),0)==0) throw new IllegalArgumentException("await without queued Produce");
                pending.remove(a.actor());
            } else if(action instanceof NoAcks a) {
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);
                if(pending.getOrDefault(a.actor(),0)==0) throw new IllegalArgumentException("negative wait without queued Produce");
            } else if(action instanceof AwaitAssignment a) {
                for(var assignment:a.assignments()) active(declarations,opened,closed,assignment.actor(),Role.CONSUMER);
            } else if(action instanceof BindPartition a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
                if(!bound.add(a.name())) throw new IllegalArgumentException("duplicate partition binding " + a.name());
            } else if(action instanceof AwaitValues a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
            } else if(action instanceof CheckRevocations a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
                a.events().forEach(event->event.forEach(p->partition(p,bound)));
            } else if(action instanceof Readback) {
                // independent bounded client read, no mutation to the named actor lifetimes
            } else if(action instanceof Checkpoint a) {
                if(!checkpoints.add(a.name())) throw new IllegalArgumentException("duplicate checkpoint " + a.name());
            } else throw new IllegalArgumentException("unknown actor action");
        }
        if(!closed.equals(declarations.keySet()) || !pending.isEmpty()) throw new IllegalArgumentException("every actor must open and close and every queued operation must complete");
    }
    public List<String> checkpoints() { return actions.stream().filter(Checkpoint.class::isInstance).map(Checkpoint.class::cast).map(Checkpoint::name).toList(); }
    /** A live actor checkpoint is not proof of globally quiescent Kafka traffic. */
    public void validateAgainst(List<Step> steps, int partitionCount) {
        Map<String,Boolean> quiet = new HashMap<>();
        Set<String> consumers = new HashSet<>(), outstanding = new HashSet<>();
        for (Action action:actions) {
            if(action instanceof Open a && actors.stream().anyMatch(x->x.id().equals(a.actor()) && x.role()==Role.CONSUMER)) consumers.add(a.actor());
            else if(action instanceof Close a) consumers.remove(a.actor());
            else if(action instanceof QueueProduce a) outstanding.add(a.actor());
            else if(action instanceof AwaitAcks a) outstanding.remove(a.actor());
            else if(action instanceof Checkpoint a) quiet.put(a.name(), consumers.isEmpty() && outstanding.isEmpty());
            if(action instanceof Produce a) a.records().forEach(r->checkPartition(r.partition(),partitionCount));
            if(action instanceof QueueProduce a) a.records().forEach(r->checkPartition(r.partition(),partitionCount));
            if(action instanceof CheckRevocations a) a.events().forEach(e->e.forEach(p->checkPartition(p,partitionCount)));
            if(action instanceof AwaitAssignment a && a.partitions().stream().anyMatch(p->p>=partitionCount)) throw new IllegalArgumentException("assignment partition outside topic");
            if(action instanceof Readback a && a.records().stream().anyMatch(r->r.partition()>=partitionCount)) throw new IllegalArgumentException("readback partition outside topic");
        }
        boolean running=false, quiescent=false;
        for(Step step:steps) {
            if(step instanceof Step.Parallel || step instanceof Step.Conditional || step instanceof Step.Repeat) throw new IllegalArgumentException("actor v1 uses linear scenario steps");
            if(step instanceof Step.StartWorkload) running=true;
            else if(step instanceof Step.AwaitWorkload) running=false;
            else if(step instanceof Step.AwaitWorkloadCheckpoint c) quiescent=Boolean.TRUE.equals(quiet.get(c.name()));
            else if(step instanceof Step.ResumeWorkload) quiescent=false;
            else if(running && !quiescent && (step instanceof Step.Mutate || step instanceof Step.Inject || step instanceof Step.PrepareObservation)) throw new IllegalArgumentException("cannot mutate or arm at a live actor boundary");
        }
    }
    private static void checkPartition(Partition p,int count) {
        if(p instanceof Fixed f && f.partition()>=count) throw new IllegalArgumentException("partition outside topic");
    }
    private static void active(Map<String,Actor> declarations,Set<String> opened,Set<String> closed,String id,Role role) {
        Actor actor=declarations.get(id);
        if(actor==null || !opened.contains(id) || closed.contains(id) || role!=null && role!=actor.role()) throw new IllegalArgumentException("inactive or incompatible actor " + id);
    }
    private static void partition(Partition p,Set<String> bound) {
        if(p instanceof Bound b && !bound.contains(b.name())) throw new IllegalArgumentException("unknown partition binding " + b.name());
    }
    private static void name(String value) { if(value==null || !value.matches("[A-Za-z][A-Za-z0-9_-]{0,63}")) throw new IllegalArgumentException("invalid actor plan name " + value); }
    private static void timeout(int millis) { if(millis<1 || millis>120000) throw new IllegalArgumentException("invalid operation time bound"); }
    private static <T> List<T> nonempty(List<T> values) { var copy=List.copyOf(values); if(copy.isEmpty() || copy.size()>256) throw new IllegalArgumentException("empty or oversized operation list"); return copy; }
}
