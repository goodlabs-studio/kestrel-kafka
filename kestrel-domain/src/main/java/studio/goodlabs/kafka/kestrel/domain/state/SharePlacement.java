// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey;
/** A state-backed premise that checks topic identity, group placement and share placement together. */
public record SharePlacement(String topicId,int group,int share,List<Integer> brokers) {
    public SharePlacement{brokers=List.copyOf(brokers);if(!ShareCoordinatorKey.validId(topicId)||group<0||share<0||!brokers.contains(group)||!brokers.contains(share)||brokers.stream().distinct().count()!=brokers.size())throw new IllegalArgumentException("invalid placement");}
    public static StateRequest request(ShareCoordinatorKey key,ConsistencyGuarantee minimum){return new StateRequest(new StateQuery.Topology(Set.of(key.topic()),Set.of(key.group()),Set.of(),Set.of(key)),minimum);}
    public static SharePlacement from(ShareCoordinatorKey key,StateSnapshot snapshot){
        if(snapshot==null||!snapshot.query().equals(request(key,ConsistencyGuarantee.UNORDERED).query())||!(snapshot.answer() instanceof StateAnswer.Present p)||!(p.value() instanceof StateValue.TopologyValue t)||!t.answers(snapshot.query())||t.topics().size()!=1||t.coordinators().size()!=1||t.shareCoordinators().size()!=1)throw new IllegalArgumentException("missing exact independent share topology");
        var topic=t.topics().get(0);var group=t.coordinators().get(0);var share=t.shareCoordinators().get(0);
        if(!topic.exists()||!topic.topic().equals(key.topic())||!topic.topicId().equals(share.topicId())||topic.partitions().stream().filter(x->x.partition()==key.partition()).count()!=1||!group.group().equals(key.group())||!share.key().equals(key))throw new IllegalArgumentException("inconsistent share partition identity");
        return new SharePlacement(share.topicId(),group.coordinator(),share.coordinator(),t.brokers());
    }
    public int distinctDestination(){return group!=share?group:brokers.stream().filter(b->b!=share).min(Integer::compareTo).orElseThrow(()->new IllegalArgumentException("share isolation requires distinct brokers"));}
    public void confirm(SharePlacement after,int destination){if(after.group!=destination||after.group==after.share||after.share!=share||!after.topicId.equals(topicId)||!after.brokers.equals(brokers))throw new IllegalArgumentException("share placement changed or group was not isolated");}
}
