// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
class MetadataPipelineTest {
    static final List<String> TOPICS=List.of("first","second");
    static MetadataPipeline op(PipelineMode m,List<String> topics){return new MetadataPipeline("wire",m,topics,1000);}
    static ActorWorkload plan(Action... actions){var list=new ArrayList<Action>();list.add(new Open("wire"));list.addAll(List.of(actions));list.add(new Close("wire"));return PlanBuilder.legacy("first",List.of(Actor.wire("wire")),list);}
    @Test void pipelineRequiresOrderedCompleteDrain(){
        assertDoesNotThrow(()->plan(op(PipelineMode.SEND,TOPICS),op(PipelineMode.QUIET,TOPICS),op(PipelineMode.DRAIN,TOPICS)));
        assertThrows(IllegalArgumentException.class,()->plan(op(PipelineMode.SEND,TOPICS)));
        assertThrows(IllegalArgumentException.class,()->plan(op(PipelineMode.DRAIN,TOPICS)));
        assertThrows(IllegalArgumentException.class,()->plan(op(PipelineMode.SEND,TOPICS),op(PipelineMode.DRAIN,List.of("second","first"))));
        assertThrows(IllegalArgumentException.class,()->plan(op(PipelineMode.SEND,TOPICS),op(PipelineMode.SEND,TOPICS),op(PipelineMode.DRAIN,TOPICS)));
        assertThrows(IllegalArgumentException.class,()->plan(op(PipelineMode.SEND,TOPICS),new WireMetadata("wire","first",12,0,List.of(),List.of(),1000),op(PipelineMode.DRAIN,TOPICS)));
        assertThrows(IllegalArgumentException.class,()->op(PipelineMode.SEND,List.of("first","first")));
    }
}
