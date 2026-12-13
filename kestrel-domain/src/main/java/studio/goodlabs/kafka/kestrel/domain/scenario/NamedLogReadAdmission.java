// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.NamedLogReadReport;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Exact named window scope: the partition and isolation the window reads. Which values it shows is not the request's: the report is compared with the independent log witness the window names, and the log's own assertion states what that log must hold. */
public final class NamedLogReadAdmission {
    private NamedLogReadAdmission(){}
    public static Map<String,ReadValuesWindow> expected(Map<ActionId,Action> actions){
        var result=new LinkedHashMap<String,ReadValuesWindow>();for(var a:new LinkedHashMap<>(actions).values())if(a instanceof ReadValuesWindow w && !w.logWitness().isEmpty() && result.putIfAbsent(w.logWitness(),w)!=null)throw new IllegalArgumentException("duplicate declared read witness");return result;
    }
    public static TopicPartition partition(String topic,ReadValuesWindow w){return new TopicPartition(w.topic().isEmpty()?topic:w.topic(),w.partition());}
    public static void validate(String topic,Map<ActionId,Action> actions,List<NamedLogReadReport.Read> reads){
        var expected=expected(actions);
        for(var r:reads){var w=expected.remove(r.witness());if(w==null || !partition(topic,w).equals(r.partition()) || w.isolation()!=r.isolation() || r.elapsedMillis()<w.durationMillis())throw new IllegalArgumentException("foreign or incorrect named read "+r.witness());}
        if(!expected.isEmpty())throw new IllegalArgumentException("missing named read witnesses "+expected.keySet());
    }
}
