// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import java.nio.charset.StandardCharsets;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Client window observations bound to a specific independent log witness, never a substitute for that witness. */
public record NamedLogReadReport(List<Read> reads) implements WorkloadObservations {
    /** {@code elapsedMillis} is how long the window was read: it is the same temporal evidence an unnamed window reports, and the admission refuses a window read for less than its declared duration. */
    public record Read(String witness,TopicPartition partition,ReadIsolation isolation,long elapsedMillis,List<String> values) {
        public Read {if(witness.isBlank() || elapsedMillis<0)throw new IllegalArgumentException("blank read witness or negative elapsed time");Objects.requireNonNull(partition);Objects.requireNonNull(isolation);values=List.copyOf(values);}
    }
    public NamedLogReadReport {
        reads=List.copyOf(reads);
        if(reads.isEmpty() || reads.stream().map(Read::witness).distinct().count()!=reads.size())throw new IllegalArgumentException("empty or duplicate named read report");
    }
    public Read read(String witness){return reads.stream().filter(r->r.witness().equals(witness)).findFirst().orElseThrow(()->new AssertionEvidenceException("missing client read for "+witness));}
    /** Evaluate each declared comparison using complete, scoped, independent backend evidence. */
    public List<AssertionResult> compare(Evidence evidence){
        var results=new ArrayList<AssertionResult>();
        for(var r:reads){
            var snapshot=evidence.witness(r.witness());
            if(!(snapshot.query() instanceof StateQuery.LogRead query) || !query.partition().equals(r.partition()) || query.isolation()!=r.isolation() || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.LogValue log) || !log.complete() || log.records().size()>query.maxRecords())throw new AssertionEvidenceException("missing complete scoped log witness "+r.witness());
            var actual=new ArrayList<String>();long offset=log.logStart()-1;
            for(var record:log.records()){
                if(record.offset()<=offset || record.offset()>=log.end() || record.value()==null)throw new AssertionEvidenceException("invalid record in witness "+r.witness());
                offset=record.offset();var bytes=record.value();var value=new String(bytes,StandardCharsets.UTF_8);
                if(!Arrays.equals(bytes,value.getBytes(StandardCharsets.UTF_8)))throw new AssertionEvidenceException("invalid UTF-8 in witness "+r.witness());
                actual.add(value);
            }
            var name="client read agrees with "+r.witness();results.add(actual.equals(r.values())?AssertionResult.pass(name):AssertionResult.fail(name,"client read differs from independent complete log"));
        }
        return List.copyOf(results);
    }
}
