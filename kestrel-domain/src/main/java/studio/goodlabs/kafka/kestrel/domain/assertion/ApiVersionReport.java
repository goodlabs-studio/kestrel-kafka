// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Observed selected-target ranges, not backend capability declarations. */
public record ApiVersionReport(List<Probe> probes) implements WorkloadObservations {
    public record Range(int api,int minimum,int maximum){public Range{if(api<0||api>Short.MAX_VALUE||minimum<0||maximum<minimum||maximum>Short.MAX_VALUE)throw new IllegalArgumentException("invalid API range");}}
    public record Probe(String actor,int ordinal,List<Range> ranges){public Probe{ranges=List.copyOf(ranges);if(actor.isBlank()||ordinal<1||ordinal>256||ranges.isEmpty()||ranges.stream().map(Range::api).distinct().count()!=ranges.size())throw new IllegalArgumentException("invalid API probe");}}
    public ApiVersionReport{probes=List.copyOf(probes);if(probes.isEmpty()||probes.stream().map(Probe::ordinal).distinct().count()!=probes.size())throw new IllegalArgumentException("invalid API probes");}
    public Probe probe(String actor,int ordinal){return probes.stream().filter(p->p.actor().equals(actor)&&p.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing ApiVersions probe"));}
}
