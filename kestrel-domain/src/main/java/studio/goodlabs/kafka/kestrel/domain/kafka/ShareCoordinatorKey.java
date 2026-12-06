// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;

/** A logical share partition; the wire key depends on the actual topic incarnation. */
public record ShareCoordinatorKey(String group,String topic,int partition) implements Comparable<ShareCoordinatorKey> {
    public ShareCoordinatorKey {
        Objects.requireNonNull(group);Objects.requireNonNull(topic);
        if(group.isBlank()||topic.isBlank()||partition<0)throw new IllegalArgumentException("invalid share partition");
    }
    public static boolean validId(String id){return id!=null&&id.matches("[0-9a-f]{32}")&&!id.equals("00000000000000000000000000000000");}
    public String wireKey(String topicId){if(!validId(topicId))throw new IllegalArgumentException("invalid share topic UUID");return group+":"+Base64.getUrlEncoder().withoutPadding().encodeToString(HexFormat.of().parseHex(topicId))+":"+partition;}
    @Override public int compareTo(ShareCoordinatorKey other){int n=group.compareTo(other.group);if(n!=0)return n;n=topic.compareTo(other.topic);return n!=0?n:Integer.compare(partition,other.partition);}
}
