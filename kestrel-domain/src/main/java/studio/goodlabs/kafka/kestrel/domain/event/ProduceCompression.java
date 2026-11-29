// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The compression codec of every record batch a Produce carried, read from each batch's own header and never
 * inferred (ADR-0006, amendment of #56). The codec is the number the batch holds in the low three bits of its
 * attributes (0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd), reported as it is; another value is reported as it is too.
 * A partition's records can hold several batches and each is listed in wire order with the partition it was
 * addressed to, so a request that mixes codecs shows each.
 *
 * <p>Only a request whose every batch can be read reports it: a message set older than version 2, a batch whose
 * declared length does not fit the bytes present, or no batch at all has no readable codec, and the request reports
 * none (absent, never "uncompressed"). {@code truncated} says the list was cut to keep the event within its bound;
 * it is then a prefix and {@link #completeBatches()} is empty.
 */
public record ProduceCompression(List<BatchCodec> batches, boolean truncated) {

    /** The codec of a batch that is not compressed. */
    public static final int NONE = 0;

    public static final int GZIP = 1;
    public static final int SNAPPY = 2;
    public static final int LZ4 = 3;
    public static final int ZSTD = 4;

    public ProduceCompression {
        batches = List.copyOf(batches);
    }

    /** The batches, only if the list is complete; empty means "cannot decide", never "none". */
    public Optional<List<BatchCodec>> completeBatches() {
        return truncated ? Optional.empty() : Optional.of(batches);
    }

    /** One record batch of a Produce: where it was addressed and the codec its header declares. */
    public record BatchCodec(PartitionReference partition, int codec) {
        public BatchCodec {
            Objects.requireNonNull(partition, "partition");
            if (codec < 0 || codec > 7) {
                throw new IllegalArgumentException("a codec is three bits of the batch attributes: " + codec);
            }
        }
    }
}
