/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.shardingsphere.database.exception.core.exception.protocol.DatabaseProtocolException;
import org.apache.shardingsphere.infra.annotation.HighFrequencyInvocation;
import org.apache.shardingsphere.infra.exception.ShardingSpherePreconditions;
import org.firebirdsql.jaybird.fb.constants.BpbItems;
import org.jspecify.annotations.Nullable;

/**
 * Firebird batch BLOB stream decoder.
 */
@HighFrequencyInvocation
public final class FirebirdBatchBlobStream {
    
    public static final int ALIGNMENT = 4;
    
    public static final int HEADER_SIZE = 16;
    
    private static final byte[] EMPTY_BPB = new byte[0];
    
    private boolean defaultSegmented;
    
    private boolean wireSegmented;
    
    private boolean blobSegmented;
    
    private int remaining;
    
    private int segmentRemaining;
    
    private byte[] bpb = EMPTY_BPB;
    
    private int bpbOffset;
    
    /**
     * Set the default BLOB format.
     *
     * @param buffer BLOB parameter buffer
     */
    public void setDefaultBpb(final ByteBuf buffer) {
        defaultSegmented = isSegmented(buffer);
    }
    
    private boolean isSegmented(final ByteBuf buffer) {
        ShardingSpherePreconditions.checkState(buffer.isReadable() && BpbItems.isc_bpb_version1 == buffer.readUnsignedByte(),
                () -> new DatabaseProtocolException("Invalid batch BLOB parameter version"));
        while (buffer.isReadable()) {
            ShardingSpherePreconditions.checkState(buffer.readableBytes() >= 2, () -> new DatabaseProtocolException("Incomplete batch BLOB parameter"));
            int tag = buffer.readUnsignedByte();
            int length = buffer.readUnsignedByte();
            ShardingSpherePreconditions.checkState(length <= buffer.readableBytes(), () -> new DatabaseProtocolException("Invalid batch BLOB parameter length"));
            if (BpbItems.isc_bpb_type == tag) {
                ShardingSpherePreconditions.checkState(length > 0, () -> new DatabaseProtocolException("Missing batch BLOB type"));
                return 0 == (buffer.readUnsignedByte() & BpbItems.TypeValues.isc_bpb_type_stream);
            }
            buffer.skipBytes(length);
        }
        return true;
    }
    
    /**
     * Read a complete frame without collecting BLOB data.
     *
     * @param packet wire packet including the operation and statement handle
     * @return packet length in bytes
     */
    public int getLength(final ByteBuf packet) {
        int start = packet.readerIndex();
        packet.skipBytes(8);
        FirebirdBatchBlobStream next = new FirebirdBatchBlobStream();
        next.copyFrom(this);
        next.read(packet, null);
        copyFrom(next);
        return packet.readerIndex() - start;
    }
    
    private void copyFrom(final FirebirdBatchBlobStream source) {
        defaultSegmented = source.defaultSegmented;
        wireSegmented = source.wireSegmented;
        blobSegmented = source.blobSegmented;
        remaining = source.remaining;
        segmentRemaining = source.segmentRemaining;
        bpb = source.bpb;
        bpbOffset = source.bpbOffset;
    }
    
    int getDataLength(final ByteBuf data) {
        FirebirdBatchBlobStream next = new FirebirdBatchBlobStream();
        next.copyFrom(this);
        return next.read(data.duplicate(), null);
    }
    
    int read(final ByteBuf data, @Nullable final FirebirdBatchBlobs blobs) {
        int length = data.readInt();
        ShardingSpherePreconditions.checkState(length >= 0 && 0 == length % ALIGNMENT, () -> new DatabaseProtocolException("Invalid batch BLOB stream length"));
        int available = length;
        while (available > 0) {
            if (0 == remaining) {
                available -= available % ALIGNMENT;
                if (available < HEADER_SIZE) {
                    break;
                }
                readHeader(data, blobs);
                available -= HEADER_SIZE;
            } else if (bpbOffset < bpb.length) {
                available -= readBpb(data, available);
            } else {
                available -= readData(data, available, blobs);
            }
        }
        return length - available;
    }
    
    private void readHeader(final ByteBuf data, @Nullable final FirebirdBatchBlobs blobs) {
        long id = data.readLong();
        int blobLength = data.readInt();
        int bpbLength = data.readInt();
        ShardingSpherePreconditions.checkState(bpbLength >= 0 && bpbLength <= blobLength && bpbLength <= 65535, () -> new DatabaseProtocolException("Invalid batch BLOB header"));
        if (null != blobs) {
            blobs.start(id, bpbLength);
        }
        remaining = blobLength;
        wireSegmented = defaultSegmented;
        if (0 != id) {
            blobSegmented = defaultSegmented;
        }
        if (bpbLength > 0) {
            bpb = new byte[bpbLength];
            bpbOffset = 0;
        }
    }
    
    private int readBpb(final ByteBuf data, final int available) {
        int result = Math.min(available, bpb.length - bpbOffset);
        data.readBytes(bpb, bpbOffset, result);
        bpbOffset += result;
        remaining -= result;
        if (bpbOffset == bpb.length) {
            wireSegmented = isSegmented(Unpooled.wrappedBuffer(bpb));
            blobSegmented = wireSegmented;
            bpb = EMPTY_BPB;
            bpbOffset = 0;
        }
        return result;
    }
    
    private int readData(final ByteBuf data, final int available, @Nullable final FirebirdBatchBlobs blobs) {
        boolean segmented = wireSegmented || blobSegmented;
        if (segmented && 0 == segmentRemaining) {
            return readSegmentHeader(data, available, blobs);
        }
        int result = Math.min(available, segmented ? segmentRemaining : remaining);
        ByteBuf chunk = data.readSlice(result);
        if (null != blobs) {
            blobs.append(chunk);
        }
        remaining -= result;
        if (segmented) {
            segmentRemaining -= result;
        }
        return result;
    }
    
    private int readSegmentHeader(final ByteBuf data, final int available, @Nullable final FirebirdBatchBlobs blobs) {
        if (0 != available % 2) {
            if (!wireSegmented) {
                data.skipBytes(1);
            } else if (!blobSegmented && null != blobs) {
                blobs.append(0);
            }
            remaining--;
            return 1;
        }
        segmentRemaining = wireSegmented ? data.readInt() : data.readUnsignedShortLE();
        remaining -= Short.BYTES;
        ShardingSpherePreconditions.checkState(segmentRemaining >= 0 && segmentRemaining <= 65535 && segmentRemaining <= remaining, () -> new DatabaseProtocolException("Invalid batch BLOB segment"));
        if (!blobSegmented && null != blobs) {
            blobs.append(segmentRemaining);
            blobs.append(segmentRemaining >>> Byte.SIZE);
        }
        return Short.BYTES;
    }
    
    boolean isComplete() {
        return 0 == remaining;
    }
    
    /**
     * Reset stream position while retaining the default BLOB format.
     */
    public void reset() {
        wireSegmented = defaultSegmented;
        blobSegmented = defaultSegmented;
        remaining = 0;
        segmentRemaining = 0;
        bpb = EMPTY_BPB;
        bpbOffset = 0;
    }
}
