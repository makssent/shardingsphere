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
import org.apache.shardingsphere.database.exception.firebird.exception.protocol.BatchTooBigException;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.FirebirdCommandPacketType;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.FirebirdBinaryColumnType;
import org.apache.shardingsphere.database.protocol.firebird.payload.FirebirdPacketPayload;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FirebirdBatchBlobCommandPacketTest {
    
    private final FirebirdBatchStatement statement = new FirebirdBatchStatement(42, Collections.singletonList(new FirebirdBatchColumnDescriptor(FirebirdBinaryColumnType.BLOB, 8, 0, 0)), 64L);
    
    @Test
    void assertApplyToWithStreamAndContinuation() {
        statement.enableBlobStreaming();
        ByteBuf data = streamHeader(56).writeLong(1).writeInt(3).writeInt(0).writeMedium(0x010203);
        data.writeLong(0).writeInt(1).writeInt(0).writeByte(4).writeLong(2).writeLong(0);
        FirebirdBatchBlobCommandPacket packet = createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, data);
        packet.applyTo(statement);
        assertThat(packet.getStatementHandle(), is(42));
        assertThat(statement.getBlobs().getSize(), is(56L));
        assertThat(statement.getBlobs().createResolver(id -> new byte[0]).apply(1), is(new byte[]{1, 2, 3, 4}));
        assertThat(statement.getBlobs().createResolver(id -> new byte[]{1}).apply(2), is(new byte[0]));
    }
    
    private ByteBuf streamHeader(final int size) {
        return Unpooled.buffer().writeInt(105).writeInt(42).writeInt(size);
    }
    
    private FirebirdBatchBlobCommandPacket createPacket(final FirebirdCommandPacketType type, final ByteBuf data) {
        return new FirebirdBatchBlobCommandPacket(type, new FirebirdPacketPayload(data, StandardCharsets.UTF_8));
    }
    
    @Test
    void assertApplyToWithSegmentedDefaultAndStreamOverride() {
        statement.enableBlobStreaming();
        ByteBuf bpb = Unpooled.buffer().writeInt(106).writeInt(42).writeInt(1).writeByte(1).writeZero(3);
        createPacket(FirebirdCommandPacketType.BATCH_SET_BPB, bpb).applyTo(statement);
        ByteBuf data = streamHeader(48).writeLong(5).writeInt(7).writeInt(0).writeInt(1).writeByte(1).writeInt(1).writeByte(2);
        data.writeLong(6).writeInt(6).writeInt(4).writeInt(0x01030101).writeShort(0x0304);
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, data).applyTo(statement);
        assertThat(statement.getBlobs().createResolver(id -> new byte[0]).apply(5), is(new byte[]{1, 2}));
        assertThat(statement.getBlobs().createResolver(id -> new byte[0]).apply(6), is(new byte[]{3, 4}));
    }
    
    @Test
    void assertApplyToWithSegmentedBlobContinuedInRawStream() {
        statement.enableBlobStreaming();
        ByteBuf first = streamHeader(44).writeLong(1).writeInt(7).writeInt(4).writeInt(0x01030100).writeInt(1).writeByte(1);
        first.writeLong(0).writeInt(7).writeInt(0).writeShortLE(1).writeByte(2).writeByte(0);
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, first).applyTo(statement);
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(4).writeShortLE(1).writeByte(3)).applyTo(statement);
        assertThat(statement.getBlobs().createResolver(id -> new byte[0]).apply(1), is(new byte[]{1, 2, 3}));
    }
    
    @Test
    void assertApplyToWithRawBlobContinuedInSegmentedStream() {
        statement.enableBlobStreaming();
        ByteBuf bpb = Unpooled.buffer().writeInt(106).writeInt(42).writeInt(1).writeByte(1).writeZero(3);
        createPacket(FirebirdCommandPacketType.BATCH_SET_BPB, bpb).applyTo(statement);
        ByteBuf data = streamHeader(48).writeLong(1).writeInt(5).writeInt(4).writeInt(0x01030101).writeByte(1);
        data.writeLong(0).writeInt(7).writeInt(0).writeInt(1).writeByte(2).writeInt(1).writeByte(3);
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, data).applyTo(statement);
        assertThat(statement.getBlobs().createResolver(id -> new byte[0]).apply(1), is(new byte[]{1, 1, 0, 2, 0, 1, 0, 3}));
    }
    
    @Test
    void assertApplyToWithRegisteredBlobWithoutStreamPolicy() {
        ByteBuf data = Unpooled.buffer().writeInt(104).writeInt(42).writeLong(-51L).writeLong(11L);
        createPacket(FirebirdCommandPacketType.BATCH_REGBLOB, data).applyTo(statement);
        assertThat(statement.getBlobs().createResolver(id -> new byte[]{(byte) id}).apply(11), is(new byte[]{-51}));
        assertThat(statement.getBlobs().createResolver(id -> new byte[]{(byte) id}).apply(9), is(new byte[]{9}));
    }
    
    @Test
    void assertApplyToWithoutBlobPolicy() {
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(0)).applyTo(statement);
        FirebirdBatchBlobCommandPacket packet = createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(16).writeLong(2).writeLong(0));
        assertThrows(DatabaseProtocolException.class, () -> packet.applyTo(statement));
    }
    
    @Test
    void assertApplyToWithoutBlobColumn() {
        FirebirdBatchStatement batch = new FirebirdBatchStatement(42, Collections.singletonList(new FirebirdBatchColumnDescriptor(FirebirdBinaryColumnType.LONG, 4, 0, 0)), 64L);
        batch.enableBlobStreaming();
        FirebirdBatchBlobCommandPacket registration = createPacket(FirebirdCommandPacketType.BATCH_REGBLOB, Unpooled.buffer().writeInt(104).writeInt(42).writeLong(51L).writeLong(11L));
        assertThrows(DatabaseProtocolException.class, () -> registration.applyTo(batch));
        FirebirdBatchBlobCommandPacket stream = createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(16).writeLong(2).writeLong(0));
        assertThrows(DatabaseProtocolException.class, () -> stream.applyTo(batch));
    }
    
    @Test
    void assertApplyToWithDeferredHeaderAtBufferLimit() {
        statement.enableBlobStreaming();
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(60).writeLong(1).writeInt(32).writeInt(0).writeZero(32)).applyTo(statement);
        assertThat(statement.getBlobs().getSize(), is(48L));
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(28).writeLong(2).writeLong(0)).applyTo(statement);
        assertThat(statement.getBlobs().getSize(), is(64L));
    }
    
    @Test
    void assertApplyToWithDuplicateIdAfterBufferedData() {
        statement.enableBlobStreaming();
        ByteBuf data = streamHeader(64).writeLong(1).writeInt(32).writeInt(0).writeZero(32).writeLong(1).writeLong(0);
        FirebirdBatchBlobCommandPacket duplicate = createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, data);
        assertThrows(DatabaseProtocolException.class, () -> duplicate.applyTo(statement));
        FirebirdBatchBlobCommandPacket next = createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(32).writeLong(2).writeInt(16).writeInt(0).writeZero(16));
        assertThrows(BatchTooBigException.class, () -> next.applyTo(statement));
    }
    
    @Test
    void assertApplyToWhenAccumulatedSizeExceedsBuffer() {
        statement.enableBlobStreaming();
        createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(48).writeLong(1).writeInt(32).writeInt(0).writeZero(32)).applyTo(statement);
        FirebirdBatchBlobCommandPacket packet = createPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, streamHeader(20).writeLong(2).writeInt(4).writeLong(0));
        assertThrows(BatchTooBigException.class, () -> packet.applyTo(statement));
        assertThat(statement.getBlobs().getSize(), is(48L));
    }
}
