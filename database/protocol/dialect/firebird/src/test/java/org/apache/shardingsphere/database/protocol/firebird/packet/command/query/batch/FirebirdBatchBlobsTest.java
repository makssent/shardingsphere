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
import org.apache.shardingsphere.database.exception.firebird.exception.protocol.InvalidSegstrIdException;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.FirebirdCommandPacketType;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.FirebirdBinaryColumnType;
import org.apache.shardingsphere.database.protocol.firebird.payload.FirebirdPacketPayload;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.function.LongFunction;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FirebirdBatchBlobsTest {
    
    private final FirebirdBatchStatement statement = new FirebirdBatchStatement(10, Collections.singletonList(new FirebirdBatchColumnDescriptor(FirebirdBinaryColumnType.BLOB, 8, 0, 0)), 128L);
    
    @BeforeEach
    void setUp() {
        statement.enableBlobStreaming();
    }
    
    @Test
    void assertCreateResolverWithSingleUseIdentifiers() {
        packet(FirebirdCommandPacketType.BATCH_REGBLOB, Unpooled.buffer().writeInt(104).writeInt(10).writeLong(9).writeLong(2)).applyTo(statement);
        LongFunction<byte[]> actual = statement.getBlobs().createResolver(id -> new byte[]{(byte) id});
        assertThat(actual.apply(2), is(new byte[]{9}));
        assertThrows(InvalidSegstrIdException.class, () -> actual.apply(2));
        assertThrows(InvalidSegstrIdException.class, () -> actual.apply(9));
        assertThat(actual.apply(0), is(new byte[]{0}));
        assertThat(statement.getBlobs().createResolver(id -> new byte[]{(byte) id}).apply(2), is(new byte[]{9}));
    }
    
    private FirebirdBatchBlobCommandPacket packet(final FirebirdCommandPacketType type, final ByteBuf data) {
        return new FirebirdBatchBlobCommandPacket(type, new FirebirdPacketPayload(data, StandardCharsets.UTF_8));
    }
    
    @Test
    void assertCreateResolverAfterRejectedDuplicate() {
        ByteBuf first = Unpooled.buffer().writeInt(105).writeInt(10).writeInt(20).writeLong(1).writeInt(4).writeInt(0).writeInt(0x01020304);
        packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, first).applyTo(statement);
        ByteBuf data = Unpooled.buffer().writeInt(105).writeInt(10).writeInt(32).writeLong(1).writeInt(16).writeInt(0).writeZero(16);
        FirebirdBatchBlobCommandPacket duplicate = packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, data);
        assertThrows(DatabaseProtocolException.class, () -> duplicate.applyTo(statement));
        packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, Unpooled.buffer().writeInt(105).writeInt(10).writeInt(16).writeLong(2).writeLong(0)).applyTo(statement);
        statement.getBlobs().checkComplete();
        LongFunction<byte[]> actual = statement.getBlobs().createResolver(id -> new byte[0]);
        assertThat(actual.apply(1), is(new byte[]{1, 2, 3, 4}));
        assertThat(actual.apply(2), is(new byte[0]));
    }
    
    @Test
    void assertCheckCompleteWithSplitContent() {
        ByteBuf first = Unpooled.buffer().writeInt(105).writeInt(10).writeInt(20).writeLong(1).writeInt(6).writeInt(0).writeInt(0x01020304);
        packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, first).applyTo(statement);
        FirebirdBatchBlobs actual = statement.getBlobs();
        assertThrows(DatabaseProtocolException.class, actual::checkComplete);
        packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, Unpooled.buffer().writeInt(105).writeInt(10).writeInt(4).writeShort(0x0506)).applyTo(statement);
        assertDoesNotThrow(actual::checkComplete);
        assertThat(actual.createResolver(id -> new byte[0]).apply(1), is(new byte[]{1, 2, 3, 4, 5, 6}));
    }
    
    @ParameterizedTest(name = "{0}")
    @ValueSource(longs = {0, 1, 2})
    void assertRejectInvalidRegistration(final long id) {
        packet(FirebirdCommandPacketType.BATCH_REGBLOB, Unpooled.buffer().writeInt(104).writeInt(10).writeLong(9).writeLong(1)).applyTo(statement);
        packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, Unpooled.buffer().writeInt(105).writeInt(10).writeInt(16).writeLong(2).writeLong(0)).applyTo(statement);
        FirebirdBatchBlobCommandPacket duplicate = packet(FirebirdCommandPacketType.BATCH_REGBLOB, Unpooled.buffer().writeInt(104).writeInt(10).writeLong(10).writeLong(id));
        assertThrows(DatabaseProtocolException.class, () -> duplicate.applyTo(statement));
    }
    
    @Test
    void assertRejectContinuationWithoutBlob() {
        FirebirdBatchBlobCommandPacket continuation = packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, Unpooled.buffer().writeInt(105).writeInt(10).writeInt(16).writeZero(16));
        assertThrows(DatabaseProtocolException.class, () -> continuation.applyTo(statement));
    }
    
    @Test
    void assertRejectContinuationWithBpb() {
        ByteBuf data = Unpooled.buffer().writeInt(105).writeInt(10).writeInt(36).writeLong(1).writeLong(0).writeLong(0).writeInt(1).writeInt(1).writeByte(1);
        FirebirdBatchBlobCommandPacket continuation = packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, data);
        assertThrows(DatabaseProtocolException.class, () -> continuation.applyTo(statement));
    }
    
    @Test
    void assertRejectLateDefaultBpb() {
        packet(FirebirdCommandPacketType.BATCH_BLOB_STREAM, Unpooled.buffer().writeInt(105).writeInt(10).writeInt(16).writeLong(2).writeLong(0)).applyTo(statement);
        FirebirdBatchBlobCommandPacket bpb = packet(FirebirdCommandPacketType.BATCH_SET_BPB, Unpooled.buffer().writeInt(106).writeInt(10).writeInt(1).writeByte(1).writeZero(3));
        assertThrows(DatabaseProtocolException.class, () -> bpb.applyTo(statement));
    }
}
