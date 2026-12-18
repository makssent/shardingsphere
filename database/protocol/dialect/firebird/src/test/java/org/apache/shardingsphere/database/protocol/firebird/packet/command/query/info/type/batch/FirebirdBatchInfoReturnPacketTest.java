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

package org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.type.batch;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch.FirebirdBatchBlobs;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch.FirebirdBatchStatement;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.FirebirdInfoPacket;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.type.common.FirebirdCommonInfoPacketType;
import org.apache.shardingsphere.database.protocol.firebird.payload.FirebirdPacketPayload;
import org.apache.shardingsphere.database.protocol.packet.DatabasePacket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class FirebirdBatchInfoReturnPacketTest {
    
    private final ByteBuf actual = Unpooled.buffer();
    
    private final FirebirdBatchStatement statement = new FirebirdBatchStatement(10, Collections.emptyList(), 1024L);
    
    @Test
    void assertWriteBatchLayout() {
        FirebirdInfoPacket request = new FirebirdInfoPacket(10, 0, 64);
        request.getInfoItems().addAll(Arrays.asList(FirebirdBatchInfoPacketType.BLOB_ALIGNMENT, FirebirdBatchInfoPacketType.BUFFER_BYTES_SIZE, FirebirdBatchInfoPacketType.BLOB_HEADER,
                FirebirdBatchInfoPacketType.BLOBS_BYTES_SIZE, FirebirdCommonInfoPacketType.END));
        DatabasePacket packet = new FirebirdBatchInfoReturnPacket(request, statement);
        packet.write(new FirebirdPacketPayload(actual, StandardCharsets.UTF_8));
        assertThat(ByteBufUtil.hexDump(actual), is("0d0400040000000a0400000400000e04001000000001"));
    }
    
    @Test
    void assertWriteUsageWithLength() {
        FirebirdInfoPacket request = new FirebirdInfoPacket(10, 0, 64);
        request.getInfoItems().addAll(Arrays.asList(FirebirdCommonInfoPacketType.LENGTH, FirebirdBatchInfoPacketType.DATA_BYTES_SIZE, FirebirdBatchInfoPacketType.BLOBS_BYTES_SIZE));
        FirebirdBatchStatement batch = mock(FirebirdBatchStatement.class);
        FirebirdBatchBlobs blobs = mock(FirebirdBatchBlobs.class);
        when(batch.getBlobs()).thenReturn(blobs);
        when(blobs.getSize()).thenReturn(32L);
        when(batch.getParameterValues()).thenReturn(Collections.singletonList(Collections.singletonList(null)));
        when(batch.getAlignedMessageLength()).thenReturn(12);
        DatabasePacket packet = new FirebirdBatchInfoReturnPacket(request, batch);
        packet.write(new FirebirdPacketPayload(actual, StandardCharsets.UTF_8));
        assertThat(ByteBufUtil.hexDump(actual), is("0b04000c0000000c04002000000001"));
    }
    
    @ParameterizedTest(name = "{0}")
    @CsvSource({"0, ''", "1, 02", "2, 0201", "7, 0201", "8, 0d04000400000001"})
    void assertWriteWithLimitedSpace(final int limit, final String expected) {
        FirebirdInfoPacket request = new FirebirdInfoPacket(10, 0, limit);
        request.getInfoItems().addAll(Arrays.asList(FirebirdCommonInfoPacketType.LENGTH, FirebirdBatchInfoPacketType.BLOB_ALIGNMENT));
        DatabasePacket packet = new FirebirdBatchInfoReturnPacket(request, statement);
        packet.write(new FirebirdPacketPayload(actual, StandardCharsets.UTF_8));
        assertThat(ByteBufUtil.hexDump(actual), is(expected));
    }
}
