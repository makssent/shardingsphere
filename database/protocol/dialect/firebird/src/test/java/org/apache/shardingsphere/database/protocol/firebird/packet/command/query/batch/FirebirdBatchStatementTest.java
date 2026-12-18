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
import org.apache.shardingsphere.database.exception.firebird.exception.protocol.InvalidSegstrIdException;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.FirebirdCommandPacketType;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.FirebirdBinaryColumnType;
import org.apache.shardingsphere.database.protocol.firebird.payload.FirebirdPacketPayload;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FirebirdBatchStatementTest {
    
    @Test
    void assertAddParameterValues() {
        FirebirdBatchStatement batchStatement = new FirebirdBatchStatement(32);
        batchStatement.addParameterValues(Arrays.asList("foo", 1L));
        assertThat(batchStatement.getStatementHandle(), is(32));
        assertFalse(batchStatement.isRecordCounts());
        assertFalse(batchStatement.isMultiError());
        assertThat(batchStatement.getParameterValues().size(), is(1));
        assertThat(batchStatement.getParameterValues().get(0), is(Arrays.asList("foo", 1L)));
    }
    
    @Test
    void assertCreateWithRecordCounts() {
        FirebirdBatchStatement batchStatement = new FirebirdBatchStatement(32, Collections.emptyList(), 1024L, true, false);
        assertTrue(batchStatement.isRecordCounts());
        assertFalse(batchStatement.isMultiError());
        assertThat(batchStatement.getBufferSize(), is(1024L));
    }
    
    @Test
    void assertCreateWithMultiError() {
        FirebirdBatchStatement batchStatement = new FirebirdBatchStatement(32, Collections.emptyList(), 1024L, false, true);
        assertTrue(batchStatement.isMultiError());
        assertFalse(batchStatement.isRecordCounts());
    }
    
    @Test
    void assertResetWithBlobStreaming() {
        FirebirdBatchStatement statement = new FirebirdBatchStatement(100, Collections.singletonList(new FirebirdBatchColumnDescriptor(FirebirdBinaryColumnType.BLOB, 8, 0, 0)), 32L);
        statement.enableBlobStreaming();
        ByteBuf data = Unpooled.buffer().writeInt(105).writeInt(100).writeInt(20).writeLong(20).writeInt(8).writeLong(0);
        new FirebirdBatchBlobCommandPacket(FirebirdCommandPacketType.BATCH_BLOB_STREAM, new FirebirdPacketPayload(data, StandardCharsets.UTF_8)).applyTo(statement);
        statement.reset();
        FirebirdBatchBlobs actual = statement.getBlobs();
        assertThat(actual.getSize(), is(0L));
        actual.checkComplete();
        assertThrows(InvalidSegstrIdException.class, () -> actual.createResolver(id -> new byte[0]).apply(20));
    }
    
    @Test
    void assertReset() {
        FirebirdBatchStatement batchStatement = new FirebirdBatchStatement(100);
        batchStatement.addParameterValues(Collections.singletonList("foo"));
        batchStatement.addSize(10L);
        batchStatement.reset();
        assertTrue(batchStatement.getParameterValues().isEmpty());
        assertThat(batchStatement.getAccumulatedSize(), is(0L));
    }
}
