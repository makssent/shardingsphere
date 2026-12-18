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
import io.netty.buffer.Unpooled;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.FirebirdInfoPacket;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.type.common.FirebirdCommonInfoPacketType;
import org.apache.shardingsphere.database.protocol.firebird.payload.FirebirdPacketPayload;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class FirebirdBatchInfoPacketTypeTest {
    
    @Test
    void assertCreatePacket() {
        ByteBuf data = Unpooled.buffer().writeInt(111).writeInt(2).writeInt(0).writeInt(4).writeInt(0x0D0A0E01).writeInt(64);
        FirebirdInfoPacket actual = FirebirdBatchInfoPacketType.createPacket(new FirebirdPacketPayload(data, StandardCharsets.UTF_8));
        assertThat(actual.getInfoItems().get(0), is(FirebirdBatchInfoPacketType.BLOB_ALIGNMENT));
        assertThat(actual.getInfoItems().get(1), is(FirebirdBatchInfoPacketType.BUFFER_BYTES_SIZE));
        assertThat(actual.getInfoItems().get(2), is(FirebirdBatchInfoPacketType.BLOB_HEADER));
        assertThat(actual.getInfoItems().get(3), is(FirebirdCommonInfoPacketType.END));
    }
}
