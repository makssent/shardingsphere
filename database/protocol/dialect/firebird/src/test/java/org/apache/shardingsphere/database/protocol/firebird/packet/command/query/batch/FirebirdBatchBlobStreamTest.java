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
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.apache.shardingsphere.database.exception.core.exception.protocol.DatabaseProtocolException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.stream.Stream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FirebirdBatchBlobStreamTest {
    
    private final FirebirdBatchBlobStream stream = new FirebirdBatchBlobStream();
    
    @Test
    void assertGetLengthWithSplitBpbAndFragmentedSegment() {
        ByteBuf first = Unpooled.buffer().writeInt(105).writeInt(1).writeInt(20).writeLong(10).writeInt(13).writeInt(7).writeInt(0x01010101);
        assertThat(stream.getLength(first), is(32));
        ByteBuf second = Unpooled.buffer().writeInt(105).writeInt(1).writeInt(8).writeMedium(0x030100).writeInt(3).writeByte(1);
        assertThrows(IndexOutOfBoundsException.class, () -> stream.getLength(second.duplicate()));
        second.writeByte(2);
        assertThat(stream.getLength(second), is(21));
        ByteBuf last = Unpooled.buffer().writeInt(105).writeInt(1).writeInt(4).writeByte(3).writeInt(110);
        assertThat(stream.getLength(last), is(13));
        assertThat(last.readInt(), is(110));
    }
    
    @Test
    void assertGetLengthWithSegmentedContinuationOfRawBlob() {
        stream.setDefaultBpb(Unpooled.wrappedBuffer(new byte[]{1}));
        ByteBuf data = Unpooled.buffer().writeInt(105).writeInt(1).writeInt(48).writeLong(1).writeInt(5).writeInt(4).writeInt(0x01030101).writeByte(1);
        data.writeLong(0).writeInt(7).writeInt(0).writeInt(1).writeByte(2).writeInt(1).writeByte(3).writeInt(110);
        assertThat(stream.getLength(data), is(59));
        assertThat(data.readInt(), is(110));
    }
    
    @Test
    void assertResetAfterIncompleteBlob() {
        stream.setDefaultBpb(Unpooled.wrappedBuffer(new byte[]{1, 3, 1, 0}));
        stream.getLength(Unpooled.buffer().writeInt(105).writeInt(1).writeInt(20).writeLong(1).writeInt(10).writeInt(0).writeInt(8).writeShort(1));
        stream.reset();
        ByteBuf next = Unpooled.buffer().writeInt(105).writeInt(1).writeInt(20).writeLong(2).writeInt(2).writeInt(0).writeInt(0);
        assertThat(stream.getLength(next), is(32));
    }
    
    @Test
    void assertGetLengthWithDeferredHeader() {
        ByteBuf input = Unpooled.buffer().writeInt(105).writeInt(1).writeInt(28).writeLong(11).writeLong(0).writeInt(110);
        assertThat(stream.getLength(input), is(28));
        assertThat(input.readInt(), is(110));
    }
    
    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidFrames")
    void assertGetLengthWithInvalidStream(final String name, final ByteBuf data) {
        assertThrows(DatabaseProtocolException.class, () -> stream.getLength(data));
    }
    
    private static Stream<Arguments> invalidFrames() {
        return Stream.of(
                Arguments.of("negative_length", Unpooled.buffer().writeInt(105).writeInt(1).writeInt(-4)),
                Arguments.of("unaligned_length", Unpooled.buffer().writeInt(105).writeInt(1).writeInt(17)),
                Arguments.of("negative_bpb", Unpooled.buffer().writeInt(105).writeInt(1).writeInt(16).writeLong(4).writeInt(4).writeInt(-1)),
                Arguments.of("oversized_bpb", Unpooled.buffer().writeInt(105).writeInt(1).writeInt(16).writeLong(4).writeInt(65536).writeInt(65536)),
                Arguments.of("bpb_exceeds_blob", Unpooled.buffer().writeInt(105).writeInt(1).writeInt(16).writeLong(4).writeInt(4).writeInt(5)));
    }
    
    @ParameterizedTest(name = "{0}")
    @ValueSource(ints = {-1, 2, 65536})
    void assertGetLengthWithInvalidSegment(final int length) {
        stream.setDefaultBpb(Unpooled.wrappedBuffer(new byte[]{1}));
        ByteBuf data = Unpooled.buffer().writeInt(105).writeInt(1).writeInt(20).writeLong(10).writeInt(3).writeInt(0).writeInt(length);
        assertThrows(DatabaseProtocolException.class, () -> stream.getLength(data));
    }
    
    @ParameterizedTest(name = "BPB [{0}]")
    @ValueSource(strings = {"", "02", "0103", "01030201", "010300"})
    void assertSetDefaultBpbWithInvalidBuffer(final String hex) {
        ByteBuf data = Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump(hex));
        assertThrows(DatabaseProtocolException.class, () -> stream.setDefaultBpb(data));
    }
}
