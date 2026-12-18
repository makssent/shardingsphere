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

import lombok.RequiredArgsConstructor;
import org.apache.shardingsphere.database.protocol.firebird.packet.FirebirdPacket;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch.FirebirdBatchBlobStream;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch.FirebirdBatchStatement;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.FirebirdInfoPacket;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.FirebirdInfoPacketType;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.type.common.FirebirdCommonInfoPacketType;
import org.apache.shardingsphere.database.protocol.firebird.payload.FirebirdPacketPayload;
import org.apache.shardingsphere.infra.annotation.HighFrequencyInvocation;

/**
 * Firebird batch information response.
 */
@RequiredArgsConstructor
public final class FirebirdBatchInfoReturnPacket extends FirebirdPacket {
    
    private static final int ITEM_SIZE = 1 + Short.BYTES + Integer.BYTES;
    
    private final FirebirdInfoPacket request;
    
    private final FirebirdBatchStatement statement;
    
    @Override
    @HighFrequencyInvocation
    protected void write(final FirebirdPacketPayload payload) {
        int available = request.getMaxLength();
        if (available < 1) {
            return;
        }
        for (FirebirdInfoPacketType each : request.getInfoItems()) {
            if (FirebirdCommonInfoPacketType.END == each) {
                break;
            }
            if (each.isCommon()) {
                continue;
            }
            int value = getValue((FirebirdBatchInfoPacketType) each);
            if (FirebirdBatchInfoPacketType.BLOBS_BYTES_SIZE == each && 0 == value) {
                continue;
            }
            if (available <= ITEM_SIZE) {
                payload.writeInt1(FirebirdCommonInfoPacketType.TRUNCATED.getCode());
                if (available > 1) {
                    payload.writeInt1(FirebirdCommonInfoPacketType.END.getCode());
                }
                return;
            }
            writeItem(payload, each, value);
            available -= ITEM_SIZE;
        }
        payload.writeInt1(FirebirdCommonInfoPacketType.END.getCode());
    }
    
    private int getValue(final FirebirdBatchInfoPacketType type) {
        switch (type) {
            case BLOB_ALIGNMENT:
                return FirebirdBatchBlobStream.ALIGNMENT;
            case BLOB_HEADER:
                return FirebirdBatchBlobStream.HEADER_SIZE;
            case BUFFER_BYTES_SIZE:
                return (int) statement.getBufferSize();
            case DATA_BYTES_SIZE:
                return statement.getParameterValues().size() * statement.getAlignedMessageLength();
            default:
                return null == statement.getBlobs() ? 0 : (int) statement.getBlobs().getSize();
        }
    }
    
    private void writeItem(final FirebirdPacketPayload payload, final FirebirdInfoPacketType type, final int value) {
        payload.writeInt1(type.getCode());
        payload.writeInt2LE(Integer.BYTES);
        payload.writeInt4LE(value);
    }
}
