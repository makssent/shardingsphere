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

package org.apache.shardingsphere.proxy.frontend.firebird.command.query.info;

import org.apache.shardingsphere.database.exception.firebird.exception.protocol.InvalidBatchHandleException;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch.FirebirdBatchRegistry;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch.FirebirdBatchStatement;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.FirebirdInfoPacket;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.query.info.type.batch.FirebirdBatchInfoReturnPacket;
import org.apache.shardingsphere.database.protocol.firebird.packet.generic.FirebirdGenericResponsePacket;
import org.apache.shardingsphere.database.protocol.packet.DatabasePacket;
import org.apache.shardingsphere.proxy.backend.session.ConnectionSession;
import org.apache.shardingsphere.test.infra.framework.extension.mock.AutoMockExtension;
import org.apache.shardingsphere.test.infra.framework.extension.mock.StaticMockSettings;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.isA;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.when;

@ExtendWith({MockitoExtension.class, AutoMockExtension.class})
@StaticMockSettings(FirebirdBatchRegistry.class)
class FirebirdBatchInfoExecutorTest {
    
    @Mock
    private FirebirdInfoPacket packet;
    
    @Mock
    private ConnectionSession connectionSession;
    
    @BeforeEach
    void setUp() {
        when(connectionSession.getConnectionId()).thenReturn(10);
        when(packet.getHandle()).thenReturn(42);
    }
    
    @Test
    void assertExecuteWithOpenBatch() {
        FirebirdBatchStatement statement = new FirebirdBatchStatement(42);
        when(FirebirdBatchRegistry.getInstance().getBatchStatement(10, 42)).thenReturn(statement);
        DatabasePacket actual = new FirebirdBatchInfoExecutor(packet, connectionSession).execute().iterator().next();
        assertThat(((FirebirdGenericResponsePacket) actual).getHandle(), is(42));
        assertThat(((FirebirdGenericResponsePacket) actual).getData(), isA(FirebirdBatchInfoReturnPacket.class));
    }
    
    @Test
    void assertExecuteWithInvalidHandle() {
        when(FirebirdBatchRegistry.getInstance().getBatchStatement(10, 42)).thenReturn(null);
        assertThrows(InvalidBatchHandleException.class, () -> new FirebirdBatchInfoExecutor(packet, connectionSession).execute());
    }
}
