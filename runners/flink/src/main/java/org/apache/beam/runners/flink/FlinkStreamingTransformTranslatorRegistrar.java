/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.runners.flink;

import java.util.Map;

/**
 * Registers {@link FlinkStreamingTransformTranslator FlinkStreamingTransformTranslators} with the
 * Flink runner, keyed by transform URN. Implementations are found with {@link
 * java.util.ServiceLoader}, for example by annotating them with
 * {@code @AutoService(FlinkStreamingTransformTranslatorRegistrar.class)}.
 *
 * <p>Registered translators can only add URNs: registering a URN the runner already translates, or
 * one another registrar registers, fails translation.
 *
 * <p>This is an extension point for advanced users. It is not a stable API and may change between
 * releases.
 */
public interface FlinkStreamingTransformTranslatorRegistrar {
  /** The translators to register, keyed by the URN of the transforms they translate. */
  Map<String, FlinkStreamingTransformTranslator<?>> getTransformTranslators();
}
