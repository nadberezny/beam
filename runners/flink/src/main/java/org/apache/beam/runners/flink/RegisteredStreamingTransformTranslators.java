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

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkState;

import java.util.Map;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.runners.AppliedPTransform;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.util.common.ReflectHelpers;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Adds the translators of every {@link FlinkStreamingTransformTranslatorRegistrar} on the classpath
 * to the streaming translator table.
 */
@SuppressWarnings({
  "rawtypes", // the translator table is keyed by URN and holds raw translators
})
class RegisteredStreamingTransformTranslators {
  private static final Logger LOG =
      LoggerFactory.getLogger(RegisteredStreamingTransformTranslators.class);

  private RegisteredStreamingTransformTranslators() {}

  /** Adds the translators of all registrars found with {@link java.util.ServiceLoader}. */
  static void registerAll(
      Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table) {
    register(
        table,
        ReflectHelpers.loadServicesOrdered(FlinkStreamingTransformTranslatorRegistrar.class));
  }

  /**
   * Adds the translators of {@code registrars} to {@code table}. Fails if a URN is already in the
   * table, whether a built-in one or one an earlier registrar added.
   */
  static void register(
      Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table,
      Iterable<FlinkStreamingTransformTranslatorRegistrar> registrars) {
    for (FlinkStreamingTransformTranslatorRegistrar registrar : registrars) {
      for (Map.Entry<String, FlinkStreamingTransformTranslator<?>> entry :
          registrar.getTransformTranslators().entrySet()) {
        String urn = entry.getKey();
        checkState(
            !table.containsKey(urn),
            "%s registers a Flink streaming translator for %s, which already has one",
            registrar.getClass().getName(),
            urn);
        table.put(urn, new Adapter<>(entry.getValue()));
        LOG.info(
            "Registered Flink streaming translator {} for {} from {}",
            entry.getValue().getClass().getName(),
            urn,
            registrar.getClass().getName());
      }
    }
  }

  /** Runs a {@link FlinkStreamingTransformTranslator} as a built-in translator. */
  static class Adapter<TransformT extends PTransform<?, ?>>
      extends FlinkStreamingPipelineTranslator.StreamTransformTranslator<TransformT> {
    private final FlinkStreamingTransformTranslator<TransformT> delegate;

    @SuppressWarnings("unchecked")
    Adapter(FlinkStreamingTransformTranslator<?> delegate) {
      this.delegate = (FlinkStreamingTransformTranslator<TransformT>) delegate;
    }

    FlinkStreamingTransformTranslator<TransformT> getDelegate() {
      return delegate;
    }

    @Override
    void translateNode(TransformT transform, FlinkStreamingTranslationContext context) {
      delegate.translate(transform, new ContextAdapter(context));
    }

    @Override
    boolean canTranslate(TransformT transform, FlinkStreamingTranslationContext context) {
      return delegate.canTranslate(transform, new ContextAdapter(context));
    }
  }

  /** Exposes the parts of the internal translation context that registered translators use. */
  private static class ContextAdapter implements FlinkStreamingTransformTranslator.Context {
    private final FlinkStreamingTranslationContext context;

    ContextAdapter(FlinkStreamingTranslationContext context) {
      this.context = context;
    }

    @Override
    public StreamExecutionEnvironment getExecutionEnvironment() {
      return context.getExecutionEnvironment();
    }

    @Override
    public PipelineOptions getPipelineOptions() {
      return context.getPipelineOptions();
    }

    @Override
    public AppliedPTransform<?, ?, ?> getCurrentTransform() {
      return context.getCurrentTransform();
    }

    @Override
    public <T extends PValue> T getInput(PTransform<T, ?> transform) {
      return context.getInput(transform);
    }

    @Override
    public <T extends PValue> T getOutput(PTransform<?, T> transform) {
      return context.getOutput(transform);
    }

    @Override
    public <T> DataStream<T> getInputDataStream(PValue value) {
      return context.getInputDataStream(value);
    }

    @Override
    public void setOutputDataStream(PValue value, DataStream<?> dataStream) {
      context.setOutputDataStream(value, dataStream);
    }

    @Override
    public <T> TypeInformation<WindowedValue<T>> getTypeInfo(PCollection<T> collection) {
      return context.getTypeInfo(collection);
    }
  }
}
