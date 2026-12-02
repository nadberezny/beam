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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import com.google.auto.service.AutoService;
import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.PTransformTranslation.TransformPayloadTranslator;
import org.apache.beam.sdk.util.construction.TransformPayloadTranslatorRegistrar;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.junit.Test;

/** Tests for {@link FlinkStreamingTransformTranslatorRegistrar}. */
@SuppressWarnings({
  "rawtypes", // the translator table holds raw translators
})
public class FlinkStreamingTransformTranslatorRegistrarTest implements Serializable {

  private static final String NATIVE_CREATE_URN = "beam:test:flink_native_create:v1";

  /**
   * Outputs "expanded" on runners without a registered translator; the registered Flink translator
   * outputs "native-1" and "native-2" from a Flink source instead.
   */
  static class NativeCreate extends PTransform<PBegin, PCollection<String>> {
    @Override
    public PCollection<String> expand(PBegin input) {
      return input.apply(Create.of("expanded"));
    }
  }

  /** Gives {@link NativeCreate} its URN. */
  @AutoService(TransformPayloadTranslatorRegistrar.class)
  public static class NativeCreatePayloadRegistrar implements TransformPayloadTranslatorRegistrar {
    @Override
    public Map<? extends Class<? extends PTransform>, ? extends TransformPayloadTranslator>
        getTransformPayloadTranslators() {
      return Collections.singletonMap(
          NativeCreate.class,
          PTransformTranslation.TransformPayloadTranslator.NotSerializable.forUrn(
              NATIVE_CREATE_URN));
    }
  }

  /** Translates {@link NativeCreate} into a Flink source. */
  static class NativeCreateTranslator implements FlinkStreamingTransformTranslator<NativeCreate> {
    @Override
    public void translate(NativeCreate transform, Context context) {
      PCollection<String> output = context.getOutput(transform);
      TypeInformation<WindowedValue<String>> typeInfo = context.getTypeInfo(output);
      DataStream<WindowedValue<String>> stream =
          context
              .getExecutionEnvironment()
              .fromSource(
                  new NumberSequenceSource(1, 2), WatermarkStrategy.noWatermarks(), "native-create")
              .map(n -> WindowedValues.valueInGlobalWindow("native-" + n), typeInfo);
      context.setOutputDataStream(output, stream);
    }
  }

  /** Registers {@link NativeCreateTranslator}. */
  @AutoService(FlinkStreamingTransformTranslatorRegistrar.class)
  public static class NativeCreateTranslatorRegistrar
      implements FlinkStreamingTransformTranslatorRegistrar {
    @Override
    public Map<String, FlinkStreamingTransformTranslator<?>> getTransformTranslators() {
      return Collections.singletonMap(NATIVE_CREATE_URN, new NativeCreateTranslator());
    }
  }

  @Test
  public void registeredTranslatorIsFoundByUrn() {
    FlinkStreamingPipelineTranslator.StreamTransformTranslator<?> translator =
        FlinkStreamingTransformTranslators.getTranslator(new NativeCreate());
    assertThat(translator, instanceOf(RegisteredStreamingTransformTranslators.Adapter.class));
    assertThat(
        ((RegisteredStreamingTransformTranslators.Adapter<?>) translator).getDelegate(),
        instanceOf(NativeCreateTranslator.class));
  }

  @Test
  public void registeredTranslatorReplacesExpansionInStreamingPipeline() {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setRunner(TestFlinkRunner.class);
    options.setStreaming(true);
    Pipeline pipeline = Pipeline.create(options);

    PCollection<String> output = pipeline.apply(new NativeCreate());

    PAssert.that(output).containsInAnyOrder("native-1", "native-2");
    pipeline.run();
  }

  @Test
  public void registeringNewUrnAddsAdapter() {
    Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table = new HashMap<>();
    NativeCreateTranslator translator = new NativeCreateTranslator();
    RegisteredStreamingTransformTranslators.register(
        table, ImmutableList.of(() -> Collections.singletonMap("beam:test:new:v1", translator)));
    assertSame(
        translator,
        ((RegisteredStreamingTransformTranslators.Adapter<?>) table.get("beam:test:new:v1"))
            .getDelegate());
  }

  @Test
  public void registeringBuiltInUrnFails() {
    Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table = new HashMap<>();
    FlinkStreamingPipelineTranslator.StreamTransformTranslator builtIn =
        new RegisteredStreamingTransformTranslators.Adapter<>(new NativeCreateTranslator());
    table.put(PTransformTranslation.PAR_DO_TRANSFORM_URN, builtIn);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                RegisteredStreamingTransformTranslators.register(
                    table,
                    ImmutableList.of(
                        () ->
                            Collections.singletonMap(
                                PTransformTranslation.PAR_DO_TRANSFORM_URN,
                                new NativeCreateTranslator()))));
    assertThat(e.getMessage(), containsString(PTransformTranslation.PAR_DO_TRANSFORM_URN));
    assertSame(builtIn, table.get(PTransformTranslation.PAR_DO_TRANSFORM_URN));
  }

  @Test
  public void registeringSameUrnTwiceFails() {
    Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table = new HashMap<>();
    FlinkStreamingTransformTranslatorRegistrar registrar =
        () -> Collections.singletonMap("beam:test:twice:v1", new NativeCreateTranslator());
    assertThrows(
        IllegalStateException.class,
        () ->
            RegisteredStreamingTransformTranslators.register(
                table, ImmutableList.of(registrar, registrar)));
  }
}
