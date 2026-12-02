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

import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.runners.AppliedPTransform;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Translates a {@link PTransform} into Flink {@link DataStream} operations when the Flink runner
 * translates a streaming pipeline (non-portable). Registered for a transform URN through a {@link
 * FlinkStreamingTransformTranslatorRegistrar}.
 *
 * <p>This lets a pipeline use Flink-native operators, for example a Flink {@code Source}, for a
 * transform of its own. The transform needs a URN, registered with a {@link
 * org.apache.beam.sdk.util.construction.TransformPayloadTranslatorRegistrar}; the runner looks up
 * the translator by that URN. A composite transform with a registered translator is translated as a
 * whole, without translating its expansion, so the same pipeline still runs on other runners.
 *
 * <p>Elements of the output {@link DataStream} must be {@link WindowedValue WindowedValues} of the
 * output {@link PCollection}'s element type, with the type information from {@link
 * Context#getTypeInfo}.
 *
 * <p>This is an extension point for advanced users. It is not a stable API and may change between
 * releases.
 *
 * @param <TransformT> the type of transform this translator translates
 */
public interface FlinkStreamingTransformTranslator<TransformT extends PTransform<?, ?>> {

  /** Translates {@code transform}, setting the {@link DataStream} of each of its outputs. */
  void translate(TransformT transform, Context context);

  /**
   * Whether this translator can translate {@code transform}. If not, a composite transform is
   * expanded and its parts are translated instead; a primitive transform fails the translation.
   */
  default boolean canTranslate(TransformT transform, Context context) {
    return true;
  }

  /** What a {@link FlinkStreamingTransformTranslator} can see and set during translation. */
  interface Context {
    /** The environment the pipeline is translated into. */
    StreamExecutionEnvironment getExecutionEnvironment();

    PipelineOptions getPipelineOptions();

    /** The application of the transform being translated. */
    AppliedPTransform<?, ?, ?> getCurrentTransform();

    /** The single main input of the transform being translated. */
    <T extends PValue> T getInput(PTransform<T, ?> transform);

    /** The single output of the transform being translated. */
    <T extends PValue> T getOutput(PTransform<?, T> transform);

    /** The {@link DataStream} already translated for {@code value}, an input of the transform. */
    <T> DataStream<T> getInputDataStream(PValue value);

    /** Sets the {@link DataStream} for {@code value}, an output of the transform. */
    void setOutputDataStream(PValue value, DataStream<?> dataStream);

    /**
     * The Flink type information of the {@link WindowedValue WindowedValues} of {@code collection}.
     */
    <T> TypeInformation<WindowedValue<T>> getTypeInfo(PCollection<T> collection);
  }
}
