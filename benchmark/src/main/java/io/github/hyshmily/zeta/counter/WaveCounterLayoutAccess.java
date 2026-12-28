/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.counter;

/** Exposes package-private {@link WaveCounter} layout classes to the benchmark JOL audit without reflection. */
public final class WaveCounterLayoutAccess {

  private WaveCounterLayoutAccess() {}

  public static Class<?> reservoirPad0Class() {
    return WaveCounter.ReservoirPad0.class;
  }

  public static Class<?> reservoirTableClass() {
    return WaveCounter.ReservoirTable.class;
  }

  public static Class<?> reservoirTablePadClass() {
    return WaveCounter.ReservoirTablePad.class;
  }

  public static Class<?> reservoirCycleClass() {
    return WaveCounter.ReservoirCycle.class;
  }

  public static Class<?> reservoirClass() {
    return WaveCounter.Reservoir.class;
  }

  public static Class<?> ceilsPad0Class() {
    return WaveCounter.CeilsPad0.class;
  }

  public static Class<?> ceilsWriterFieldsClass() {
    return WaveCounter.CeilsWriterFields.class;
  }

  public static Class<?> ceilsPad1Class() {
    return WaveCounter.CeilsPad1.class;
  }

  public static Class<?> ceilsClass() {
    return WaveCounter.Ceils.class;
  }

  public static Class<?> coldAdderClass() {
    return WaveCounter.ColdAdder.class;
  }
}
