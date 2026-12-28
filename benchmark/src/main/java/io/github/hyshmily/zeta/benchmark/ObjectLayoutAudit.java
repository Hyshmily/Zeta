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
package io.github.hyshmily.zeta.benchmark;

import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.counter.WaveCounterLayoutAccess;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeperLayoutAccess;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowLayoutAccess;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.openjdk.jol.info.ClassLayout;
import org.openjdk.jol.info.FieldLayout;
import org.openjdk.jol.vm.VM;
import org.openjdk.jol.vm.VirtualMachine;

/**
 * Prints JOL object-layout tables for Zeta's hot data structures and enforces cache-line padding
 * invariants on {@code WaveCounter.Reservoir} and {@code WaveCounter.Ceils}.
 *
 * <p>Run with {@code -Djol.magicFieldOffset=true} under both {@code -XX:+UseCompressedOops} and
 * {@code -XX:-UseCompressedOops} via {@code scripts/run_jol_audit.py}.
 */
public final class ObjectLayoutAudit {

  private static final int CACHE_LINE_BYTES = 64;

  private static final List<String> RESERVOIR_PAD0_FIELDS = rangeFields("p", 0, 15);
  private static final List<String> RESERVOIR_TABLE_PAD_FIELDS = rangeFields("t", 0, 16);
  private static final List<String> CEILS_PAD0_FIELDS = rangeFields("p", 0, 15);
  private static final List<String> CEILS_PAD1_FIELDS = rangeFields("q", 1, 16);

  private static final Set<String> RESERVOIR_TABLE_FIELDS = Set.of("map");
  private static final Set<String> RESERVOIR_CYCLE_FIELDS = Set.of("approximateSize", "state", "bounded");
  private static final Set<String> CEILS_WRITER_FIELDS = Set.of(
    "occupied",
    "keys",
    "counts",
    "tags",
    "lastKey",
    "lastSlot",
    "prevKey",
    "prevSlot",
    "size",
    "w00"
  );
  private static final Set<String> CEILS_DELIVERER_FIELDS = Set.of("resetRequested", "drained", "lock");

  private record Target(String label, Class<?> type, List<Class<?>> chain) {
    Target(String label, Class<?> type) {
      this(label, type, List.of(type));
    }
  }

  private ObjectLayoutAudit() {}

  public static void main(String[] args) {
    VirtualMachine vm = VM.current();
    List<Target> targets = List.of(
      new Target("CacheEntry", CacheEntry.class),
      new Target("HeatLease", HeatLease.class),
      new Target("HE", HE.class),
      new Target("SyncEntry", SyncEntry.class),
      new Target("WireFrame", WireFrame.class),
      new Target(
        "WaveCounter.Reservoir",
        WaveCounterLayoutAccess.reservoirClass(),
        List.of(
          WaveCounterLayoutAccess.reservoirPad0Class(),
          WaveCounterLayoutAccess.reservoirTableClass(),
          WaveCounterLayoutAccess.reservoirTablePadClass(),
          WaveCounterLayoutAccess.reservoirCycleClass(),
          WaveCounterLayoutAccess.reservoirClass()
        )
      ),
      new Target(
        "WaveCounter.Ceils",
        WaveCounterLayoutAccess.ceilsClass(),
        List.of(
          WaveCounterLayoutAccess.ceilsPad0Class(),
          WaveCounterLayoutAccess.ceilsWriterFieldsClass(),
          WaveCounterLayoutAccess.ceilsPad1Class(),
          WaveCounterLayoutAccess.ceilsClass()
        )
      ),
      new Target("WaveCounter.ColdAdder", WaveCounterLayoutAccess.coldAdderClass()),
      new Target("HeavyKeeper.Node", HeavyKeeperLayoutAccess.nodeClass()),
      new Target("SlidingWindowDetector.KeyWindow", SlidingWindowLayoutAccess.keyWindowClass()),
      new Target("KeepWarm.WarmTask", warmTaskClass())
    );

    Map<String, ClassLayout> layouts = new LinkedHashMap<>();
    for (Target target : targets) {
      layouts.put(target.label(), ClassLayout.parseClass(target.type()));
    }

    printJvmSummary(vm);
    printSummaryTable(targets, layouts);

    List<String> failures = new ArrayList<>();
    checkReservoirLayout(layouts.get("WaveCounter.Reservoir"), failures);
    checkCeilsLayout(layouts.get("WaveCounter.Ceils"), failures);

    printDetailedLayouts(targets, layouts);
    printAssertionSummary(failures);

    if (!failures.isEmpty()) {
      throw new IllegalStateException(
        "JOL layout regression audit failed (" + failures.size() + " violation(s)): " + String.join("; ", failures)
      );
    }
  }

  private static Class<?> warmTaskClass() {
    try {
      return Class.forName("io.github.hyshmily.zeta.scheduler.KeepWarm$WarmTask");
    } catch (ClassNotFoundException e) {
      throw new IllegalStateException("Missing KeepWarm.WarmTask class", e);
    }
  }

  private static void printJvmSummary(VirtualMachine vm) {
    int refSize = (int) vm.sizeOfField(Object.class.getName());
    int klassPointerSize = vm.classPointerSize();
    int headerSize = vm.objectHeaderSize();
    int alignment = vm.objectAlignment();
    int addrSize = vm.addressSize();
    String compressedOops = addrSize == 8 ? Boolean.toString(refSize == 4) : "n/a (" + (addrSize * 8) + "-bit)";

    System.out.println("### JVM Mode");
    System.out.println();
    System.out.printf("- `UseCompressedOops`: `%s`%n", compressedOops);
    System.out.printf("- Object Header Size: `%d B`%n", headerSize);
    System.out.printf("- Reference Size: `%d B`%n", refSize);
    System.out.printf("- Object Alignment: `%d B`%n", alignment);
    System.out.printf("- Address Size: `%d B`%n", addrSize);
    System.out.printf("- Class Pointer Size: `%d B`%n", klassPointerSize);
    System.out.println();
    System.out.println("```text");
    System.out.print(vm.details().stripTrailing());
    System.out.println();
    System.out.println("```");
    System.out.println();
  }

  private static void printSummaryTable(List<Target> targets, Map<String, ClassLayout> layouts) {
    System.out.println("### Summary");
    System.out.println();
    System.out.println("| Class | Instance Size (B) | Header (B) | Internal Gaps (B) | Key Offsets / Padding |");
    System.out.println("| --- | ---: | ---: | ---: | --- |");
    for (Target target : targets) {
      ClassLayout layout = layouts.get(target.label());
      String keyOffsets = summarizeOffsets(target.label(), layout);
      System.out.printf(
        "| `%s` | %d | %d | %d | %s |%n",
        target.label(),
        layout.instanceSize(),
        layout.headerSize(),
        layout.getLossesInternal(),
        keyOffsets
      );
    }
    System.out.println();
  }

  private static String summarizeOffsets(String label, ClassLayout layout) {
    if ("WaveCounter.Reservoir".equals(label)) {
      String pad0 = span(layout, WaveCounterLayoutAccess.reservoirPad0Class());
      String map = singleOffset(layout, WaveCounterLayoutAccess.reservoirTableClass(), "map");
      String tablePad = span(layout, WaveCounterLayoutAccess.reservoirTablePadClass());
      String approx = singleOffset(layout, WaveCounterLayoutAccess.reservoirCycleClass(), "approximateSize");
      String state = singleOffset(layout, WaveCounterLayoutAccess.reservoirCycleClass(), "state");
      return "pad0=" + pad0 + ", map@" + map + ", tablePad=" + tablePad + ", approx@" + approx + ", state@" + state;
    }
    if ("WaveCounter.Ceils".equals(label)) {
      String pad0 = span(layout, WaveCounterLayoutAccess.ceilsPad0Class());
      String writer = span(layout, WaveCounterLayoutAccess.ceilsWriterFieldsClass());
      String pad1 = span(layout, WaveCounterLayoutAccess.ceilsPad1Class());
      String deliverer = span(layout, WaveCounterLayoutAccess.ceilsClass());
      return "pad0=" + pad0 + ", writer=" + writer + ", pad1=" + pad1 + ", deliverer=" + deliverer;
    }

    if (layout.fields().isEmpty()) {
      return "-";
    }
    return layout
      .fields()
      .stream()
      .map(f -> f.name() + '@' + f.offset() + '(' + f.size() + ')')
      .collect(Collectors.joining(", "));
  }

  private static void printDetailedLayouts(List<Target> targets, Map<String, ClassLayout> layouts) {
    System.out.println("### Detailed Layouts");
    System.out.println();
    for (Target target : targets) {
      ClassLayout layout = layouts.get(target.label());
      System.out.printf("#### `%s`%n", target.label());
      if (target.chain().size() > 1) {
        String chainText = target
          .chain()
          .stream()
          .map(step -> step.getSimpleName() + " [" + span(layout, step) + ']')
          .collect(Collectors.joining(" -> "));
        System.out.printf("Inheritance chain: `%s`%n", chainText);
      }
      System.out.println();
      System.out.println("```text");
      System.out.print(layout.toPrintable().stripTrailing());
      System.out.println();
      System.out.println("```");
      System.out.println();
    }
  }

  private static void printAssertionSummary(List<String> failures) {
    System.out.println("### Padding & Cache-Line Assertions");
    System.out.println();
    if (failures.isEmpty()) {
      System.out.println("All padding presence and >= 64 B separation checks passed.");
    } else {
      for (String failure : failures) {
        System.out.printf("- FAIL: %s%n", failure);
      }
    }
    System.out.println();
  }

  private static void checkReservoirLayout(ClassLayout layout, List<String> failures) {
    Class<?> pad0 = WaveCounterLayoutAccess.reservoirPad0Class();
    Class<?> table = WaveCounterLayoutAccess.reservoirTableClass();
    Class<?> tablePad = WaveCounterLayoutAccess.reservoirTablePadClass();
    Class<?> cycle = WaveCounterLayoutAccess.reservoirCycleClass();

    requireFields(layout, pad0, RESERVOIR_PAD0_FIELDS, failures);
    requireFields(layout, tablePad, RESERVOIR_TABLE_PAD_FIELDS, failures);

    checkPaddedBand(
      layout,
      "Reservoir header -> ReservoirTable",
      table,
      RESERVOIR_TABLE_FIELDS,
      "ReservoirTable -> ReservoirCycle",
      cycle,
      RESERVOIR_CYCLE_FIELDS,
      failures
    );

    FieldLayout map = findField(layout, table, "map");
    FieldLayout state = findField(layout, cycle, "state");
    FieldLayout approx = findField(layout, cycle, "approximateSize");
    if (map != null && approx != null) {
      requireSeparation("Reservoir.map -> Reservoir.approximateSize", map.offset(), approx.offset(), failures);
    } else {
      failures.add("Missing field(s) for Reservoir map/approximateSize offset check");
    }
    if (map != null && state != null) {
      requireSeparation("Reservoir.map -> Reservoir.state", map.offset(), state.offset(), failures);
    } else {
      failures.add("Missing field(s) for Reservoir map/state offset check");
    }
  }

  private static void checkCeilsLayout(ClassLayout layout, List<String> failures) {
    Class<?> pad0 = WaveCounterLayoutAccess.ceilsPad0Class();
    Class<?> pad1 = WaveCounterLayoutAccess.ceilsPad1Class();
    Class<?> ceils = WaveCounterLayoutAccess.ceilsClass();
    Class<?> writer = WaveCounterLayoutAccess.ceilsWriterFieldsClass();

    requireFields(layout, pad0, CEILS_PAD0_FIELDS, failures);
    requireFields(layout, pad1, CEILS_PAD1_FIELDS, failures);

    checkPaddedBand(
      layout,
      "Ceils header -> CeilsWriterFields",
      writer,
      CEILS_WRITER_FIELDS,
      "CeilsWriterFields -> Ceils deliverer fields",
      ceils,
      CEILS_DELIVERER_FIELDS,
      failures
    );
  }

  private static void checkPaddedBand(
    ClassLayout layout,
    String headerCheck,
    Class<?> middleOwner,
    Set<String> middleFields,
    String tailCheck,
    Class<?> tailOwner,
    Set<String> tailFields,
    List<String> failures
  ) {
    long middleMin = minOffset(layout, middleOwner, middleFields);
    long middleEnd = maxEndOffset(layout, middleOwner, middleFields);
    long tailMin = minOffset(layout, tailOwner, tailFields);

    requireSeparation(headerCheck, layout.headerSize(), middleMin, failures);
    requireSeparation(tailCheck, middleEnd, tailMin, failures);
  }

  private static void requireFields(ClassLayout layout, Class<?> owner, List<String> expected, List<String> failures) {
    String ownerName = hostName(owner);
    Set<String> present = new HashSet<>();
    for (FieldLayout field : layout.fields()) {
      if (ownerName.equals(field.hostClass())) {
        present.add(field.name());
      }
    }
    for (String name : expected) {
      if (!present.contains(name)) {
        failures.add("Missing pad field " + owner.getSimpleName() + "." + name);
      }
    }
  }

  private static void requireSeparation(String label, long start, long end, List<String> failures) {
    if (start < 0L || end < 0L) {
      failures.add(label + ": field not found in ClassLayout");
      return;
    }
    long delta = end - start;
    if (delta < CACHE_LINE_BYTES) {
      failures.add(
        label +
          " separation is " +
          delta +
          " B (start=" +
          start +
          ", end=" +
          end +
          "), expected >= " +
          CACHE_LINE_BYTES +
          " B"
      );
    }
  }

  private static FieldLayout findField(ClassLayout layout, Class<?> owner, String fieldName) {
    String ownerName = hostName(owner);
    for (FieldLayout field : layout.fields()) {
      if (ownerName.equals(field.hostClass()) && fieldName.equals(field.name())) {
        return field;
      }
    }
    return null;
  }

  private static String singleOffset(ClassLayout layout, Class<?> owner, String fieldName) {
    FieldLayout field = findField(layout, owner, fieldName);
    return field == null ? "missing" : Long.toString(field.offset());
  }

  private static long minOffset(ClassLayout layout, Class<?> owner, Set<String> names) {
    String ownerName = hostName(owner);
    long min = Long.MAX_VALUE;
    for (FieldLayout field : layout.fields()) {
      if (ownerName.equals(field.hostClass()) && names.contains(field.name())) {
        min = Math.min(min, field.offset());
      }
    }
    return min == Long.MAX_VALUE ? -1L : min;
  }

  private static long maxEndOffset(ClassLayout layout, Class<?> owner, Set<String> names) {
    String ownerName = hostName(owner);
    long maxEnd = -1L;
    for (FieldLayout field : layout.fields()) {
      if (ownerName.equals(field.hostClass()) && names.contains(field.name())) {
        maxEnd = Math.max(maxEnd, field.offset() + field.size());
      }
    }
    return maxEnd;
  }

  private static String span(ClassLayout layout, Class<?> owner) {
    String ownerName = hostName(owner);
    long min = Long.MAX_VALUE;
    long maxEnd = -1L;
    for (FieldLayout field : layout.fields()) {
      if (ownerName.equals(field.hostClass())) {
        min = Math.min(min, field.offset());
        maxEnd = Math.max(maxEnd, field.offset() + field.size());
      }
    }
    return maxEnd < 0L ? "none" : min + ".." + maxEnd;
  }

  /** Matches JOL's {@code ClassUtils.getSafeName} so nested-class declaring names align. */
  private static String hostName(Class<?> owner) {
    String canonical = owner.getCanonicalName();
    return canonical != null ? canonical : owner.getName();
  }

  private static List<String> rangeFields(String prefix, int startInclusive, int endInclusive) {
    List<String> names = new ArrayList<>(endInclusive - startInclusive + 1);
    for (int i = startInclusive; i <= endInclusive; i++) {
      names.add(String.format("%s%02d", prefix, i));
    }
    return List.copyOf(names);
  }
}
