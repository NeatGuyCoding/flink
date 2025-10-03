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

package org.apache.flink.table.planner.operations.converters;

import org.apache.flink.table.api.ValidationException;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link SchemaReferencesManager}. */
public class SchemaReferencesManagerTest {

    @Test
    public void testGetTopologicalDropOrder_NoDependencies() {
        // Test case: No dependencies between columns
        SchemaReferencesManager manager = createManagerWithDependencies(Map.of());
        Set<String> columnsToDrop = Set.of("a", "b", "c");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        // Should contain all columns, order doesn't matter for independent columns
        assertThat(result).containsExactlyInAnyOrder("a", "b", "c");
        assertThat(result).hasSize(3);
    }

    @Test
    public void testGetTopologicalDropOrder_SimpleChain() {
        // Test case: Simple chain a -> b -> c
        Map<String, Set<String>> dependencies =
                Map.of(
                        "b", Set.of("a"),
                        "c", Set.of("b"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a", "b", "c");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        // Should be [c, b, a] - dependent columns first
        assertThat(result).containsExactly("c", "b", "a");
    }

    @Test
    public void testGetTopologicalDropOrder_ComplexDependencies() {
        // Test case: Complex dependencies
        // a -> b, a -> c, b -> d, c -> d
        Map<String, Set<String>> dependencies =
                Map.of(
                        "b", Set.of("a"),
                        "c", Set.of("a"),
                        "d", Set.of("b", "c"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a", "b", "c", "d");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        // d should come first (depends on b and c)
        // b and c should come before a
        // a should come last
        assertThat(result).hasSize(4);
        assertThat(result.get(0)).isEqualTo("d");
        assertThat(result.get(3)).isEqualTo("a");

        // Verify d comes before both b and c
        int dIndex = result.indexOf("d");
        int bIndex = result.indexOf("b");
        int cIndex = result.indexOf("c");
        assertThat(dIndex).isLessThan(bIndex);
        assertThat(dIndex).isLessThan(cIndex);
    }

    @Test
    public void testGetTopologicalDropOrder_PartialDependencies() {
        // Test case: Only some columns have dependencies
        Map<String, Set<String>> dependencies = Map.of("b", Set.of("a"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a", "b", "c");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        // b should come before a, c can be anywhere
        assertThat(result).hasSize(3);
        int bIndex = result.indexOf("b");
        int aIndex = result.indexOf("a");
        assertThat(bIndex).isLessThan(aIndex);
    }

    @Test
    public void testGetTopologicalDropOrder_SingleColumn() {
        // Test case: Single column
        SchemaReferencesManager manager = createManagerWithDependencies(Map.of());
        Set<String> columnsToDrop = Set.of("a");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        assertThat(result).containsExactly("a");
    }

    @Test
    public void testGetTopologicalDropOrder_EmptySet() {
        // Test case: Empty set
        SchemaReferencesManager manager = createManagerWithDependencies(Map.of());
        Set<String> columnsToDrop = Set.of();

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        assertThat(result).isEmpty();
    }

    @Test
    public void testGetTopologicalDropOrder_ExternalDependencies() {
        // Test case: Dependencies on columns not being dropped
        Map<String, Set<String>> dependencies =
                Map.of(
                        // b depends on a (being dropped) and x (not being dropped)
                        "b", Set.of("a", "x"),
                        "c", Set.of("b"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a", "b", "c");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        // Should only consider dependencies within the drop set
        // c should come before b, b should come before a
        assertThat(result).containsExactly("c", "b", "a");
    }

    @Test
    public void testGetTopologicalDropOrder_CircularDependency() {
        // Test case: Circular dependency (should throw exception)
        Map<String, Set<String>> dependencies =
                Map.of(
                        "a", Set.of("b"),
                        "b", Set.of("a"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a", "b");

        assertThatThrownBy(() -> manager.getTopologicalDropOrder(columnsToDrop))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Circular dependency detected in computed columns");
    }

    @Test
    public void testGetTopologicalDropOrder_ComplexCircularDependency() {
        // Test case: Complex circular dependency a -> b -> c -> a
        Map<String, Set<String>> dependencies =
                Map.of(
                        "a", Set.of("c"),
                        "b", Set.of("a"),
                        "c", Set.of("b"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a", "b", "c");

        assertThatThrownBy(() -> manager.getTopologicalDropOrder(columnsToDrop))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Circular dependency detected in computed columns");
    }

    @Test
    public void testGetTopologicalDropOrder_MultipleIndependentChains() {
        // Test case: Multiple independent dependency chains
        // Chain 1: a1 -> b1 -> c1
        // Chain 2: a2 -> b2 -> c2
        Map<String, Set<String>> dependencies =
                Map.of(
                        "b1", Set.of("a1"),
                        "c1", Set.of("b1"),
                        "b2", Set.of("a2"),
                        "c2", Set.of("b2"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a1", "b1", "c1", "a2", "b2", "c2");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        // Both chains should be properly ordered
        assertThat(result).hasSize(6);

        // Verify chain 1: c1 before b1 before a1
        int c1Index = result.indexOf("c1");
        int b1Index = result.indexOf("b1");
        int a1Index = result.indexOf("a1");
        assertThat(c1Index).isLessThan(b1Index);
        assertThat(b1Index).isLessThan(a1Index);

        // Verify chain 2: c2 before b2 before a2
        int c2Index = result.indexOf("c2");
        int b2Index = result.indexOf("b2");
        int a2Index = result.indexOf("a2");
        assertThat(c2Index).isLessThan(b2Index);
        assertThat(b2Index).isLessThan(a2Index);
    }

    @Test
    public void testGetTopologicalDropOrder_DiamondDependency() {
        // Test case: Diamond dependency pattern
        //     a
        //   /   \
        //  b     c
        //   \   /
        //     d
        Map<String, Set<String>> dependencies =
                Map.of(
                        "b", Set.of("a"),
                        "c", Set.of("a"),
                        "d", Set.of("b", "c"));
        SchemaReferencesManager manager = createManagerWithDependencies(dependencies);
        Set<String> columnsToDrop = Set.of("a", "b", "c", "d");

        List<String> result = manager.getTopologicalDropOrder(columnsToDrop);

        // d should come first, then b and c (order between them doesn't matter), then a
        assertThat(result).hasSize(4);
        assertThat(result.get(0)).isEqualTo("d");
        assertThat(result.get(3)).isEqualTo("a");

        // Verify d comes before both b and c
        int dIndex = result.indexOf("d");
        int bIndex = result.indexOf("b");
        int cIndex = result.indexOf("c");
        assertThat(dIndex).isLessThan(bIndex);
        assertThat(dIndex).isLessThan(cIndex);
    }

    /** Helper method to create a SchemaReferencesManager with custom dependencies for testing. */
    private SchemaReferencesManager createManagerWithDependencies(
            Map<String, Set<String>> dependencies) {
        Set<String> allColumns = new HashSet<>();
        dependencies.forEach(
                (column, deps) -> {
                    allColumns.add(column);
                    allColumns.addAll(deps);
                });

        Map<String, Set<String>> columnToReferences = new HashMap<>();
        Map<String, Set<String>> columnToDependencies = new HashMap<>(dependencies);

        // Build reverse mapping
        dependencies.forEach(
                (column, deps) -> {
                    for (String dep : deps) {
                        columnToReferences.computeIfAbsent(dep, k -> new HashSet<>()).add(column);
                    }
                });

        try {
            java.lang.reflect.Constructor<SchemaReferencesManager> constructor =
                    SchemaReferencesManager.class.getDeclaredConstructor(
                            Set.class, Map.class, Map.class, Set.class, Set.class, Set.class,
                            Set.class);
            constructor.setAccessible(true);
            return constructor.newInstance(
                    allColumns,
                    columnToReferences,
                    columnToDependencies,
                    Set.of(), // no primary keys
                    Set.of(), // no watermark references
                    Set.of(), // no partition keys
                    Set.of() // no distribution keys
                    );
        } catch (Exception e) {
            throw new RuntimeException("Failed to create SchemaReferencesManager for testing", e);
        }
    }
}
