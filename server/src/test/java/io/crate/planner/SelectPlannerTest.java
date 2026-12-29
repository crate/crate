/*
 * Licensed to Crate.io GmbH ("Crate") under one or more contributor
 * license agreements.  See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership.  Crate licenses
 * this file to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.  You may
 * obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  See the
 * License for the specific language governing permissions and limitations
 * under the License.
 *
 * However, if you have executed another commercial license agreement
 * with Crate these terms will supersede the license and you may use the
 * software solely pursuant to the terms of the relevant commercial agreement.
 */

package io.crate.planner;

import static io.crate.testing.Asserts.assertThat;
import static io.crate.testing.Asserts.isReference;
import static io.crate.testing.Asserts.isSQL;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedSet;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.junit.Test;

import com.carrotsearch.hppc.IntIndexedContainer;

import io.crate.analyze.QueriedSelectRelation;
import io.crate.analyze.TableDefinitions;
import io.crate.data.Row;
import io.crate.data.Row1;
import io.crate.data.RowN;
import io.crate.exceptions.ConversionException;
import io.crate.exceptions.UnsupportedFeatureException;
import io.crate.exceptions.UnsupportedFunctionException;
import io.crate.exceptions.VersioningValidationException;
import io.crate.execution.dsl.phases.ExecutionPhase;
import io.crate.execution.dsl.phases.MergePhase;
import io.crate.execution.dsl.phases.NodeOperation;
import io.crate.execution.dsl.phases.NodeOperationTree;
import io.crate.execution.dsl.phases.PKLookupPhase;
import io.crate.execution.dsl.phases.RoutedCollectPhase;
import io.crate.execution.dsl.projection.AggregationProjection;
import io.crate.execution.dsl.projection.EvalProjection;
import io.crate.execution.dsl.projection.FilterProjection;
import io.crate.execution.dsl.projection.GroupProjection;
import io.crate.execution.dsl.projection.LimitAndOffsetProjection;
import io.crate.execution.dsl.projection.LimitDistinctProjection;
import io.crate.execution.dsl.projection.MergeCountProjection;
import io.crate.execution.dsl.projection.OrderedLimitAndOffsetProjection;
import io.crate.execution.dsl.projection.ProjectSetProjection;
import io.crate.execution.dsl.projection.Projection;
import io.crate.execution.dsl.projection.ProjectionType;
import io.crate.execution.dsl.projection.WindowAggProjection;
import io.crate.execution.dsl.projection.builder.ProjectionBuilder;
import io.crate.execution.engine.NodeOperationTreeGenerator;
import io.crate.execution.engine.aggregation.impl.CountAggregation;
import io.crate.expression.operator.EqOperator;
import io.crate.expression.symbol.AggregateMode;
import io.crate.expression.symbol.Function;
import io.crate.expression.symbol.InputColumn;
import io.crate.expression.symbol.Literal;
import io.crate.expression.symbol.SelectSymbol;
import io.crate.expression.symbol.Symbol;
import io.crate.metadata.RelationName;
import io.crate.metadata.Routing;
import io.crate.metadata.RowGranularity;
import io.crate.planner.node.dql.Collect;
import io.crate.planner.node.dql.CountPlan;
import io.crate.planner.node.dql.QueryThenFetch;
import io.crate.planner.node.dql.join.Join;
import io.crate.planner.operators.LogicalPlan;
import io.crate.planner.operators.PKAndVersion;
import io.crate.planner.operators.SubQueryResults;
import io.crate.planner.optimizer.rule.RemoveRedundantDistinct;
import io.crate.sql.tree.JoinType;
import io.crate.statistics.Stats;
import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.SQLExecutor;
import io.crate.testing.T3;
import io.crate.types.DataTypes;
import io.crate.types.StringType;

public class SelectPlannerTest extends CrateDummyClusterServiceUnitTest {

    @Test
    public void testHandlerSideRouting() throws Exception {
        SQLExecutor e = SQLExecutor.of(clusterService);
        // just testing the dispatching here.. making sure it is not a ESSearchNode
        e.plan("select * from sys.cluster");
    }

    @Test
    public void testWherePKAndMatchDoesNotResultInESGet() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        ExecutionPlan plan = e.plan("select * from users where id in (1, 2, 3) and match(text, 'Hello')");
        assertThat(plan).isExactlyInstanceOf(Merge.class);
        assertThat(((Merge) plan).subPlan()).isExactlyInstanceOf(Collect.class);
    }

    @Test
    public void testGetPlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        LogicalPlan plan = e.logicalPlan("select name from users where id = 1");
        assertThat(plan).isEqualTo(
            "Get[doc.users | name | DocKeys{1} | (id = 1)]");
    }

    @Test
    public void test_filter_by_internal_id_result_in_get_plan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        LogicalPlan plan = e.logicalPlan("select name from users where _id = 1");
        assertThat(plan).isEqualTo(
            "Get[doc.users | name | DocKeys{'1'} | (_id = 1)]");
    }

    @Test
    public void testGetWithVersion() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        LogicalPlan plan = e.logicalPlan("select name from users where id = 1 and _version = 1");
        assertThat(plan).isEqualTo(
            "Get[doc.users | name | DocKeys{1, 1} | ((id = 1) AND (_version = 1))]");
    }

    @Test
    public void testGetPlanStringLiteral() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table doc.bystring (" +
                "  name text primary key," +
                "  score double precision" +
                ")");

        LogicalPlan plan = e.logicalPlan("select name from bystring where name = 'one'");
        assertThat(plan).isEqualTo(
            "Get[doc.bystring | name | DocKeys{'one'} | (name = 'one')]"
        );
    }

    @Test
    public void testGetPlanPartitioned() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                TableDefinitions.PARTED_PKS_TABLE_DEFINITION,
                singletonList("1395874800000"),
                singletonList("1395961200000")
            );

        LogicalPlan plan = e.logicalPlan("select name, date from parted_pks where id = 1 and date = 0");
        assertThat(plan).isEqualTo(
            "Get[doc.parted_pks | name, date | DocKeys{1, 0} | ((id = 1) AND (date = 0))]"
        );
    }

    @Test
    public void testMultiGetPlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        LogicalPlan plan = e.logicalPlan("select name from users where id in (1, 2)");
        assertThat(plan).isEqualTo(
            "Get[doc.users | name | DocKeys{1; 2} | (id = ANY([1, 2]))]"
        );
    }

    @Test
    public void testGlobalAggregationPlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge globalAggregate = e.plan("select count(name) from users");
        Collect collect = (Collect) globalAggregate.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) collect.collectPhase());

        assertThat(collectPhase.outputTypes().get(0)).isEqualTo(CountAggregation.LongStateType.INSTANCE);
        assertThat(collectPhase.maxRowGranularity()).isEqualTo(RowGranularity.DOC);
        assertThat(collectPhase.projections()).hasSize(1);
        assertThat(collectPhase.projections().get(0)).isExactlyInstanceOf(AggregationProjection.class);
        assertThat(collectPhase.projections().get(0).requiredGranularity()).isEqualTo(RowGranularity.SHARD);

        MergePhase mergePhase = globalAggregate.mergePhase();

        assertThat(mergePhase.inputTypes().iterator().next()).isEqualTo(CountAggregation.LongStateType.INSTANCE);
        assertThat(mergePhase.outputTypes().get(0)).isEqualTo(DataTypes.LONG);
    }

    @Test
    public void testShardSelectWithOrderBy() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            // need to have at least one table so there are some shards to have a distributed plan
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge merge = e.plan("select id from sys.shards order by id limit 10");
        Collect collect = (Collect) merge.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) collect.collectPhase());

        assertThat(collectPhase.outputTypes().get(0)).isEqualTo(DataTypes.INTEGER);
        assertThat(collectPhase.maxRowGranularity()).isEqualTo(RowGranularity.SHARD);

        assertThat(collectPhase.orderBy()).isNotNull();

        List<Projection> projections = collectPhase.projections();
        assertThat(projections).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(LimitAndOffsetProjection.class));
    }

    @Test
    public void testCollectAndMergePlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        QueryThenFetch qtf = e.plan("select name from users where name = 'x' order by id limit 10");
        Merge merge = (Merge) qtf.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) ((Collect) merge.subPlan()).collectPhase());
        assertThat(collectPhase.where()).hasToString("(name = 'x')");

        LimitAndOffsetProjection limitAndOffsetProjection = (LimitAndOffsetProjection) collectPhase.projections().get(0);
        assertThat(limitAndOffsetProjection.limit()).isEqualTo(10);

        MergePhase mergePhase = merge.mergePhase();
        assertThat(mergePhase.outputTypes()).hasSize(1);
        assertThat(mergePhase.outputTypes().get(0)).isEqualTo(DataTypes.STRING);
    }

    @Test
    public void testCollectAndMergePlanNoFetch() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        // testing that a fetch projection is not added if all output symbols are included
        // at the orderBy symbols
        Merge merge = e.plan("select name from users where name = 'x' order by name limit 10");
        Collect collect = (Collect) merge.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) collect.collectPhase());
        assertThat(collectPhase.where().toString()).isEqualTo("(name = 'x')");

        MergePhase mergePhase = merge.mergePhase();
        assertThat(mergePhase.outputTypes()).hasSize(1);
        assertThat(mergePhase.outputTypes().get(0)).isEqualTo(DataTypes.STRING);

        assertThat(mergePhase.finalProjection().isPresent()).isTrue();

        Projection lastProjection = mergePhase.finalProjection().get();
        assertThat(lastProjection).isExactlyInstanceOf(LimitAndOffsetProjection.class);
        LimitAndOffsetProjection limitAndOffsetProjection = (LimitAndOffsetProjection) lastProjection;
        assertThat(limitAndOffsetProjection.outputs()).hasSize(1);
    }

    @Test
    public void testCollectAndMergePlanHighLimit() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        QueryThenFetch qtf = e.plan("select name from users limit 100000");
        Merge merge = (Merge) qtf.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) ((Collect) merge.subPlan()).collectPhase());
        assertThat(collectPhase.nodePageSizeHint()).isEqualTo(100_000);

        MergePhase mergePhase = merge.mergePhase();
        assertThat(mergePhase.projections()).hasSize(2);
        LimitAndOffsetProjection projection = (LimitAndOffsetProjection) mergePhase.projections().get(0);
        assertThat(projection.limit()).isEqualTo(100_000);
        assertThat(projection.offset()).isEqualTo(0);

        // with offset
        qtf = e.plan("select name from users limit 100000 offset 20");
        merge = ((Merge) qtf.subPlan());

        collectPhase = ((RoutedCollectPhase) ((Collect) merge.subPlan()).collectPhase());
        assertThat(collectPhase.nodePageSizeHint()).isEqualTo(100_000 + 20);

        mergePhase = merge.mergePhase();
        assertThat(mergePhase.projections()).hasSize(2);
        projection = (LimitAndOffsetProjection) mergePhase.projections().get(0);
        assertThat(projection.limit()).isEqualTo(100_000);
        assertThat(projection.offset()).isEqualTo(20);
    }


    @Test
    public void testCollectAndMergePlanPartitioned() throws Exception {
        RelationName relationName = new RelationName("doc", "parted_pks");
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                TableDefinitions.PARTED_PKS_TABLE_DEFINITION,
                List.of("1395874800000"),
                List.of("1395961200000")
            );

        String partition1UUID = clusterService.state().metadata().getIndex(
            relationName,
            List.of("1395874800000"),
            true,
            IndexMetadata::getIndexUUID
        );
        String partition2UUID = clusterService.state().metadata().getIndex(
            relationName,
            List.of("1395961200000"),
            true,
            IndexMetadata::getIndexUUID
        );

        QueryThenFetch qtf = e.plan("select id, name, date from parted_pks where date > 0 and name = 'x' order by id limit 10");
        Merge merge = (Merge) qtf.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) ((Collect) merge.subPlan()).collectPhase());

        Set<String> indices = new HashSet<>();
        Map<String, Map<String, IntIndexedContainer>> locations = collectPhase.routing().locations();
        for (Map.Entry<String, Map<String, IntIndexedContainer>> entry : locations.entrySet()) {
            indices.addAll(entry.getValue().keySet());
        }
        assertThat(indices).containsExactlyInAnyOrder(partition1UUID, partition2UUID);

        assertThat(collectPhase.where().toString()).isEqualTo("(name = 'x')");

        MergePhase mergePhase = merge.mergePhase();
        assertThat(mergePhase.outputTypes()).hasSize(3);
    }

    @Test
    public void testCollectAndMergePlanFunction() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        QueryThenFetch qtf = e.plan("select format('Hi, my name is %s', name), name from users where name = 'x' order by id limit 10");
        Merge merge = (Merge) qtf.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) ((Collect) merge.subPlan()).collectPhase());

        assertThat(collectPhase.where()).hasToString("(name = 'x')");

        MergePhase mergePhase = merge.mergePhase();
        assertThat(mergePhase.outputTypes()).hasSize(2);
        assertThat(mergePhase.outputTypes().get(0)).isEqualTo(DataTypes.STRING);
        assertThat(mergePhase.outputTypes().get(1)).isEqualTo(DataTypes.STRING);
    }

    @Test
    public void testCountDistinctPlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        // `name` is deduplicated by a `GROUP BY` below the aggregate, so `count` runs over the distinct
        // values and no set of values has to be collected. Verified bottom-up.
        Merge globalAggregate = e.plan("select count(distinct name) from users");
        Merge groupBy = (Merge) globalAggregate.subPlan();
        Collect collect = (Collect) groupBy.subPlan();

        // per shard: start grouping `name`
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) collect.collectPhase());
        assertThat(collectPhase.toCollect()).satisfiesExactly(isReference("name"));
        assertThat(collectPhase.projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(GroupProjection.class));

        // per reducer: finish the grouping, then start counting the distinct values
        assertThat(groupBy.mergePhase().projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(GroupProjection.class),
            p -> {
                assertThat(p).isExactlyInstanceOf(AggregationProjection.class);
                AggregationProjection agg = (AggregationProjection) p;
                assertThat(agg.mode()).isEqualTo(AggregateMode.ITER_PARTIAL);
                assertThat(agg.outputs().get(0)).isAggregation("count");
            });

        // handler: merge the counts of the reducers
        assertThat(globalAggregate.mergePhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(AggregationProjection.class);
                AggregationProjection agg = (AggregationProjection) p;
                assertThat(agg.mode()).isEqualTo(AggregateMode.PARTIAL_FINAL);
                assertThat(agg.outputs().get(0)).isAggregation("count");
            });
    }

    @Test
    public void testGlobalAggregationHaving() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge globalAggregate = e.plan(
            "select avg(date) from users having min(date) > '1970-01-01'");
        Collect collect = (Collect) globalAggregate.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) collect.collectPhase());
        assertThat(collectPhase.projections()).hasSize(1);
        assertThat(collectPhase.projections().get(0)).isExactlyInstanceOf(AggregationProjection.class);

        MergePhase localMergeNode = globalAggregate.mergePhase();

        assertThat(localMergeNode.projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(AggregationProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(FilterProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class));

        AggregationProjection aggregationProjection = (AggregationProjection) localMergeNode.projections().get(0);
        assertThat(aggregationProjection.aggregations()).hasSize(2);

        FilterProjection filterProjection = (FilterProjection) localMergeNode.projections().get(1);
        assertThat(filterProjection.outputs()).hasSize(2);
        assertThat(filterProjection.outputs().get(0)).isExactlyInstanceOf(InputColumn.class);
        InputColumn inputColumn = (InputColumn) filterProjection.outputs().get(0);
        assertThat(inputColumn.index()).isEqualTo(0);

        EvalProjection evalProjection = (EvalProjection) localMergeNode.projections().get(2);
        assertThat(evalProjection.outputs()).hasSize(1);
    }

    @Test
    public void testCountOnPartitionedTable() throws Exception {
        RelationName relationName = new RelationName("doc", "parted");
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table parted (" +
                "   id int," +
                "   name string," +
                "   date timestamp without time zone," +
                "   obj object" +
                ") partitioned by (date) clustered into 1 shards ",
                singletonList("1395874800000"),
                singletonList("1395961200000"),
                singletonList(null)
            );

        String partition1UUID = clusterService.state().metadata().getIndex(
            relationName,
            List.of("1395874800000"),
            true,
            IndexMetadata::getIndexUUID
        );

        CountPlan plan = e.plan("select count(*) from parted where date = 1395874800000");
        assertThat(
            plan.countPhase().routing().locations().entrySet().stream()
                .flatMap(x -> x.getValue().keySet().stream())
                .collect(Collectors.toSet()))
            .containsExactly(partition1UUID);
    }

    @Test
    public void testSelectPartitionedTableOrderByPartitionedColumnInFunction() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table parted (" +
                "   id int," +
                "   name string," +
                "   date timestamp without time zone," +
                "   obj object" +
                ") partitioned by (date) clustered into 1 shards ",
                singletonList("1395874800000"),
                singletonList("1395961200000"),
                singletonList(null)
            );

        assertThatThrownBy(() -> e.plan("select name from parted order by year(date)"))
            .isExactlyInstanceOf(UnsupportedFunctionException.class);
    }

    @Test
    public void testQueryRequiresScalar() throws Exception {
        SQLExecutor e = SQLExecutor.of(clusterService);

        // only scalar functions are allowed on system tables because we have no lucene queries
        assertThatThrownBy(() -> e.plan("select * from sys.shards where match(table_name, 'characters')"))
            .isExactlyInstanceOf(UnsupportedFeatureException.class)
            .hasMessage("Cannot use MATCH on system tables");
    }

    @Test
    public void testSelectAnalyzedReferenceInFunctionAggregation() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        assertThatThrownBy(() -> e.plan("select min(substr(text, 0, 2)) from users"))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("Cannot select analyzed column 'text' within grouping or aggregations");
    }

    @Test
    public void testGlobalAggregateWithWhereOnPartitionColumn() throws Exception {
        RelationName relationName = new RelationName("doc", "parted");
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table parted (" +
                "   id int," +
                "   name string," +
                "   date timestamp without time zone," +
                "   obj object" +
                ") partitioned by (date) clustered into 1 shards ",
                singletonList("1395874800000"),
                singletonList("1395961200000"),
                singletonList(null)
            );

        String partition2UUID = clusterService.state().metadata().getIndex(
            relationName,
            List.of("1395961200000"),
            true,
            IndexMetadata::getIndexUUID
        );

        ExecutionPlan plan = e.plan(
            "select min(name) from parted where date >= 1395961200000");
        Collect collect;
        if (plan instanceof Merge) {
            collect = ((Collect) ((Merge) plan).subPlan());
        } else {
            collect = (Collect) plan;
        }
        Routing routing = ((RoutedCollectPhase) collect.collectPhase()).routing();

        assertThat(
            routing.locations().values()
                .stream()
                .flatMap(shardsByIndex -> shardsByIndex.keySet().stream())
                .collect(Collectors.toSet()))
            .containsExactly(partition2UUID);
    }

    @Test
    public void testHasNoResultFromHaving() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge merge = e.plan("select min(name) from users having 1 = 2");
        assertThat(merge.mergePhase().projections().get(1)).isExactlyInstanceOf(FilterProjection.class);
        assertThat(((FilterProjection) merge.mergePhase().projections().get(1)).query()).isSQL("false");
    }

    @Test
    public void testShardQueueSizeCalculation() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge merge = e.plan("select name from users order by name limit 500");
        Collect collect = (Collect) merge.subPlan();
        int shardQueueSize = ((RoutedCollectPhase) collect.collectPhase()).shardQueueSize(
            collect.collectPhase().nodeIds().iterator().next());
        assertThat(shardQueueSize).isEqualTo(375);
    }

    @Test
    public void testQAFPagingIsEnabledOnHighLimit() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge plan = e.plan("select name from users order by name limit 1000000");
        assertThat(plan.mergePhase().nodeIds()).hasSize(1); // mergePhase with executionNode = paging enabled

        Collect collect = (Collect) plan.subPlan();
        assertThat(((RoutedCollectPhase) collect.collectPhase()).nodePageSizeHint()).isEqualTo(750000);
    }

    @Test
    public void testQAFPagingIsEnabledOnHighOffset() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge merge = e.plan("select name from users order by name limit 10 offset 1000000");
        Collect collect = (Collect) merge.subPlan();
        assertThat(merge.mergePhase().nodeIds()).hasSize(1); // mergePhase with executionNode = paging enabled
        assertThat(((RoutedCollectPhase) collect.collectPhase()).nodePageSizeHint()).isEqualTo(750007);
    }

    @Test
    public void testQTFPagingIsEnabledOnHighLimit() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        QueryThenFetch qtf = e.plan("select name, date from users order by name limit 1000000");
        Merge merge = (Merge) qtf.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) ((Collect) merge.subPlan()).collectPhase());
        assertThat(merge.mergePhase().nodeIds()).hasSize(1); // mergePhase with executionNode = paging enabled
        assertThat(collectPhase.nodePageSizeHint()).isEqualTo(750000);
    }

    @Test
    public void testSelectFromUnnestResultsInTableFunctionPlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        Collect collect = e.plan("select * from unnest([1, 2], ['Arthur', 'Trillian'])");
        assertThat(collect).isNotNull();
        assertThat(collect.collectPhase().toCollect()).satisfiesExactly(isReference("col1"), isReference("col2"));
    }

    @Test
    public void testReferenceToNestedAggregatedField() throws Exception {
        SQLExecutor e = SQLExecutor.of(clusterService)
            .addTable(T3.T1_DEFINITION);

        Collect collect = e.plan("select ii, xx from ( " +
                                 "  select i + i as ii, xx from (" +
                                 "    select i, sum(x) as xx from t1 group by i) as t) as tt " +
                                 "where (ii * 2) > 4 and (xx * 2) > 120");
        assertThat(collect.nodeIds())
            .as("would require merge with more than 1 nodeIds")
            .hasSize(1);
        assertThat(((RoutedCollectPhase) collect.collectPhase()).where())
            .isSQL("(((doc.t1.i + doc.t1.i) * 2) > 4)");
        List<Projection> projections = collect.collectPhase().projections();
        assertThat(projections).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(GroupProjection.class), // parallel on shard-level
            p -> assertThat(p).isExactlyInstanceOf(GroupProjection.class), // node-level
            p -> assertThat(p).isFilterWithQuery()
                .isSQL("((INPUT(1) * 2) > 120)"),
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class));
    }

    @Test
    public void test3TableJoinQuerySplitting() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);
        e.updateTableStats(Map.of(new RelationName("doc", "users"), new Stats(20, 20, Map.of())));

        Join outerJoin = e.plan("select" +
                                    "  u1.id as u1, " +
                                    "  u2.id as u2, " +
                                    "  u3.id as u3 " +
                                    "from " +
                                    "  users u1," +
                                    "  users u2," +
                                    "  users u3 " +
                                    "where " +
                                    "  u1.name = 'Arthur'" +
                                    "  and u2.id = u1.id" +
                                    "  and u2.name = u1.name");
        Join innerJoin = (Join) outerJoin.left();

        assertThat(innerJoin.joinPhase().joinCondition()).isSQL("((INPUT(2) = INPUT(0)) AND (INPUT(3) = INPUT(1)))");
        assertThat(innerJoin.joinPhase().projections()).hasSize(2);
        assertThat(innerJoin.joinPhase().projections().get(0)).isExactlyInstanceOf(EvalProjection.class);

        assertThat(outerJoin.joinPhase().joinCondition()).isNull();
        assertThat(outerJoin.joinPhase().projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class));
    }

    @Test
    public void testOuterJoinToInnerJoinRewrite() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        e.updateTableStats(
            Map.of(new RelationName("doc", "users"), new Stats(20, 20, Map.of())));

        // disable hash joins otherwise it will be a distributed join and the plan differs
        e.getSessionSettings().setHashJoinEnabled(false);
        Merge merge = e.plan("select u1.text, concat(u2.text, '_foo') " +
                                    "from users u1 left join users u2 on u1.id = u2.id " +
                                    "where u2.name = 'Arthur'" +
                                    "and u2.id > 1 ");
        Join nl = (Join) merge.subPlan();
        assertThat(nl.joinPhase().joinType()).isEqualTo(JoinType.INNER);
        Collect rightCM = (Collect) nl.right();
        assertThat(((RoutedCollectPhase) rightCM.collectPhase()).where())
            .isSQL("((doc.users.name = 'Arthur') AND (doc.users.id > 1))");
    }

    @Test
    public void testShardSelect() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            // Need to have at least one table to have some shards for a distributed plan
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge merge = e.plan("select id from sys.shards");
        Collect collect = (Collect) merge.subPlan();
        RoutedCollectPhase collectPhase = ((RoutedCollectPhase) collect.collectPhase());
        assertThat(collectPhase.maxRowGranularity()).isEqualTo(RowGranularity.SHARD);
    }

    @Test
    public void testGlobalCountPlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        CountPlan plan = e.plan("select count(*) from users");

        assertThat(plan.countPhase().where()).isEqualTo(Literal.BOOLEAN_TRUE);

        assertThat(plan.mergePhase().projections()).hasSize(1);
        assertThat(plan.mergePhase().projections().get(0)).isExactlyInstanceOf(MergeCountProjection.class);

        LogicalPlan logicalPlan = e.logicalPlan("select count(name) from users");
        assertThat(logicalPlan)
            .as("Uses HashAggregate for count on nullable column")
            .hasOperators(
                "HashAggregate[count(name)]",
                "  └ Collect[doc.users | [name] | true]"
            );

        logicalPlan = e.logicalPlan("select count(id) from users");
        assertThat(logicalPlan)
            .as("Uses Count operator for count on not-null column")
            .hasOperators(
                "Count[doc.users | true]"
            );
    }

    @Test
    public void testLimitThatIsBiggerThanPageSizeCausesQTFPUshPlan() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        QueryThenFetch qtf = e.plan("select * from users limit 2147483647 ");
        Merge merge = (Merge) qtf.subPlan();
        assertThat(merge.mergePhase().nodeIds()).hasSize(1);
        String localNodeId = merge.mergePhase().nodeIds().iterator().next();
        NodeOperationTree operationTree = NodeOperationTreeGenerator.fromPlan(merge, localNodeId);
        NodeOperation nodeOperation = operationTree.nodeOperations().iterator().next();
        // paging -> must not use direct response
        assertThat(nodeOperation.downstreamNodes()).doesNotContain(ExecutionPhase.DIRECT_RESPONSE);


        qtf = e.plan("select * from users limit 2");
        merge = (Merge) qtf.subPlan();
        localNodeId = merge.subPlan().resultDescription().nodeIds().iterator().next();
        operationTree = NodeOperationTreeGenerator.fromPlan(merge, localNodeId);
        nodeOperation = operationTree.nodeOperations().iterator().next();
        // no paging -> can use direct response
        assertThat(nodeOperation.downstreamNodes()).containsExactly(ExecutionPhase.DIRECT_RESPONSE);
    }

    @Test
    public void testAggregationOnGeneratedColumns() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table doc.gc_table (" +
                "   revenue integer," +
                "   cost integer," +
                "   profit as revenue - cost" +
                ")"
            );

        Merge merge = e.plan("select sum(profit) from gc_table");
        Collect collect = (Collect) merge.subPlan();
        List<Projection> projections = collect.collectPhase().projections();
        assertThat(projections).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(AggregationProjection.class) // iter-partial on shard level
        );
        assertThat(merge.mergePhase().projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(AggregationProjection.class));
        assertThat(((AggregationProjection)projections.get(0)).aggregations().get(0).inputs().get(0))
            .isSQL("INPUT(0)");
    }

    @Test
    public void testGlobalAggregationOn3TableJoinWithImplicitJoinConditions() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Join outerNL = e.plan("select count(*) from users t1, users t2, users t3 " +
                            "where t1.id = t2.id and t2.id = t3.id");
        assertThat(outerNL.joinPhase().joinCondition()).isSQL("(INPUT(1) = INPUT(2))");
        assertThat(outerNL.joinPhase().projections()).hasSize(2);
        assertThat(outerNL.joinPhase().projections().get(0)).isExactlyInstanceOf(EvalProjection.class);
        assertThat(outerNL.joinPhase().projections().get(1)).isExactlyInstanceOf(AggregationProjection.class);
        assertThat(outerNL.joinPhase().outputTypes()).hasSize(1);
        assertThat(outerNL.joinPhase().outputTypes().get(0)).isEqualTo(DataTypes.LONG);

        Join innerNL = (Join) outerNL.left();
        assertThat(innerNL.joinPhase().joinCondition()).isSQL("(INPUT(0) = INPUT(1))");
        assertThat(innerNL.joinPhase().projections()).hasSize(1);
        assertThat(innerNL.joinPhase().projections().get(0)).isExactlyInstanceOf(EvalProjection.class);
        assertThat(innerNL.joinPhase().outputTypes()).hasSize(2);
        assertThat(innerNL.joinPhase().outputTypes().get(0)).isEqualTo(DataTypes.LONG);

        outerNL = e.plan("select count(t1.other_id) from users t1, users t2, users t3 " +
                      "where t1.id = t2.id and t2.id = t3.id");
        assertThat(outerNL.joinPhase().joinCondition()).isSQL("(INPUT(2) = INPUT(3))");
        assertThat(outerNL.joinPhase().projections()).hasSize(2);
        assertThat(outerNL.joinPhase().projections().get(0)).isExactlyInstanceOf(EvalProjection.class);
        assertThat(outerNL.joinPhase().projections().get(1)).isExactlyInstanceOf(AggregationProjection.class);
        assertThat(outerNL.joinPhase().outputTypes()).hasSize(1);
        assertThat(outerNL.joinPhase().outputTypes().get(0)).isEqualTo(DataTypes.LONG);

        innerNL = (Join) outerNL.left();
        assertThat(innerNL.joinPhase().joinCondition()).isSQL("(INPUT(1) = INPUT(2))");
        assertThat(innerNL.joinPhase().projections()).hasSize(1);
        assertThat(innerNL.joinPhase().projections().get(0)).isExactlyInstanceOf(EvalProjection.class);
        assertThat(innerNL.joinPhase().outputTypes()).hasSize(3);
        assertThat(innerNL.joinPhase().outputTypes().get(0)).isEqualTo(DataTypes.LONG);
        assertThat(innerNL.joinPhase().outputTypes().get(1)).isEqualTo(DataTypes.LONG);
    }

    @Test
    public void test2TableJoinWithNoMatch() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Join nl = e.plan("select * from users t1, users t2 WHERE 1=2");
        assertThat(nl.left()).isExactlyInstanceOf(Collect.class);
        assertThat(nl.right()).isExactlyInstanceOf(Collect.class);
        assertThat(((RoutedCollectPhase)((Collect)nl.left()).collectPhase()).where()).isSQL("false");
        assertThat(((RoutedCollectPhase)((Collect)nl.right()).collectPhase()).where()).isSQL("false");
    }

    @Test
    public void test3TableJoinWithNoMatch() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Join outer = e.plan("select * from users t1, users t2, users t3 WHERE 1=2");
        assertThat(((RoutedCollectPhase)((Collect)outer.right()).collectPhase()).where()).isSQL("false");
        Join inner = (Join) outer.left();
        assertThat(((RoutedCollectPhase)((Collect)inner.left()).collectPhase()).where()).isLiteral(false);
        assertThat(((RoutedCollectPhase)((Collect)inner.right()).collectPhase()).where()).isLiteral(false);
    }

    @Test
    public void testGlobalAggregateOn2TableJoinWithNoMatch() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Join nl = e.plan("select count(*) from users t1, users t2 WHERE 1=2");
        assertThat(nl.left()).isExactlyInstanceOf(Collect.class);
        assertThat(nl.right()).isExactlyInstanceOf(Collect.class);
        assertThat(((RoutedCollectPhase)((Collect)nl.left()).collectPhase()).where()).isLiteral(false);
        assertThat(((RoutedCollectPhase)((Collect)nl.right()).collectPhase()).where()).isLiteral(false);
    }

    @Test
    public void testGlobalAggregateOn3TableJoinWithNoMatch() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Join outer = e.plan("select count(*) from users t1, users t2, users t3 WHERE 1=2");
        Join inner = (Join) outer.left();
        assertThat(((RoutedCollectPhase)((Collect)outer.right()).collectPhase()).where()).isLiteral(false);
        assertThat(((RoutedCollectPhase)((Collect)inner.left()).collectPhase()).where()).isLiteral(false);
        assertThat(((RoutedCollectPhase)((Collect)inner.right()).collectPhase()).where()).isLiteral(false);
    }

    @Test
    public void testFilterOnPKSubsetResultsInPKLookupPlanIfTheOtherPKPartIsGenerated() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table t_pk_part_generated (" +
                "   ts timestamp with time zone," +
                "   p as date_trunc('day', ts)," +
                "   primary key (ts, p))");

        LogicalPlan plan = e.logicalPlan("select 1 from t_pk_part_generated where ts = 0");
        assertThat(plan).isEqualTo(
            "Get[doc.t_pk_part_generated | 1 | DocKeys{0, 0} | ((ts = 0) AND (p = 0))]"
        );
    }

    @Test
    public void testInnerJoinResultsInHashJoinIfHashJoinIsEnabled() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T2_DEFINITION);

        e.getSessionSettings().setHashJoinEnabled(true);
        Merge merge = e.plan("select t2.b, t1.a from t1 inner join t2 on t1.i = t2.i order by 1, 2");
        Join join = (Join) merge.subPlan();
        assertThat(join.joinPhase().type()).isEqualTo(ExecutionPhase.Type.HASH_JOIN);
    }

    @Test
    public void testUnnestInSelectListResultsInPlanWithProjectSetOperator() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        LogicalPlan plan = e.logicalPlan("select unnest([1, 2])");
        assertThat(plan).isEqualTo(
            "ProjectSet[unnest([1, 2])]\n" +
            "  └ TableFunction[empty_row | [] | true]");
        Symbol output = plan.outputs().get(0);
        assertThat(output.valueType()).isEqualTo(DataTypes.INTEGER);
    }

    @Test
    public void testScalarCanBeUsedAroundTableGeneratingFunctionInSelectList() {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        LogicalPlan plan = e.logicalPlan("select unnest([1, 2]) + 1");
        assertThat(plan).isEqualTo(
            """
            Eval[(unnest([1, 2]) + 1)]
              └ ProjectSet[unnest([1, 2])]
                └ TableFunction[empty_row | [] | true]
            """);
    }

    @Test
    public void testAggregationOnTopOfTableFunctionIsNotPossibleWithoutSeparateSubQuery() {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        assertThatThrownBy(() -> e.logicalPlan("select sum(unnest([1, 2]))"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessage("Cannot use table functions inside aggregates");
    }

    @Test
    public void testTableFunctionIsExecutedAfterAggregation() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        LogicalPlan plan = e.logicalPlan("select count(*), generate_series(1, 2) from users");
        assertThat(plan).isEqualTo(
            """
            Eval[count(*), pg_catalog.generate_series(1, 2)]
              └ ProjectSet[pg_catalog.generate_series(1, 2), count(*)]
                └ Count[doc.users | true]
            """
        );
    }

    @Test
    public void testAggregationCanBeUsedAsArgumentToTableFunction() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        LogicalPlan plan = e.logicalPlan("select count(name), generate_series(1, count(name)) from users");
        assertThat(plan).isEqualTo(
            """
            Eval[count(name), pg_catalog.generate_series(1, count(name))]
              └ ProjectSet[pg_catalog.generate_series(1, count(name)), count(name)]
                └ HashAggregate[count(name)]
                  └ Collect[doc.users | [name] | true]
            """
        );
    }

    @Test
    public void testOrderByOnTableFunctionMustOrderAfterProjectSet() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        LogicalPlan plan = e.logicalPlan("select unnest([1, 2]) from sys.nodes order by 1");
        assertThat(plan).isEqualTo(
            """
            OrderBy[unnest([1, 2]) ASC]
              └ ProjectSet[unnest([1, 2])]
                └ Collect[sys.nodes | [] | true]
            """
        );
    }

    @Test
    public void testWindowFunctionsWithPartitionByAreExecutedDistributed() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge localMerge = e.plan("select sum(ints) OVER (partition by awesome) from users");
        Merge distMerge = (Merge) localMerge.subPlan();
        assertThat(distMerge.nodeIds()).hasSize(2);
        assertThat(distMerge.mergePhase().projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(WindowAggProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class));
        Collect collect = (Collect) distMerge.subPlan();
        assertThat(collect.nodeIds()).hasSize(2);
    }

    @Test
    public void testSeqNoAndPrimaryTermFilteringRequirePrimaryKey() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        assertThatThrownBy(() -> e.plan("select * from users where _seq_no = 2 and _primary_term = 1"))
            .isExactlyInstanceOf(VersioningValidationException.class)
            .hasMessage(VersioningValidationException.SEQ_NO_AND_PRIMARY_TERM_USAGE_MSG);
    }

    @Test
    public void testTablePartitionsAreNarrowedToMatchWhereClauseOfParentQuery() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table parted (" +
                "   id int," +
                "   name string," +
                "   date timestamp without time zone," +
                "   obj object" +
                ") partitioned by (date) clustered into 1 shards ",
                singletonList("1395874800000"),
                singletonList("1395961200000"),
                singletonList(null)
            );

        String statement = "select * from (select * from parted) t where date is null";
        LogicalPlan logicalPlan = e.logicalPlan(statement);
        assertThat(logicalPlan).isEqualTo(
            "Rename[id, name, date, obj] AS t\n" +
            "  └ Collect[doc.parted | [id, name, date, obj] | (date IS NULL)]");
        ExecutionPlan plan = e.plan(statement);
        Collect collect = plan instanceof Collect ? (Collect) plan : ((Collect) ((Merge) plan).subPlan());
        RoutedCollectPhase routedCollectPhase = (RoutedCollectPhase) collect.collectPhase();

        int numShards = 0;
        for (String node : routedCollectPhase.routing().nodes()) {
            numShards += routedCollectPhase.routing().numShards(node);
        }
        assertThat(numShards).isEqualTo(1);
    }

    @Test
    public void test_match_used_on_table_with_alias_is_resolved_to_a_function() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge merge = e.plan("select name from users as u where match(u.text, 'yalla') order by 1");
        Collect collect = (Collect) merge.subPlan();
        assertThat(((RoutedCollectPhase) collect.collectPhase()).where()).isFunction("match");
    }

    @Test
    public void test_distinct_with_limit_is_optimized_to_limitandoffset_distinct() throws Exception {

        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        e.updateTableStats(Map.of(new RelationName("doc", "users"), new Stats(20, 20, Map.of())));

        String stmt = "select distinct name from users limit 1";
        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).isEqualTo(
            "LimitDistinct[1;0 | [name]]\n" +
            "  └ Collect[doc.users | [name] | true]");
    }

    @Test
    public void test_group_by_without_aggregates_and_with_limit_is_optimized_to_limitandoffset_distinct() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);
        e.getSessionSettings().excludedOptimizerRules().add(RemoveRedundantDistinct.class);

        String stmt = "select id, name from users group by id, name limit 1";
        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).isEqualTo(
            "LimitDistinct[1;0 | [id, name]]\n" +
            "  └ Collect[doc.users | [id, name] | true]");
    }

    @Test
    public void test_distinct_with_limit_and_offset_keeps_offset() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);
        e.getSessionSettings().excludedOptimizerRules().add(RemoveRedundantDistinct.class);

        String stmt = "select id, name from users group by id, name limit 1 offset 3";
        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).isEqualTo(
            "LimitDistinct[1;3 | [id, name]]\n" +
            "  └ Collect[doc.users | [id, name] | true]");

        Merge merge = e.plan(stmt);
        List<Projection> collectProjections = ((Collect) merge.subPlan()).collectPhase().projections();;
        assertThat(collectProjections).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class));
        List<Projection> mergeProjections = merge.mergePhase().projections();
        assertThat(mergeProjections).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(LimitAndOffsetProjection.class));
    }

    @Test
    public void test_group_by_on_subscript_on_obj_output_of_sub_relation() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        String stmt = "SELECT address['postcode'] FROM (SELECT address FROM users) AS u GROUP BY 1";
        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).isEqualTo(
            """
            GroupHashAggregate[address['postcode']]
              └ Rename[address] AS u
                └ Collect[doc.users | [address] | true]
            """
        );
    }

    @Test
    public void test_limit_distinct_on_subscript_on_obj_output_of_sub_relation() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);
        e.updateTableStats(Map.of(new RelationName("doc", "users"), new Stats(20, 20, Map.of())));

        String stmt = "SELECT DISTINCT address['postcode'] FROM (SELECT address FROM users) AS u LIMIT 10";
        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).isEqualTo(
            """
            LimitDistinct[10;0 | [address['postcode']]]
              └ Rename[address] AS u
                └ Collect[doc.users | [address] | true]
            """
        );
        Merge merge = e.plan(stmt);
        Collect collect = (Collect) merge.subPlan();
        // The EvalProjection must run on shard level, before the shard level LimitDistinctProjection
        assertThat(collect.collectPhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(EvalProjection.class);
                assertThat(p.requiredGranularity()).isEqualTo(RowGranularity.SHARD);
            },
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class);
                assertThat(p.requiredGranularity()).isEqualTo(RowGranularity.SHARD);
            }
        );
    }

    @Test
    public void test_order_by_on_subscript_on_obj_output_of_sub_relation() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        String stmt = "SELECT address['postcode'] FROM (SELECT address FROM users) AS u ORDER BY 1";
        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).isEqualTo(
            """
            Eval[address['postcode']]
              └ OrderBy[address['postcode'] ASC]
                └ Rename[address] AS u
                  └ Collect[doc.users | [address] | true]
            """
        );
        Merge merge = e.plan(stmt);
        Collect collect = (Collect) merge.subPlan();
        RoutedCollectPhase collectPhase = (RoutedCollectPhase) collect.collectPhase();
        assertThat(collectPhase.projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(OrderedLimitAndOffsetProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class));
    }

    @Test
    public void test_join_with_no_match_where_clause_pushes_down_no_match() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        String stmt = "SELECT n.* " +
                      "FROM " +
                      "   pg_catalog.pg_namespace n," +
                      "   pg_catalog.pg_class c " +
                      "WHERE " +
                      "   n.nspname LIKE E'sys' " +
                      "   AND c.relnamespace = n.oid " +
                      "   AND (false)";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            NestedLoopJoin[CROSS]
              ├ Rename[nspacl, nspname, nspowner, oid] AS n
              │  └ Collect[pg_catalog.pg_namespace | [nspacl, nspname, nspowner, oid] | false]
              └ Rename[] AS c
                └ Collect[pg_catalog.pg_class | [] | false]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_window_function_with_function_used_in_order_by_injects_eval_below_window_agg_ordering() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        // `WindowProjector.createUpdateProbeValueFunction` doesn't support function evaluation
        // because it is not using the InputFactory to evaluate the order by expressions
        // Injecting an Eval operator as a workaround
        String stmt =
            """
            SELECT
               unnest,
               sum(unnest) OVER(ORDER BY power(unnest, 2) RANGE BETWEEN 3 PRECEDING and CURRENT ROW)
            FROM
               unnest(ARRAY[2.5, 4, 5, 6, 7.5, 8.5, 10, 12]) as t(unnest)
            """;
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            Eval[unnest, sum(unnest) OVER (ORDER BY power(unnest, 2.0) ASC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW)]
              └ WindowAgg[unnest, power(unnest, 2.0)] | [sum(unnest) OVER (ORDER BY power(unnest, 2.0) ASC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW)]
                └ Eval[unnest, power(unnest, 2.0)]
                  └ Rename[unnest] AS t
                    └ TableFunction[unnest | [unnest] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_select_from_table_function_with_filter_on_not_selected_column() {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build();

        String stmt =
            "SELECT word " +
            "FROM pg_catalog.pg_get_keywords() " +
            "WHERE catcode = 'R' " +
            "ORDER BY 1";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            Eval[word]
              └ OrderBy[word ASC]
                └ Filter[(catcode = 'R')]
                  └ TableFunction[pg_get_keywords | [word, catcode] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_group_by_on_pk_lookup_uses_shard_projections() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        String stmt = "SELECT name, count(*) FROM users WHERE id in (1, 2, 3, 4, 5) GROUP BY name";
        LogicalPlan logicalPlan = e.logicalPlan(stmt);
        String expectedPlan =
            "GroupHashAggregate[name | count(*)]\n" +
            "  └ Get[doc.users | name | DocKeys{1; 2; 3; 4; 5} | (id = ANY([1, 2, 3, 4, 5]))]";
        assertThat(logicalPlan).isEqualTo(expectedPlan);
        Merge coordinatorMerge = e.plan(stmt);
        Merge distributedMerge = (Merge) coordinatorMerge.subPlan();
        Collect collect = (Collect) distributedMerge.subPlan();
        assertThat(collect.collectPhase().projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(GroupProjection.class));
        assertThat(collect.collectPhase().projections().get(0).requiredGranularity()).isEqualTo(RowGranularity.SHARD);
    }

    @Test
    public void test_order_by_on_aggregation_with_alias_in_select_list() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        String stmt = "SELECT count(id) as cnt FROM users GROUP BY name ORDER BY count(id) DESC";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            Eval[count(id) AS cnt]
              └ OrderBy[count(id) DESC]
                └ GroupHashAggregate[name | count(id)]
                  └ Collect[doc.users | [id, name] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }


    @Test
    public void test_equi_join_with_scalar_using_parameter_placeholders() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        String stmt = "SELECT u1.name FROM users u1 JOIN users u2 ON (u1.name || ?) = u2.name";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            Eval[name]
              └ HashJoin[INNER | (name = (name || $1))]
                ├ Rename[name] AS u1
                │  └ Collect[doc.users | [name] | true]
                └ Rename[name] AS u2
                  └ Collect[doc.users | [name] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);

        // this must not fail
        e.plan(stmt, UUID.randomUUID(), 0, new RowN("foo"));
    }

    @Test
    public void test_non_euqi_join_with_scalar_using_parameter_placeholders() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        String stmt = "SELECT u1.name FROM users u1 JOIN users u2 ON (u1.name || ?) != u2.name";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            Eval[name]
              └ NestedLoopJoin[INNER | (NOT (name = (name || $1)))]
                ├ Rename[name] AS u1
                │  └ Collect[doc.users | [name] | true]
                └ Rename[name] AS u2
                  └ Collect[doc.users | [name] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);

        // this must not fail
        e.plan(stmt, UUID.randomUUID(), 0, new RowN("foo"));
    }


    @Test
    public void test_columns_used_in_hash_join_condition_are_not_duplicated_in_outputs() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T2_DEFINITION);

        String stmt =
            "SELECT * FROM " +
            "   (SELECT a FROM (SELECT * FROM t1) a1) v1 " +
            "   JOIN " +
            "   (SELECT b FROM (SELECT * FROM t2) a2) v2 " +
            "   ON (v1.a = v2.b) ";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            HashJoin[INNER | (a = b)]
              ├ Rename[a] AS v1
              │  └ Rename[a] AS a1
              │    └ Collect[doc.t1 | [a] | true]
              └ Rename[b] AS v2
                └ Rename[b] AS a2
                  └ Collect[doc.t2 | [b] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_columns_used_in_nl_join_condition_are_not_duplicated_in_outputs() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T2_DEFINITION);

        String stmt =
            "SELECT * FROM " +
            "   (SELECT a FROM (SELECT * FROM t1) a1) v1 " +
            "   JOIN " +
            "   (SELECT b FROM (SELECT * FROM t2) a2) v2 " +
            "   ON (v1.a > v2.b) ";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            """
            NestedLoopJoin[INNER | (a > b)]
              ├ Rename[a] AS v1
              │  └ Rename[a] AS a1
              │    └ Collect[doc.t1 | [a] | true]
              └ Rename[b] AS v2
                └ Rename[b] AS a2
                  └ Collect[doc.t2 | [b] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_collect_execution_plan_is_narrowed_to_matching_generated_partition_columns() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(
                "create table doc.parted_by_generated (" +
                "   ts timestamp without time zone, " +
                "   p as date_trunc('month', ts) " +
                ") partitioned by (p)",
                singletonList("1577836800000"),
                singletonList("1580515200000")
            );

        String expectedPartitionUUID = clusterService.state().metadata().getIndex(
            new RelationName("doc", "parted_by_generated"), List.of("1580515200000"), true, IndexMetadata::getIndexUUID);

        String stmt = "SELECT * FROM parted_by_generated WHERE ts >= '2020-02-01'";
        LogicalPlan plan = e.logicalPlan(stmt);
        String expectedPlan =
            "Collect[doc.parted_by_generated | [ts, p AS date_trunc('month', ts)] | (ts >= 1580515200000)]";
        assertThat(plan).isEqualTo(expectedPlan);

        Collect collect = (Collect) ((Merge) e.plan(stmt)).subPlan();;
        RoutedCollectPhase routedCollectPhase = (RoutedCollectPhase) collect.collectPhase();
        Symbol where = routedCollectPhase.where();
        assertThat(where).isSQL("(doc.parted_by_generated.ts >= 1580515200000)");
        assertThat(routedCollectPhase.routing().locations().values().stream()
            .flatMap(x -> x.keySet().stream())
            .collect(Collectors.toSet())).containsExactly(
                expectedPartitionUUID);
    }

    @Test
    public void test_select_where_id_and_seq_missing_primary_term() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        assertThatThrownBy(() -> e.plan("select id from users where id = 1 and _seq_no = 11"))
            .isExactlyInstanceOf(VersioningValidationException.class)
            .hasMessageContaining(VersioningValidationException.SEQ_NO_AND_PRIMARY_TERM_USAGE_MSG);
    }

    @Test
    public void test_select_where_seq_and_primary_term_missing_id() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        assertThatThrownBy(() -> e.plan("select id from users where _seq_no = 11 and _primary_term = 1"))
            .isExactlyInstanceOf(VersioningValidationException.class)
            .hasMessageContaining(VersioningValidationException.SEQ_NO_AND_PRIMARY_TERM_USAGE_MSG);
    }


    @Test
    public void test_filter_and_eval_on_get_operator_use_shard_projections() throws Exception {
        SQLExecutor e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge merge = e.plan("""
            SELECT count(*) FROM (
                SELECT
                    name
                FROM
                    users
                WHERE
                    id = 10 AND (name = 'bar' or name IS NULL)
                ) u
            """);
        Collect collect = (Collect) merge.subPlan();
        var pkLookup = (PKLookupPhase) collect.collectPhase();
        assertThat(pkLookup.projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(FilterProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(EvalProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(AggregationProjection.class));
        for (var projection : pkLookup.projections()) {
            assertThat(projection.requiredGranularity()).isEqualTo(RowGranularity.SHARD);
        }
    }

    @Test
    public void test_queries_in_count_operator_are_optimized() throws Exception {
        SQLExecutor e = SQLExecutor.of(clusterService)
            .addTable("create table tbl (xs array(varchar(1)))");

        CountPlan plan = e.plan("select count(*) from tbl where 'a' = ANY(xs)");
        assertThat(plan.countPhase().where()).isSQL("('a' = ANY(doc.tbl.xs))");
    }

    @Test
    public void test_collect_phase_narrows_shard_selection_based_on_clustered_by_columns() throws Exception {
        SQLExecutor e = SQLExecutor.of(clusterService)
            .addTable("create table tbl (x int, y int) clustered by (x) into 2 shards");

        Collect collect = e.plan("select * from tbl where x = 1");
        RoutedCollectPhase routedCollectPhase = (RoutedCollectPhase )collect.collectPhase();

        int numShards = routedCollectPhase.routing().locations().values().stream()
            .flatMap(x -> x.values().stream())
            .mapToInt(x -> x.size())
            .sum();
        assertThat(numShards).isEqualTo(1);
    }

    @Test
    public void test_filter_on_aliased_subselect_output() throws Exception {
        SQLExecutor e = SQLExecutor.of(clusterService)
            .addTable(T3.T1_DEFINITION);

        var stmt = "select * from (select i, true as b from t1) it where b";
        Collect collect = e.plan(stmt);
        RoutedCollectPhase routedCollectPhase = (RoutedCollectPhase) collect.collectPhase();

        assertThat(routedCollectPhase.where()).isLiteral(true);
    }

    @Test
    public void test_table_function_without_from_can_bind_parameters() {
        SQLExecutor e = SQLExecutor.of(clusterService);
        String stmt = "SELECT UNNEST(?)";
        Collect collect = e.plan(stmt, UUID.randomUUID(), 0, new RowN(new Object[] {null}));

        assertThat(collect.collectPhase().projections().get(0).projectionType()).isEqualTo(ProjectionType.PROJECT_SET);
        ProjectSetProjection projectSetProjection = (ProjectSetProjection) collect.collectPhase().projections().get(0);
        assertThat(((Function) projectSetProjection.tableFunctions().get(0)).arguments().get(0))
            .isLiteral(null); // used to be unbound ParameterSymbol
    }

    @Test
    public void test_non_recursive_with_is_rewritten_to_nested_subselects() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table t1 (x int)");
        var withPlan = e.logicalPlan(
            "WITH" +
                " r AS (SELECT x FROM t1)," +
                " s AS (SELECT x FROM r) " +
                "SELECT * FROM s");

        var subSelectPlan = e.logicalPlan(
                "SELECT * FROM (SELECT x FROM (SELECT x FROM t1) AS r) AS s");

        assertThat(withPlan).isEqualTo(subSelectPlan);
    }

    @Test
    public void test_non_recursive_nested_with() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table t1 (x int)")
            .addTable("create table t2 (x int)");
        var withPlan = e.logicalPlan(
            "WITH" +
                " u AS (SELECT * FROM t1)," +
                " v AS (WITH u AS (SELECT * FROM t2) SELECT * FROM u) " +
                "SELECT * FROM u, v");

        var subSelectPlan = e.logicalPlan(
            "SELECT * FROM" +
                " (SELECT * FROM t1) AS u," +
                " (SELECT x FROM (SELECT x FROM t2) AS u) AS v");

        assertThat(withPlan).isEqualTo(subSelectPlan);
    }

    @Test
    public void test_filter_on_object_col_is_pushed_down_to_collect_with_view() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table tbl (o object as (a text, ts timestamp))")
            .addView(new RelationName("doc", "v"), "select * from tbl where o['a'] = 'x'");
        LogicalPlan logicalPlan = e.logicalPlan("select * from v where o['ts'] < 1682489868000::timestamp");
        assertThat(logicalPlan).hasOperators(
            "Rename[o] AS doc.v",
            "  └ Collect[doc.tbl | [o] | ((o['ts'] < 1682489868000) AND (o['a'] = 'x'))]"
        );
    }

    @Test
    public void test_filter_on_aliased_object_col_in_view_is_pushed_down_to_collect() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table tbl (o object as (a text, b text))")
            .addView(new RelationName("doc", "v1"), "select o['b'] as b from tbl where o['a'] = 'x'")
            .addView(new RelationName("doc", "v2"), "select substr(o['b'], 0, 1) as b from tbl where o['a'] = 'x'");
        LogicalPlan plan1 = e.logicalPlan("select * from v1 where b = 'y'");
        assertThat(plan1).hasOperators(
            "Rename[b] AS doc.v1",
            "  └ Collect[doc.tbl | [o['b'] AS b] | ((o['b'] AS b = 'y') AND (o['a'] = 'x'))]"
        );

        LogicalPlan plan2 = e.logicalPlan("select * from v1 where substr(b, 0, 1) = 'y'");
        assertThat(plan2).hasOperators(
            "Rename[b] AS doc.v1",
            "  └ Collect[doc.tbl | [o['b'] AS b] | ((substr(o['b'] AS b, 0, 1) = 'y') AND (o['a'] = 'x'))]"
        );

        LogicalPlan plan3 = e.logicalPlan("select * from v2 where substr(b, 0, 1) = 'y'");
        assertThat(plan3).hasOperators(
            "Rename[b] AS doc.v2",
            "  └ Collect[doc.tbl | [substr(o['b'], 0, 1) AS b] | ((substr(substr(o['b'], 0, 1) AS b, 0, 1) = 'y') AND (o['a'] = 'x'))]"
        );
    }

    @Test
    public void test_duplicate_aggregate_filter_expression_on_top_of_alias() throws Exception {
        var e = SQLExecutor.of(clusterService);
        String stmt = """
             SELECT
                alias1.country,
                MAX(height) FILTER (WHERE height>0) as max_height,
                MAX(prominence) FILTER (WHERE height>0) as max_prominence
            FROM
                sys.summits alias1
            GROUP BY
                alias1.country
            LIMIT 100;
            """;

        LogicalPlan logicalPlan = e.logicalPlan(stmt);
        assertThat(logicalPlan).hasOperators(
            "Eval[country, max(height) FILTER (WHERE (height > 0)) AS max_height, max(prominence) FILTER (WHERE (height > 0)) AS max_prominence]",
            "  └ Limit[100;0]",
            "    └ GroupHashAggregate[country | max(height) FILTER (WHERE (height > 0)), max(prominence) FILTER (WHERE (height > 0))]",
            "      └ Rename[height, (height > 0), prominence, country] AS alias1",
            "        └ Collect[sys.summits | [height, (height > 0), prominence, country] | true]"
        );
    }

    @Test
    public void test_float_and_double_implicit_cast_dont_hang_on_range_validation() throws Exception {
        var e = SQLExecutor.of(clusterService);

        // Used to hang in the value range validation in FloatType.implicitCast.
        LogicalPlan logicalPlan = e.logicalPlan("SELECT EXP(-1110102730.1852759636)::float");
        assertThat(logicalPlan).hasOperators("Eval[0.0]", "  └ TableFunction[empty_row | [] | true]");

        // Used to hang in the value range validation in DoubleType.implicitCast.
        logicalPlan = e.logicalPlan("SELECT EXP(-1110102730.1852759636)::double");
        assertThat(logicalPlan).hasOperators("Eval[0.0]", "  └ TableFunction[empty_row | [] | true]");
    }

    // tracks a bug: https://github.com/crate/crate/issues/17266
    @Test
    public void test_binding_same_params_to_pk_filtering() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table tbl (x int primary key)");
        Collect plan = e.plan("SELECT * FROM tbl WHERE x = ? OR x = ?", UUID.randomUUID(), 10, new RowN(1, 1));
        assertThat(plan.collectPhase()).isInstanceOf(PKLookupPhase.class);
        Collection<SequencedSet<PKAndVersion>> pkAndVersions = ((PKLookupPhase) plan.collectPhase())
            .getIdsByShardId("n1").values();
        assertThat(pkAndVersions).hasSize(1);
        assertThat(pkAndVersions.iterator().next()).hasSize(1);
    }

    // tracks a bug: https://github.com/crate/crate/issues/17266
    @Test
    public void test_binding_same_params_to_primary_term_and_seq_no_filtering() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table tbl (x int primary key)");
        Collect plan = e.plan("""
            SELECT * FROM tbl
            WHERE x = 10 AND ((_seq_no = ? AND _primary_term = ?) OR (_seq_no = ? AND _primary_term = ?))
            """,
            UUID.randomUUID(), 10, new RowN(1, 2, 1, 2));
        assertThat(plan.collectPhase()).isInstanceOf(PKLookupPhase.class);
        Collection<SequencedSet<PKAndVersion>> pkAndVersions = ((PKLookupPhase) plan.collectPhase())
            .getIdsByShardId("n1").values();
        assertThat(pkAndVersions).hasSize(1);
        assertThat(pkAndVersions.iterator().next()).hasSize(1);
    }

    @Test
    public void test_join_condition_on_object_subscript_with_same_name() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table t1 (o object as (x int))")
            .addTable("create table t2 (o object as (x int))");
        String statement =
            """
            WITH cte as (SELECT * FROM t1)
            SELECT
                t2.o
            FROM
                t2
                INNER JOIN cte on t2.o['x'] = cte.o['x']
            """;
        LogicalPlan logicalPlan = e.logicalPlan(statement);
        assertThat(logicalPlan).hasOperators(
            "Eval[o]",
            "  └ HashJoin[INNER | (o['x'] = o['x'])]",
            "    ├ Collect[doc.t2 | [o, o['x']] | true]",
            "    └ Rename[o] AS cte",
            "      └ Collect[doc.t1 | [o] | true]"
        );
        Join join = e.plan(statement);
        // join inputs are left.outputs() + right.outputs()
        //   [o, o['x'], o]
        //    0, 1,      2
        assertThat(join.joinPhase().joinCondition()).isSQL("(INPUT(1) = INPUT(2)['x'])");
    }

    @Test
    public void test_order_by_null_or_literals_is_pruned() throws Exception {
        var executor = SQLExecutor.of(clusterService);
        QueriedSelectRelation relation = executor.analyze(
            "select * from sys.summits order by (select null)"
        );
        assertThat(relation.orderBy().orderBySymbols()).satisfiesExactly(
            x -> assertThat(x).isExactlyInstanceOf(SelectSymbol.class)
        );
        // Collect#build prunes out literals
        Collect plan = executor.plan("select * from sys.summits order by (select null)");
        assertThat(plan.orderBy()).isNull();
        assertThat(((RoutedCollectPhase) plan.collectPhase()).orderBy()).isNull();

        relation = executor.analyze(
            "select * from sys.summits order by null"
        );
        assertThat(relation.orderBy().orderBySymbols()).satisfiesExactly(
            x -> assertThat(x).isLiteral(null)
        );
        plan = executor.plan("select * from sys.summits order by null");
        assertThat(plan.orderBy()).isNull();
        assertThat(((RoutedCollectPhase) plan.collectPhase()).orderBy()).isNull();
    }

    @Test
    public void test_can_use_param_placeholder_in_having_aggregation() throws Exception {
        var e = SQLExecutor.of(clusterService);
        Collect collect = e.plan(
            "select 1 from sys.summits group by height having count(?) = ?",
            UUID.randomUUID(), 1, new RowN("foo", 10)
        );
        assertThat(collect.collectPhase().projections()).satisfiesExactly(
            x -> assertThat(x).isExactlyInstanceOf(GroupProjection.class),
            x -> {
                assertThat(x).isExactlyInstanceOf(FilterProjection.class);
                Symbol query = ((FilterProjection) x).query();
                assertThat(query).isFunction(
                    EqOperator.NAME,
                    arg1 -> assertThat(arg1).isInputColumn(1),
                    arg1 -> assertThat(arg1).isLiteral(10L)
                );
            },
            x -> assertThat(x).isExactlyInstanceOf(EvalProjection.class)
        );
    }


    @Test
    public void test_removes_redundant_casts_on_collect_symbols() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable("create table tbl (x varchar(3))");
        Collect collect = e.plan("select max(x) from tbl");
        assertThat(collect.collectPhase().toCollect()).satisfiesExactly(
            x -> assertThat(x).isReference()
                    .hasName("x")
                    .hasType(StringType.of(3))
        );
    }

    @Test
    public void test_limit_and_offset_have_bound_checks() throws Exception {
        var e = SQLExecutor.of(clusterService);
        String stmt1 = "select * from generate_series(1, 10) as t (x) limit 4294967298";
        assertThatThrownBy(() -> e.plan(stmt1))
            .isExactlyInstanceOf(ConversionException.class)
            .hasMessage("Cannot cast value `4294967298` to type `integer`");

        String stmt2 = "select * from generate_series(1, 10) as t (x) limit 2 offset 4294967298";
        assertThatThrownBy(() -> e.plan(stmt2))
            .isExactlyInstanceOf(ConversionException.class)
            .hasMessage("Cannot cast value `4294967298` to type `integer`");
    }

    @Test
    public void test_distinct_with_offset_but_no_limit_does_not_use_limit_distinct_operator() throws Exception {
        var e = SQLExecutor.of(clusterService);
        LogicalPlan plan = e.logicalPlan("select distinct mountain from sys.summits offset 1");
        assertThat(plan).hasOperators(
            "Limit[-1;1]",
            "  └ GroupHashAggregate[mountain]",
            "    └ Collect[sys.summits | [mountain] | true]"
        );
    }

    @Test
    public void test_offset_without_limit_on_distributed_group_by_is_applied_once_on_handler() throws Exception {
        var e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        Merge handlerMerge = e.plan("select name from users group by name offset 1");
        assertThat(handlerMerge.mergePhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitAndOffsetProjection.class);
                assertThat(((LimitAndOffsetProjection) p).limit()).isEqualTo(-1);
                assertThat(((LimitAndOffsetProjection) p).offset()).isEqualTo(1);
            }
        );
        Merge distributedMerge = (Merge) handlerMerge.subPlan();
        assertThat(distributedMerge.mergePhase().projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(GroupProjection.class)
        );

        handlerMerge = e.plan("select other_id from users group by other_id order by other_id offset 1");
        assertThat(handlerMerge.mergePhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitAndOffsetProjection.class);
                assertThat(((LimitAndOffsetProjection) p).limit()).isEqualTo(-1);
                assertThat(((LimitAndOffsetProjection) p).offset()).isEqualTo(1);
            }
        );
        distributedMerge = (Merge) handlerMerge.subPlan();
        assertThat(distributedMerge.mergePhase().projections()).satisfiesExactly(
            p -> assertThat(p).isExactlyInstanceOf(GroupProjection.class),
            p -> assertThat(p).isExactlyInstanceOf(OrderedLimitAndOffsetProjection.class)
        );
    }

    @Test
    public void test_limit_distinct_without_limit_keeps_offset() throws Exception {
        var e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        LogicalPlan plan = e.logicalPlan("select other_id, name from users group by other_id, name offset 1");
        assertThat(plan).hasOperators(
            "LimitDistinct[-1;1 | [other_id, name]]",
            "  └ Collect[doc.users | [other_id, name] | true]"
        );

        String stmt = "select distinct other_id from users offset 1";
        plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(
            "LimitDistinct[-1;1 | [other_id]]",
            "  └ Collect[doc.users | [other_id] | true]"
        );
        Merge merge = e.plan(stmt);
        assertThat(((Collect) merge.subPlan()).collectPhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class);
                assertThat(((LimitDistinctProjection) p).limit()).isEqualTo(-1);
            }
        );
        assertThat(merge.mergePhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class);
                assertThat(((LimitDistinctProjection) p).limit()).isEqualTo(-1);
            },
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitAndOffsetProjection.class);
                assertThat(((LimitAndOffsetProjection) p).limit()).isEqualTo(-1);
                assertThat(((LimitAndOffsetProjection) p).offset()).isEqualTo(1);
            }
        );
    }

    @Test
    public void test_limit_distinct_supports_null_limit_and_null_offset() throws Exception {
        var e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        String stmt = "select distinct other_id from users limit ? offset 1";
        var plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(
            "LimitDistinct[$1;1 | [other_id]]",
            "  └ Collect[doc.users | [other_id] | true]"
        );
        Merge merge = e.plan(stmt, UUID.randomUUID(), 0, new RowN(new Object[] {null}));
        assertThat(((Collect) merge.subPlan()).collectPhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class);
                assertThat(((LimitDistinctProjection) p).limit()).isEqualTo(-1);
            }
        );
        assertThat(merge.mergePhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class);
                assertThat(((LimitDistinctProjection) p).limit()).isEqualTo(-1);
            },
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitAndOffsetProjection.class);
                assertThat(((LimitAndOffsetProjection) p).limit()).isEqualTo(-1);
                assertThat(((LimitAndOffsetProjection) p).offset()).isEqualTo(1);
            }
        );

        merge = e.plan("select distinct other_id from users limit 5 offset null");
        assertThat(merge.mergePhase().projections()).satisfiesExactly(
            p -> {
                assertThat(p).isExactlyInstanceOf(LimitDistinctProjection.class);
                assertThat(((LimitDistinctProjection) p).limit()).isEqualTo(5);
            }
        );
    }

    @Test
    public void test_limit_distinct_has_bound_checks() throws Exception {
        var e = SQLExecutor.of(clusterService);
        String stmt1 = "select distinct mountain from sys.summits limit 4294967298";
        assertThatThrownBy(() -> e.plan(stmt1))
            .isExactlyInstanceOf(ConversionException.class)
            .hasMessage("Cannot cast value `4294967298` to type `integer`");
    }

    // https://github.com/crate/crate/issues/20960
    @Test
    public void test_limit_distinct_binds_subqueries_and_parameters_in_outputs() throws Exception {
        var e = SQLExecutor.of(clusterService)
            .addTable(TableDefinitions.USER_TABLE_DEFINITION);

        // Without FROM or with a sub-relation the source doesn't output the expression, LimitDistinct evaluates it
        assertLimitDistinctOutputIsBound(
            e,
            "select distinct (1 in (select id from users)) as c offset 1",
            Row.EMPTY,
            List.of(1L),
            "(1 = ANY([1]))"
        );
        assertLimitDistinctOutputIsBound(
            e,
            "select distinct other_id + (select max(id) from users) from (select other_id, id from users) t limit 1",
            Row.EMPTY,
            1L,
            "(INPUT(0) + 1)"
        );
        assertLimitDistinctOutputIsBound(
            e,
            "select distinct other_id + ? from (select other_id, id from users) t limit 1",
            new Row1(1L),
            null,
            "(INPUT(0) + 1)"
        );
    }

    private static void assertLimitDistinctOutputIsBound(SQLExecutor e,
                                                         String stmt,
                                                         Row params,
                                                         Object subQueryValue,
                                                         String expectedOutput) {
        LogicalPlan plan = e.logicalPlan(stmt);
        SubQueryResults subQueryResults = new SubQueryResults(
            plan.dependencies().values().stream().collect(Collectors.toMap(s -> s, _ -> subQueryValue)));
        Collect collect = (Collect) plan.build(
            mock(DependencyCarrier.class), e.getPlannerContext(), Set.of(), new ProjectionBuilder(e.nodeCtx),
            -1, 0, null, null, params, subQueryResults);
        List<Projection> projections = collect.collectPhase().projections();
        assertThat(projections.get(0)).isExactlyInstanceOf(EvalProjection.class);
        assertThat(projections.get(0).outputs()).satisfiesExactly(isSQL(expectedOutput));
        assertThat(projections.get(1)).isExactlyInstanceOf(LimitDistinctProjection.class);
    }
}
