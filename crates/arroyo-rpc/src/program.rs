use crate::config::PartitionRouting;
use crate::grpc::api::{ArrowProgram, EdgeType};
use anyhow::{Result, anyhow, bail, ensure};
use std::collections::{HashMap, HashSet};

impl ArrowProgram {
    /// Arroyo task parallelism, independent of DataFusion's local partitions.
    pub fn effective_parallelism(
        &self,
        overrides: &HashMap<u32, u32>,
    ) -> Result<HashMap<u32, u32>> {
        let mut parallelism = self.tasks_per_node();
        for (&id, &value) in overrides {
            ensure!(
                value > 0,
                "invalid parallelism override {value} for node {id}"
            );
            let current = parallelism.get_mut(&id).ok_or_else(|| {
                anyhow::anyhow!("parallelism override references unknown node id {id}")
            })?;
            *current = value;
        }
        Ok(parallelism)
    }

    /// Checks that `routing` (by node id) applies to this program: it must only name nodes with
    /// partitioned input, and nodes that receive it forward must have their inputs' parallelism
    pub fn validate_partition_routing(
        &self,
        routing: &HashMap<u32, PartitionRouting>,
    ) -> Result<()> {
        let nodes: HashMap<_, _> = self.nodes.iter().map(|n| (n.node_index, n)).collect();
        let mut partitioned = HashSet::new();
        for edge in &self.edges {
            if edge.edge_type() != EdgeType::Partitioned {
                continue;
            }
            let [source, target] = [edge.source, edge.target].map(|i| {
                nodes
                    .get(&i)
                    .ok_or_else(|| anyhow!("edge references unknown node index {i}"))
            });
            let (source, target) = (source?, target?);
            partitioned.insert(target.node_id);

            ensure!(
                routing.get(&target.node_id) == Some(&PartitionRouting::Shuffle)
                    || source.parallelism == target.parallelism,
                "node {} receives its partitioned input forward, so it must have the parallelism \
                 of node {} (or use shuffle routing)",
                target.node_id,
                source.node_id
            );
        }
        if let Some(id) = routing.keys().find(|id| !partitioned.contains(id)) {
            bail!("partition routing references node {id}, which has no partitioned input");
        }
        Ok(())
    }

    /// Apply parallelism overrides in place, leaving unspecified nodes unchanged.
    pub fn update_parallelism(&mut self, overrides: &HashMap<u32, u32>) -> Result<()> {
        let parallelism = self.effective_parallelism(overrides)?;
        for node in &mut self.nodes {
            node.parallelism = parallelism[&node.node_id];
        }
        Ok(())
    }

    pub fn task_count(&self) -> usize {
        self.nodes
            .iter()
            .map(|node| node.parallelism as usize)
            .sum()
    }

    pub fn slots_required(&self) -> usize {
        self.nodes
            .iter()
            .map(|node| node.parallelism)
            .max()
            .unwrap_or(0) as usize
    }

    pub fn tasks_per_node(&self) -> HashMap<u32, u32> {
        self.nodes
            .iter()
            .map(|node| (node.node_id, node.parallelism))
            .collect()
    }
}
