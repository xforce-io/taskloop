//! Versioned planning method and checks for the mapping from requirements to work.
use super::{OrchestrationRegistry, PlanProposal};
use crate::{Error, Result, SkillPackage, json::digest};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const PLAN_COVERAGE_SCHEMA: &str = "plan-coverage@1";
pub const PLAN_COVERAGE_SKILL: &str = "plan-coverage@1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PlanCoverage {
    pub selection_reason: String,
    pub requirements: Vec<RequirementCoverage>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RequirementCoverage {
    pub requirement_id: String,
    pub work_nodes: Vec<String>,
    pub output: String,
    pub check: String,
}

impl PlanCoverage {
    /// Check the mapping against a structurally admitted proposal and the method's
    /// frozen lists of mandatory requirements and checks. The plan checker still
    /// has to judge whether the work and evidence actually satisfy the intention.
    pub fn validate(
        &self,
        proposal: &PlanProposal,
        required_requirements: &BTreeSet<String>,
        required_checks: &BTreeSet<String>,
    ) -> Result<()> {
        let fail = |path: String, message: &str| Error::new("plan_invalid", path, message);
        if self.selection_reason.trim().is_empty() {
            return Err(fail(
                "/coverage/selection_reason".into(),
                "explain the selected planning approach",
            ));
        }
        let mut seen = BTreeSet::new();
        for (index, row) in self.requirements.iter().enumerate() {
            let path = format!("/coverage/requirements/{index}");
            if !required_requirements.contains(&row.requirement_id)
                || !seen.insert(&row.requirement_id)
            {
                return Err(fail(
                    format!("{path}/requirement_id"),
                    "unknown or duplicate requirement",
                ));
            }
            let output = proposal.outputs.get(&row.output).ok_or_else(|| {
                fail(
                    format!("{path}/output"),
                    "required result has no public output",
                )
            })?;
            let work = row
                .work_nodes
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let dependencies = producing_nodes(proposal, &output.node_id);
            if work.is_empty()
                || work.len() != row.work_nodes.len()
                || !work.is_subset(&dependencies)
            {
                return Err(fail(
                    format!("{path}/work_nodes"),
                    "listed work must produce or feed the output",
                ));
            }
            if !required_checks.contains(&row.check)
                || !proposal
                    .checks
                    .get(&row.check)
                    .is_some_and(|check| check.targets.contains(&row.output))
            {
                return Err(fail(
                    format!("{path}/check"),
                    "required check does not target the mapped output",
                ));
            }
        }
        if let Some(missing) = required_requirements.iter().find(|id| !seen.contains(id)) {
            return Err(fail(
                "/coverage/requirements".into(),
                &format!("required item {missing} has no work, output and check mapping"),
            ));
        }
        Ok(())
    }
}

fn producing_nodes<'a>(proposal: &'a PlanProposal, producer: &'a str) -> BTreeSet<&'a str> {
    let mut dependencies = BTreeSet::new();
    let mut pending = vec![producer];
    while let Some(node_id) = pending.pop() {
        if let Some(node) = proposal.nodes.get(node_id)
            && dependencies.insert(node_id)
        {
            pending.extend(node.depends_on.iter().map(String::as_str));
        }
    }
    dependencies
}

pub fn register_plan_coverage(registry: &mut OrchestrationRegistry) -> Result<()> {
    registry.register_schema(
        PLAN_COVERAGE_SCHEMA,
        include_bytes!("../../resources/goal-methods/plan-coverage/plan-coverage.schema.json"),
    )?;
    let files = BTreeMap::from([(
        "SKILL.md".into(),
        include_bytes!("../../resources/goal-methods/plan-coverage/SKILL.md").to_vec(),
    )]);
    registry.register_skill(
        PLAN_COVERAGE_SKILL,
        SkillPackage {
            sha256: digest(&serde_json::to_vec(&files)?),
            files,
            version: "1.0.0".into(),
        },
    )
}
