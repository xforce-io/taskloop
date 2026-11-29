//! Use the same versioned clarification method from different application Profiles.
use super::{CheckInput, CheckInputPhase, OrchestrationRegistry};
use crate::{Error, Result, SkillPackage, json::digest};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const GOAL_BASIS_SCHEMA: &str = "goal-basis@1";
pub const GOAL_CLARIFICATION_SCHEMA: &str = "goal-clarification-response@1";
pub const GOAL_CLARIFICATION_SKILL: &str = "goal-clarification@1";

/// The versioned Goal method output, carried in an explicitly declared plan input.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GoalBasis {
    pub audience: Option<String>,
    pub purpose: Option<String>,
    pub deliverables: Vec<String>,
    pub scope: Vec<String>,
    pub non_goals: Vec<String>,
    pub constraints: Vec<String>,
    pub requirements: Vec<GoalRequirement>,
    pub assumptions: Vec<String>,
    pub unknowns: Vec<GoalUnknown>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GoalUnknown {
    pub missing: String,
    pub impact: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GoalRequirement {
    pub id: String,
    pub result: String,
    pub completion: String,
    pub origins: Vec<GoalOrigin>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GoalOrigin {
    Original,
    Input { field: String },
    Signal { signal_id: String },
    Inference { basis: String },
}

impl GoalBasis {
    /// Check the requirement identities and their provenance against Runtime-issued
    /// evidence. An independent checker must still decide whether the referenced
    /// facts actually support the proposed interpretation.
    pub fn validate_origins(&self, input: &CheckInput) -> Result<()> {
        if input.phase != CheckInputPhase::Plan {
            return Err(Error::new(
                "plan_invalid",
                "/goal_basis",
                "Goal basis origins must be validated before the plan is locked",
            ));
        }
        let mut ids = BTreeSet::new();
        for (index, requirement) in self.requirements.iter().enumerate() {
            let path = format!("/goal_basis/requirements/{index}");
            if !ids.insert(&requirement.id) {
                return Err(Error::new(
                    "plan_invalid",
                    format!("{path}/id"),
                    "duplicate requirement id",
                ));
            }
            for (origin_index, origin) in requirement.origins.iter().enumerate() {
                let reference = match origin {
                    GoalOrigin::Original | GoalOrigin::Inference { .. } => continue,
                    GoalOrigin::Input { field } => format!("goal-input:{field}"),
                    GoalOrigin::Signal { signal_id } => format!("planning-signal:{signal_id}"),
                };
                if !input.evidence_refs.contains(&reference) {
                    return Err(Error::new(
                        "plan_invalid",
                        format!("{path}/origins/{origin_index}"),
                        "origin was not supplied by the Runtime for this plan check",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Register the method resources before freezing the application's registry.
/// The application selects which Planner and input ports consume them.
pub fn register_goal_clarification(registry: &mut OrchestrationRegistry) -> Result<()> {
    registry.register_schema(
        GOAL_BASIS_SCHEMA,
        include_bytes!("../../resources/goal-methods/goal-clarification/goal-basis.schema.json"),
    )?;
    registry.register_schema(
        GOAL_CLARIFICATION_SCHEMA,
        include_bytes!(
            "../../resources/goal-methods/goal-clarification/goal-clarification.schema.json"
        ),
    )?;
    let files = BTreeMap::from([(
        "SKILL.md".into(),
        include_bytes!("../../resources/goal-methods/goal-clarification/SKILL.md").to_vec(),
    )]);
    registry.register_skill(
        GOAL_CLARIFICATION_SKILL,
        SkillPackage {
            sha256: digest(&serde_json::to_vec(&files)?),
            files,
            version: "1.0.0".into(),
        },
    )
}
