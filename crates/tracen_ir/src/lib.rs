//! Core intermediate representation shared across tracker engine crates.
//!
//! The types in this crate stay domain agnostic and encode the deterministic API surface of the
//! engine: tracker definitions, normalized events, query inputs, and output envelopes.

use std::{collections, fmt};

// Error handling modules (Phase 1)
pub mod error;
pub mod schema_validation;

/// Uniquely identifies a tracker configuration.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TrackerId(String);

impl TrackerId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TrackerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Uniquely identifies an event appended to a tracker.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct EventId(String);

impl EventId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Timestamp in milliseconds since epoch.
#[derive(
    Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Current UTC clock time at millisecond precision.
    pub fn now() -> Self {
        let nanos = time::OffsetDateTime::now_utc().unix_timestamp_nanos();
        Self(nanos.div_euclid(1_000_000) as i64)
    }

    pub fn new(epoch_ms: i64) -> Self {
        Self(epoch_ms)
    }

    pub fn as_millis(&self) -> i64 {
        self.0
    }
}

impl From<i64> for Timestamp {
    fn from(value: i64) -> Self {
        Timestamp::new(value)
    }
}

/// Semantic version attached to tracker definitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TrackerVersion {
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
}

impl TrackerVersion {
    pub const fn new(major: u32, minor: u32, patch: u32) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }
}

impl Default for TrackerVersion {
    fn default() -> Self {
        Self::new(1, 0, 0)
    }
}

/// Schema field type supported by tracker payloads.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum FieldType {
    Text,
    Float,
    Int,
    Bool,
    Duration,
    Timestamp,
    Enum(Vec<String>),
}

/// Field specification declared in DSL schema.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FieldDefinition {
    pub name: String,
    pub field_type: FieldType,
    pub optional: bool,
    pub default_value: Option<serde_json::Value>,
    #[serde(default)]
    pub reference: Option<FieldReference>,
}

/// Catalog reference declared on an event payload field.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FieldReference {
    pub catalog: String,
    pub field: String,
}

/// Scalar and conditional expression model used by derives/metrics/alerts.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Expression {
    Number(f64),
    Int(i64),
    Bool(bool),
    Text(String),
    Null,
    Field(String),
    Binary {
        op: BinaryOperator,
        left: Box<Expression>,
        right: Box<Expression>,
    },
    Conditional {
        condition: Box<Condition>,
        then_expr: Box<Expression>,
        else_expr: Box<Expression>,
    },
    Function {
        name: String,
        args: Vec<Expression>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum BinaryOperator {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Condition {
    True,
    False,
    Comparison {
        op: ComparisonOperator,
        left: Box<Expression>,
        right: Box<Expression>,
    },
    And(Vec<Condition>),
    Or(Vec<Condition>),
    Not(Box<Condition>),
}

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ComparisonOperator {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// Derived field declaration.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DeriveDefinition {
    pub name: String,
    pub expr: Expression,
}

/// A named invariant checked when an event is accepted.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ValidationDefinition {
    pub name: String,
    pub condition: Condition,
}

/// Supported time grains for aggregations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TimeGrain {
    Day,
    Week,
    Month,
    Quarter,
    Year,
    AllTime,
    Custom,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AggregationFunc {
    Sum,
    Max,
    Min,
    Avg,
    Count,
    DistinctCount,
    WeightedAvg,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum GroupByDimension {
    Field(String),
    Time(TimeGrain),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum FilterOperator {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// Representation strategy for grouped metric keys in query output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum GroupKeyEncoding {
    #[default]
    /// Keep legacy pipe-joined string grouping keys.
    Legacy,
    /// Encode grouped keys as a serialized JSON array to avoid delimiter collisions.
    Structured,
}

/// Aggregation declared for one metric.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AggregationDefinition {
    pub func: AggregationFunc,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<Expression>,
    pub target: Option<Expression>,
    pub group_by: Vec<GroupByDimension>,
    pub over: Option<TimeGrain>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MetricDefinition {
    pub name: String,
    pub aggregation: AggregationDefinition,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AlertDefinition {
    pub name: String,
    pub expr: Expression,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PlanningStrategyDefinition {
    pub name: String,
    pub params: collections::BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Default)]
pub struct PlanningDefinition {
    pub strategies: Vec<PlanningStrategyDefinition>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
pub struct EventPlansDefinition {
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ViewDefinition {
    pub name: String,
    pub params: collections::BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemaFieldDefinition {
    pub name: String,
    pub type_ref: String,
    pub optional: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PackTypeKind {
    #[default]
    Object,
    Enum,
    Alias,
}

fn default_emit_ts() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PackTypeDefinition {
    pub name: String,
    #[serde(default)]
    pub kind: PackTypeKind,
    #[serde(default = "default_emit_ts")]
    pub emit_ts: bool,
    #[serde(default)]
    pub emit_rust: bool,
    #[serde(default)]
    pub contract: Option<String>,
    #[serde(default)]
    pub fields: Vec<SchemaFieldDefinition>,
    #[serde(default)]
    pub variants: Vec<String>,
    #[serde(default)]
    pub target: Option<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct HelperDefinition {
    pub name: String,
    #[serde(default)]
    pub compat_ts_name: Option<String>,
    #[serde(default)]
    pub compat_native_name: Option<String>,
    #[serde(default)]
    pub fallible: bool,
    #[serde(default)]
    pub params: Vec<SchemaFieldDefinition>,
    pub return_type: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ImportDefinition {
    pub name: String,
    #[serde(default)]
    pub compat_ts_name: Option<String>,
    #[serde(default)]
    pub compat_native_name: Option<String>,
    #[serde(default)]
    pub fallible: bool,
    #[serde(default)]
    pub params: Vec<SchemaFieldDefinition>,
    pub return_type: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExternTsItemDefinition {
    pub name: String,
    pub rust_type: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExternTsImportDefinition {
    pub module: String,
    #[serde(default)]
    pub items: Vec<ExternTsItemDefinition>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ViewCompatDefinition {
    pub view: String,
    #[serde(default)]
    pub metric_alias_type: Option<String>,
    #[serde(default)]
    pub group_by_alias_type: Option<String>,
    #[serde(default)]
    pub pack_query_type: Option<String>,
    #[serde(default)]
    pub point_type: Option<String>,
    #[serde(default)]
    pub totals_type: Option<String>,
    #[serde(default)]
    pub query_filter_field: Option<String>,
    #[serde(default)]
    pub query_filter_type: Option<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Default)]
pub struct CompatDefinition {
    #[serde(default)]
    pub tracker_id_override: Option<String>,
    #[serde(default)]
    pub ts_dsl_contract: Option<String>,
    #[serde(default)]
    pub ts_api_contract: Option<String>,
    #[serde(default)]
    pub ts_domain_contract: Option<String>,
    #[serde(default)]
    pub analytics_capabilities_type: Option<String>,
    #[serde(default)]
    pub native_exports: collections::BTreeMap<String, String>,
    #[serde(default)]
    pub view_aliases: Vec<ViewCompatDefinition>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CatalogEntryDefinition {
    pub name: String,
    #[serde(default)]
    pub base_source: Option<String>,
    #[serde(default)]
    pub compat_base_type: Option<String>,
    #[serde(default)]
    pub compat_overlay_type: Option<String>,
    #[serde(default)]
    pub compat_overlay_source_type: Option<String>,
    #[serde(default)]
    pub validate_helper: Option<String>,
    #[serde(default)]
    pub fields: Vec<SchemaFieldDefinition>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FilterDefinition {
    pub key: String,
    pub field: String,
    pub op: FilterOperator,
    pub type_ref: String,
    pub optional: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ReadModelDefinition {
    pub name: String,
    #[serde(default)]
    pub query_type: Option<String>,
    #[serde(default)]
    pub response_type: Option<String>,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub params: Vec<SchemaFieldDefinition>,
    #[serde(default)]
    pub filters: Vec<FilterDefinition>,
    #[serde(default)]
    pub fields: Option<Vec<SchemaFieldDefinition>>,
}

/// Result of compiling tracker DSL into validated IR.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TrackerDefinition {
    tracker_id: TrackerId,
    #[serde(default)]
    tracker_id_override: Option<String>,
    tracker_name: String,
    version: TrackerVersion,
    dsl: String,
    fields: Vec<FieldDefinition>,
    derives: Vec<DeriveDefinition>,
    metrics: Vec<MetricDefinition>,
    alerts: Vec<AlertDefinition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    validations: Vec<ValidationDefinition>,
    planning: Option<PlanningDefinition>,
    event_plans: Option<EventPlansDefinition>,
    #[serde(default)]
    views: Vec<ViewDefinition>,
    #[serde(default)]
    catalog: Vec<CatalogEntryDefinition>,
    #[serde(default)]
    read_models: Vec<ReadModelDefinition>,
    #[serde(default)]
    types: Vec<PackTypeDefinition>,
    #[serde(default)]
    helpers: Vec<HelperDefinition>,
    #[serde(default)]
    imports: Vec<ImportDefinition>,
    #[serde(default)]
    extern_ts: Vec<ExternTsImportDefinition>,
    #[serde(default)]
    compat: Option<CompatDefinition>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TrackerDefinitionInput {
    #[serde(default)]
    pub tracker_id_override: Option<String>,
    pub tracker_name: String,
    pub version: TrackerVersion,
    pub dsl: String,
    pub fields: Vec<FieldDefinition>,
    pub derives: Vec<DeriveDefinition>,
    pub metrics: Vec<MetricDefinition>,
    pub alerts: Vec<AlertDefinition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub validations: Vec<ValidationDefinition>,
    pub planning: Option<PlanningDefinition>,
    pub event_plans: Option<EventPlansDefinition>,
    #[serde(default)]
    pub views: Vec<ViewDefinition>,
    #[serde(default)]
    pub catalog: Vec<CatalogEntryDefinition>,
    #[serde(default)]
    pub read_models: Vec<ReadModelDefinition>,
    #[serde(default)]
    pub types: Vec<PackTypeDefinition>,
    #[serde(default)]
    pub helpers: Vec<HelperDefinition>,
    #[serde(default)]
    pub imports: Vec<ImportDefinition>,
    #[serde(default)]
    pub extern_ts: Vec<ExternTsImportDefinition>,
    #[serde(default)]
    pub compat: Option<CompatDefinition>,
}

impl TrackerDefinition {
    pub fn new(input: TrackerDefinitionInput) -> Self {
        let TrackerDefinitionInput {
            tracker_id_override,
            tracker_name,
            version,
            dsl,
            fields,
            derives,
            metrics,
            alerts,
            validations,
            planning,
            event_plans,
            views,
            catalog,
            read_models,
            types,
            helpers,
            imports,
            extern_ts,
            compat,
        } = input;
        let tracker_id =
            build_tracker_id(&tracker_name, version, &dsl, tracker_id_override.as_deref());
        Self {
            tracker_id,
            tracker_id_override,
            tracker_name,
            version,
            dsl,
            fields,
            derives,
            metrics,
            alerts,
            validations,
            planning,
            event_plans,
            views,
            catalog,
            read_models,
            types,
            helpers,
            imports,
            extern_ts,
            compat,
        }
    }

    pub fn tracker_id(&self) -> &TrackerId {
        &self.tracker_id
    }

    pub fn tracker_name(&self) -> &str {
        &self.tracker_name
    }

    pub fn tracker_id_override(&self) -> Option<&str> {
        self.tracker_id_override.as_deref()
    }

    pub fn version(&self) -> TrackerVersion {
        self.version
    }

    pub fn dsl(&self) -> &str {
        &self.dsl
    }

    pub fn fields(&self) -> &[FieldDefinition] {
        &self.fields
    }

    pub fn derives(&self) -> &[DeriveDefinition] {
        &self.derives
    }

    pub fn metrics(&self) -> &[MetricDefinition] {
        &self.metrics
    }

    pub fn validations(&self) -> &[ValidationDefinition] {
        &self.validations
    }

    pub fn alerts(&self) -> &[AlertDefinition] {
        &self.alerts
    }

    pub fn planning(&self) -> Option<&PlanningDefinition> {
        self.planning.as_ref()
    }

    pub fn event_plans(&self) -> Option<&EventPlansDefinition> {
        self.event_plans.as_ref()
    }

    pub fn views(&self) -> &[ViewDefinition] {
        &self.views
    }

    pub fn catalog(&self) -> &[CatalogEntryDefinition] {
        &self.catalog
    }

    pub fn read_models(&self) -> &[ReadModelDefinition] {
        &self.read_models
    }

    pub fn types(&self) -> &[PackTypeDefinition] {
        &self.types
    }

    pub fn helpers(&self) -> &[HelperDefinition] {
        &self.helpers
    }

    pub fn imports(&self) -> &[ImportDefinition] {
        &self.imports
    }

    pub fn extern_ts(&self) -> &[ExternTsImportDefinition] {
        &self.extern_ts
    }

    pub fn compat(&self) -> Option<&CompatDefinition> {
        self.compat.as_ref()
    }
}

fn build_tracker_id(
    name: &str,
    version: TrackerVersion,
    dsl: &str,
    tracker_id_override: Option<&str>,
) -> TrackerId {
    match tracker_id_override {
        Some(value) => TrackerId::new(value.to_string()),
        None => {
            let hash = blake3::hash(dsl.as_bytes()).to_hex();
            let normalized = name
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>()
                .to_lowercase();
            TrackerId::new(format!("{}_v{}_{}", normalized, version.major, &hash[..8]))
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct EventPlan {
    pub id: String,
    pub name: String,
    pub revision: u64,
    #[serde(default)]
    pub description: Option<String>,
    pub items: Vec<EventPlanItem>,
    #[serde(default)]
    pub meta: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct EventPlanItem {
    pub id: String,
    #[serde(default)]
    pub payload: serde_json::Value,
    #[serde(default)]
    pub meta: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct EventDraft {
    pub plan_id: String,
    pub plan_revision: u64,
    pub plan_item_id: String,
    pub payload: serde_json::Value,
    #[serde(default)]
    pub meta: serde_json::Value,
}

/// Normalized event shape consumed by the engine.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct NormalizedEvent {
    event_id: EventId,
    tracker_id: TrackerId,
    ts: Timestamp,
    payload: serde_json::Value,
    meta: serde_json::Value,
}

impl NormalizedEvent {
    pub fn new(
        event_id: EventId,
        tracker_id: TrackerId,
        ts: Timestamp,
        payload: serde_json::Value,
        meta: serde_json::Value,
    ) -> Self {
        Self {
            event_id,
            tracker_id,
            ts,
            payload,
            meta,
        }
    }

    pub fn event_id(&self) -> &EventId {
        &self.event_id
    }

    pub fn tracker_id(&self) -> &TrackerId {
        &self.tracker_id
    }

    pub fn ts(&self) -> Timestamp {
        self.ts
    }

    pub fn payload(&self) -> &serde_json::Value {
        &self.payload
    }

    pub fn payload_mut(&mut self) -> &mut serde_json::Value {
        &mut self.payload
    }

    pub fn meta(&self) -> &serde_json::Value {
        &self.meta
    }
}

/// Time window filter applied during compute/simulate queries.
#[derive(Copy, Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct TimeWindow {
    pub start: Timestamp,
    pub end: Timestamp,
}

impl TimeWindow {
    pub fn contains(&self, ts: Timestamp) -> bool {
        ts >= self.start && ts <= self.end
    }
}

/// Query input for compute/simulate.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Query {
    pub time_window: Option<TimeWindow>,
    #[serde(default)]
    pub grains: Vec<TimeGrain>,
    /// Optional precision for numeric metric outputs (defaults to 2 decimal places).
    #[serde(default)]
    pub metric_precision: Option<u8>,
    /// Group-key encoding strategy for grouped metric output.
    #[serde(default)]
    pub group_key_encoding: GroupKeyEncoding,
}

/// Engine output returned by stateless compute.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, Default)]
pub struct EngineOutput {
    pub total_events: usize,
    pub window_events: usize,
    pub metrics: collections::BTreeMap<String, serde_json::Value>,
    pub alerts: Vec<serde_json::Value>,
}

/// Delta emitted by incremental apply/simulate.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, Default)]
pub struct EngineOutputDelta {
    pub total_events_delta: isize,
    pub metrics: collections::BTreeMap<String, serde_json::Value>,
}

/// Output returned by planning simulations.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SimulationOutput {
    pub base: EngineOutput,
    pub hypothetical: EngineOutput,
    pub delta: EngineOutputDelta,
}

/// Helper for building deterministic metric maps.
pub fn empty_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

/// Utility to compute delta metrics between two maps.
pub fn metric_delta(
    base: &collections::BTreeMap<String, serde_json::Value>,
    hypothetical: &collections::BTreeMap<String, serde_json::Value>,
) -> collections::BTreeMap<String, serde_json::Value> {
    let mut keys = collections::BTreeSet::new();
    keys.extend(base.keys().cloned());
    keys.extend(hypothetical.keys().cloned());

    let mut delta = collections::BTreeMap::new();
    for key in keys {
        match (base.get(&key), hypothetical.get(&key)) {
            (Some(serde_json::Value::Number(lhs)), Some(serde_json::Value::Number(rhs))) => {
                if let (Some(lhs), Some(rhs)) = (lhs.as_f64(), rhs.as_f64()) {
                    delta.insert(key, serde_json::json!(rhs - lhs));
                }
            }
            (_, Some(value)) => {
                delta.insert(key, value.clone());
            }
            _ => {}
        }
    }
    delta
}
