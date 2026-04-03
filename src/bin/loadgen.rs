use std::env;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use rand::Rng;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::runtime::Builder;
use tonic::transport::Channel;

pub mod objectstore {
    tonic::include_proto!("objectstore");
}

use objectstore::object_service_client::ObjectServiceClient;
use objectstore::{CreateObjectRequest, ListObjectsRequest, ObjectLocator, UpdateObjectRequest};

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Clone, Deserialize)]
struct LoadgenConfig {
    #[serde(default = "default_endpoint")]
    endpoint: String,
    #[serde(default = "default_threads")]
    threads: usize,
    api_calls: Vec<ApiCallConfig>,
}

#[derive(Clone, Deserialize)]
struct UniverseConfig {
    buckets: Vec<UniverseBucketConfig>,
    keyranges: UniverseKeyrangesConfig,
    opranges: UniverseOpRangesConfig,
}

#[derive(Clone, Deserialize)]
struct UniverseBucketConfig {
    name: String,
    priority: u32,
}

#[derive(Clone, Deserialize)]
struct UniverseKeyrangesConfig {
    intended: u32,
    populated: u32,
}

#[derive(Clone, Deserialize)]
struct UniverseOpRangesConfig {
    get: UniverseOpRangeConfig,
    put: UniverseOpRangeConfig,
    delete: UniverseOpRangeConfig,
    error: UniverseOpRangeConfig,
}

#[derive(Clone, Deserialize)]
struct UniverseOpRangeConfig {
    objects_populated: u32,
}

#[derive(Clone, Deserialize)]
struct ApiCallConfig {
    thinktime: u64,
    percentage: u8,
    operation: String,
    #[serde(rename = "bucket-selector")]
    bucket_selector: Selector,
    #[serde(rename = "keyrange-selector")]
    keyrange_selector: KeyrangeSelector,
    #[serde(rename = "object-selector")]
    object_selector: Selector,
    #[serde(rename = "size-selector")]
    size_selector: Selector,
}

#[derive(Clone, Deserialize)]
#[serde(untagged)]
enum Selector {
    Literal(Value),
    List(Vec<Selector>),
    NumericRange {
        start: i64,
        end: i64,
        #[serde(default = "default_step")]
        step: i64,
    },
    Pattern {
        pattern: String,
        #[serde(default)]
        values: Vec<Selector>,
    },
}

#[derive(Clone, Copy)]
enum Operation {
    Create,
    Read,
    Update,
    Delete,
    List,
    Stat,
}

impl Operation {
    fn parse(value: &str) -> Result<Self, String> {
        match value.to_ascii_uppercase().as_str() {
            "C" | "CREATE" => Ok(Self::Create),
            "R" | "READ" => Ok(Self::Read),
            "U" | "UPDATE" => Ok(Self::Update),
            "D" | "DELETE" => Ok(Self::Delete),
            "L" | "LIST" => Ok(Self::List),
            "S" | "STAT" => Ok(Self::Stat),
            other => Err(format!("unsupported operation {other}")),
        }
    }
}

fn validate_selector(selector: &Selector, field_name: &str) -> Result<(), BoxError> {
    match selector {
        Selector::Literal(_) => Ok(()),
        Selector::List(values) => {
            if values.is_empty() {
                return Err(format!("{field_name} selector list must not be empty").into());
            }
            for value in values {
                validate_selector(value, field_name)?;
            }
            Ok(())
        }
        Selector::NumericRange { step, .. } => {
            if *step == 0 {
                return Err(format!("{field_name} selector step must not be 0").into());
            }
            Ok(())
        }
        Selector::Pattern { values, .. } => {
            for value in values {
                validate_selector(value, field_name)?;
            }
            Ok(())
        }
    }
}

#[derive(Clone)]
struct PreparedConfig {
    endpoint: String,
    threads: usize,
    api_calls: Vec<PreparedApiCall>,
}

#[derive(Clone)]
struct PreparedUniverse {
    buckets: Vec<UniverseBucket>,
    keyranges_intended: u32,
    keyranges_populated: u32,
    get_objects_populated: u32,
    put_objects_populated: u32,
    delete_objects_populated: u32,
    error_objects_populated: u32,
}

#[derive(Clone)]
struct UniverseBucket {
    name: String,
}

#[derive(Clone)]
struct PreparedApiCall {
    thinktime: u64,
    percentage: u8,
    operation: Operation,
    bucket_selector: Selector,
    keyrange_selector: ResolvedKeyrangeSelector,
    object_selector: Selector,
    size_selector: Selector,
}

#[derive(Clone, Copy)]
enum UniverseObjectSelectorMode {
    Populated,
    Intended,
    Error,
}

#[derive(Clone, Deserialize)]
#[serde(untagged)]
enum KeyrangeSelector {
    Named(String),
    Numeric(u32),
}

#[derive(Clone, Copy)]
enum ResolvedKeyrangeSelector {
    One,
    Any,
    Literal(u32),
}

fn default_endpoint() -> String {
    "http://127.0.0.1:50051".to_string()
}

fn default_threads() -> usize {
    4
}

fn default_step() -> i64 {
    1
}

fn resolve_keyrange_selector(selector: KeyrangeSelector) -> Result<ResolvedKeyrangeSelector, BoxError> {
    match selector {
        KeyrangeSelector::Named(value) => match value.as_str() {
            "One" => Ok(ResolvedKeyrangeSelector::One),
            "Any" => Ok(ResolvedKeyrangeSelector::Any),
            _ => {
                let parsed = value.parse::<u32>().map_err(|_| {
                    format!("keyrange-selector must be One, Any, or a literal integer, got {value}")
                })?;
                Ok(ResolvedKeyrangeSelector::Literal(parsed))
            }
        },
        KeyrangeSelector::Numeric(value) => Ok(ResolvedKeyrangeSelector::Literal(value)),
    }
}

fn load_config(path: &Path) -> Result<PreparedConfig, BoxError> {
    let input = fs::read_to_string(path)?;
    let config: LoadgenConfig = serde_json::from_str(&input)?;

    if config.threads == 0 {
        return Err("threads must be greater than 0".into());
    }
    if config.api_calls.is_empty() {
        return Err("api_calls must not be empty".into());
    }

    let mut total_percentage = 0u64;
    let mut api_calls = Vec::with_capacity(config.api_calls.len());
    for api_call in config.api_calls {
        total_percentage += u64::from(api_call.percentage);
        validate_selector(&api_call.bucket_selector, "bucket-selector")?;
        validate_selector(&api_call.object_selector, "object-selector")?;
        validate_selector(&api_call.size_selector, "size-selector")?;
        api_calls.push(PreparedApiCall {
            thinktime: api_call.thinktime,
            percentage: api_call.percentage,
            operation: Operation::parse(&api_call.operation)?,
            bucket_selector: api_call.bucket_selector,
            keyrange_selector: resolve_keyrange_selector(api_call.keyrange_selector)?,
            object_selector: api_call.object_selector,
            size_selector: api_call.size_selector,
        });
    }

    if total_percentage != 100 {
        return Err(format!("api_call percentages must sum to 100, got {total_percentage}").into());
    }

    Ok(PreparedConfig {
        endpoint: config.endpoint,
        threads: config.threads,
        api_calls,
    })
}

fn load_universe(path: &Path) -> Result<PreparedUniverse, BoxError> {
    let input = fs::read_to_string(path)?;
    let universe: UniverseConfig = serde_json::from_str(&input)?;

    if universe.buckets.is_empty() {
        return Err("universe buckets must not be empty".into());
    }
    if universe.keyranges.intended == 0 {
        return Err("universe keyranges.intended must be greater than 0".into());
    }
    if universe.keyranges.populated == 0 {
        return Err("universe keyranges.populated must be greater than 0".into());
    }
    if universe.keyranges.populated > universe.keyranges.intended {
        return Err("universe keyranges.populated must be <= keyranges.intended".into());
    }

    let mut buckets = Vec::with_capacity(universe.buckets.len());
    for bucket in universe.buckets {
        if bucket.name.trim().is_empty() {
            return Err("universe bucket name must not be empty".into());
        }
        let _ = bucket.priority;
        buckets.push(UniverseBucket { name: bucket.name });
    }

    Ok(PreparedUniverse {
        buckets,
        keyranges_intended: universe.keyranges.intended,
        keyranges_populated: universe.keyranges.populated,
        get_objects_populated: universe.opranges.get.objects_populated,
        put_objects_populated: universe.opranges.put.objects_populated,
        delete_objects_populated: universe.opranges.delete.objects_populated,
        error_objects_populated: universe.opranges.error.objects_populated,
    })
}

fn choose_api_call<'a, R: Rng + ?Sized>(
    config: &'a PreparedConfig,
    rng: &mut R,
) -> &'a PreparedApiCall {
    let roll = rng.gen_range(0u8..100u8);
    let mut boundary = 0u8;
    for api_call in &config.api_calls {
        boundary = boundary.saturating_add(api_call.percentage);
        if roll < boundary {
            return api_call;
        }
    }

    &config.api_calls[config.api_calls.len() - 1]
}

fn sample_selector<R: Rng + ?Sized>(selector: &Selector, rng: &mut R) -> Value {
    match selector {
        Selector::Literal(value) => value.clone(),
        Selector::List(values) => {
            let index = rng.gen_range(0..values.len());
            sample_selector(&values[index], rng)
        }
        Selector::NumericRange { start, end, step } => {
            let step = step.abs();
            let distance = if end >= start { end - start } else { start - end };
            let slots = (distance / step) + 1;
            let offset = rng.gen_range(0..slots);
            let value = if end >= start {
                start + (offset * step)
            } else {
                start - (offset * step)
            };
            json!(value)
        }
        Selector::Pattern { pattern, values } => {
            let rendered = values
                .iter()
                .enumerate()
                .fold(pattern.clone(), |acc, (index, value)| {
                    let token = format!("{{{index}}}");
                    let replacement = render_value_for_pattern(&sample_selector(value, rng));
                    acc.replace(&token, &replacement)
                });
            Value::String(rendered)
        }
    }
}

fn render_value_for_pattern(value: &Value) -> String {
    match value {
        Value::String(string) => string.clone(),
        other => other.to_string(),
    }
}

fn value_to_string(value: Value, field_name: &str) -> Result<String, BoxError> {
    match value {
        Value::String(string) => Ok(string),
        other => Err(format!("{field_name} selector must resolve to a string, got {other}").into()),
    }
}

fn value_to_objectsize(value: Value) -> Result<String, BoxError> {
    match value {
        Value::String(string) => {
            serde_json::from_str::<Value>(&string)
                .map_err(|error| format!("size-selector produced invalid JSON string: {error}"))?;
            Ok(string)
        }
        other => Ok(serde_json::to_string(&other)?),
    }
}

fn choose_bucket_from_universe<R: Rng + ?Sized>(
    universe: &PreparedUniverse,
    rng: &mut R,
) -> Result<String, BoxError> {
    let index = rng.gen_range(0..universe.buckets.len());
    Ok(universe.buckets[index].name.clone())
}

fn resolve_bucket<R: Rng + ?Sized>(
    selector: &Selector,
    universe: &PreparedUniverse,
    rng: &mut R,
) -> Result<String, BoxError> {
    let value = value_to_string(sample_selector(selector, rng), "bucket-selector")?;
    if value == "universe" {
        return choose_bucket_from_universe(universe, rng);
    }
    Ok(value)
}

fn resolve_object_selector_mode<R: Rng + ?Sized>(
    selector: &Selector,
    rng: &mut R,
) -> Option<UniverseObjectSelectorMode> {
    match sample_selector(selector, rng) {
        Value::String(value) => match value.as_str() {
            "universe" | "universe-populated" => Some(UniverseObjectSelectorMode::Populated),
            "universe-intended" => Some(UniverseObjectSelectorMode::Intended),
            "universe-error" => Some(UniverseObjectSelectorMode::Error),
            _ => None,
        },
        _ => None,
    }
}

fn operation_oprange(operation: Operation) -> &'static str {
    match operation {
        Operation::Create | Operation::Update => "PUT",
        Operation::Read | Operation::Stat => "GET",
        Operation::Delete => "DELETE",
        Operation::List => "GET",
    }
}

fn object_count_for_oprange(
    universe: &PreparedUniverse,
    operation: Operation,
    mode: UniverseObjectSelectorMode,
) -> u32 {
    match mode {
        UniverseObjectSelectorMode::Error => universe.error_objects_populated,
        UniverseObjectSelectorMode::Populated | UniverseObjectSelectorMode::Intended => match operation {
            Operation::Create | Operation::Update => universe.put_objects_populated,
            Operation::Read | Operation::Stat | Operation::List => universe.get_objects_populated,
            Operation::Delete => universe.delete_objects_populated,
        },
    }
}

fn max_keyrange_for_mode(universe: &PreparedUniverse, mode: UniverseObjectSelectorMode) -> u32 {
    match mode {
        UniverseObjectSelectorMode::Populated | UniverseObjectSelectorMode::Error => {
            universe.keyranges_populated
        }
        UniverseObjectSelectorMode::Intended => universe.keyranges_intended,
    }
}

fn choose_keyrange<R: Rng + ?Sized>(
    selector: ResolvedKeyrangeSelector,
    max_keyrange: u32,
    thread_keyrange: u32,
    rng: &mut R,
) -> Result<u32, BoxError> {
    if max_keyrange == 0 {
        return Err("universe has no eligible keyranges".into());
    }

    match selector {
        ResolvedKeyrangeSelector::One => {
            if thread_keyrange > max_keyrange {
                return Err(
                    format!("thread keyrange {thread_keyrange} is outside 1..={max_keyrange}").into(),
                );
            }
            Ok(thread_keyrange)
        }
        ResolvedKeyrangeSelector::Any => Ok(rng.gen_range(1..=max_keyrange)),
        ResolvedKeyrangeSelector::Literal(value) => {
            if value == 0 || value > max_keyrange {
                return Err(format!("literal keyrange {value} is outside 1..={max_keyrange}").into());
            }
            Ok(value)
        }
    }
}

fn oprange_label(operation: Operation, mode: UniverseObjectSelectorMode) -> &'static str {
    match mode {
        UniverseObjectSelectorMode::Error => "ERROR",
        UniverseObjectSelectorMode::Populated | UniverseObjectSelectorMode::Intended => {
            operation_oprange(operation)
        }
    }
}

fn choose_object_from_universe<R: Rng + ?Sized>(
    universe: &PreparedUniverse,
    operation: Operation,
    mode: UniverseObjectSelectorMode,
    keyrange_selector: ResolvedKeyrangeSelector,
    thread_keyrange: u32,
    rng: &mut R,
) -> Result<String, BoxError> {
    let max_keyrange = max_keyrange_for_mode(universe, mode);
    let object_count = object_count_for_oprange(universe, operation, mode);
    if object_count == 0 {
        return Err("selected universe oprange has zero populated objects".into());
    }

    let keyrange_number = choose_keyrange(keyrange_selector, max_keyrange, thread_keyrange, rng)?;
    let object_number = rng.gen_range(1..=object_count);
    Ok(format!(
        "kr{keyrange_number}.{}.{object_number}",
        oprange_label(operation, mode)
    ))
}

fn resolve_object<R: Rng + ?Sized>(
    selector: &Selector,
    universe: &PreparedUniverse,
    operation: Operation,
    keyrange_selector: ResolvedKeyrangeSelector,
    thread_keyrange: u32,
    rng: &mut R,
) -> Result<String, BoxError> {
    if let Some(mode) = resolve_object_selector_mode(selector, rng) {
        return choose_object_from_universe(
            universe,
            operation,
            mode,
            keyrange_selector,
            thread_keyrange,
            rng,
        );
    }

    value_to_string(sample_selector(selector, rng), "object-selector")
}

async fn invoke_one_call(
    client: &mut ObjectServiceClient<Channel>,
    api_call: &PreparedApiCall,
    universe: &PreparedUniverse,
    thread_keyrange: u32,
) -> Result<(), BoxError> {
    let mut rng = rand::thread_rng();
    let bucket = resolve_bucket(&api_call.bucket_selector, universe, &mut rng)?;
    let object = resolve_object(
        &api_call.object_selector,
        universe,
        api_call.operation,
        api_call.keyrange_selector,
        thread_keyrange,
        &mut rng,
    )?;
    let objectsize = value_to_objectsize(sample_selector(&api_call.size_selector, &mut rng))?;

    match api_call.operation {
        Operation::Create => {
            client
                .create_object(CreateObjectRequest {
                    bucket,
                    object,
                    objectsize,
                })
                .await?;
        }
        Operation::Read => {
            client.read_object(ObjectLocator { bucket, object }).await?;
        }
        Operation::Update => {
            client
                .update_object(UpdateObjectRequest {
                    bucket,
                    object,
                    objectsize,
                })
                .await?;
        }
        Operation::Delete => {
            client.delete_object(ObjectLocator { bucket, object }).await?;
        }
        Operation::List => {
            client.list_objects(ListObjectsRequest { bucket }).await?;
        }
        Operation::Stat => {
            client.stat_object(ObjectLocator { bucket, object }).await?;
        }
    }

    Ok(())
}

async fn loadgen_one_call(
    thread_id: usize,
    config_path: PathBuf,
    mut config: PreparedConfig,
    universe: PreparedUniverse,
) -> Result<(), BoxError> {
    let mut rng = rand::thread_rng();
    let mut operations_since_reload = 0usize;
    let mut client = ObjectServiceClient::connect(config.endpoint.clone()).await?;
    let thread_keyrange = rng.gen_range(1..=universe.keyranges_intended);

    loop {
        let api_call = choose_api_call(&config, &mut rng).clone();
        if let Err(error) = invoke_one_call(&mut client, &api_call, &universe, thread_keyrange).await {
            eprintln!("thread {thread_id}: {}", error);
        }

        operations_since_reload += 1;
        if operations_since_reload >= 1000 {
            match load_config(&config_path) {
                Ok(reloaded) => {
                    if reloaded.endpoint != config.endpoint {
                        client = ObjectServiceClient::connect(reloaded.endpoint.clone()).await?;
                    }
                    config = reloaded;
                }
                Err(error) => eprintln!("thread {thread_id}: failed to reload config: {error}"),
            }
            operations_since_reload = 0;
        }

        thread::sleep(Duration::from_millis(api_call.thinktime));
    }
}

fn main() -> Result<(), BoxError> {
    let mut args = env::args().skip(1);
    let config_path = args
        .next()
        .map(PathBuf::from)
        .ok_or("usage: cargo run --bin loadgen -- <config.json> <universe.json>")?;
    let universe_path = args
        .next()
        .map(PathBuf::from)
        .ok_or("usage: cargo run --bin loadgen -- <config.json> <universe.json>")?;
    let config = load_config(&config_path)?;
    let universe = load_universe(&universe_path)?;
    let threads = config.threads;

    let mut handles = Vec::with_capacity(threads);
    for thread_id in 0..threads {
        let thread_config = config.clone();
        let thread_path = config_path.clone();
        let thread_universe = universe.clone();
        handles.push(thread::spawn(move || {
            let runtime = Builder::new_current_thread().enable_all().build()?;
            runtime.block_on(loadgen_one_call(thread_id, thread_path, thread_config, thread_universe))
        }));
    }

    for handle in handles {
        match handle.join() {
            Ok(result) => result?,
            Err(_) => return Err("loadgen worker thread panicked".into()),
        }
    }

    Ok(())
}
