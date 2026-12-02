//! Registry-aware checks and compilation.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use bytes::Bytes;
use forkline_core::{
    Branch, Build, BuildError, Ctx, Decode, Empty, Encode, Join, JoinStep, Module, MultiBranch, NoConfig, NodeError,
    PartialJoin, PlanError, Registry, Reply, Terminal,
};
use forkline_macros::interface;
use forkline_plan::{PlansFile, compile, compile_all};
use serde::Deserialize;

interface! {
    #[forkline(crate = forkline_core)]
    pub struct DecodeIo {
        engraved payload: Bytes,
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct WorkIo {
        read payload: Bytes,
        engraved result_text: String,
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct NumberIo {
        engraved result_text: i64,
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct EncodeIo {
        read result_text: String,
    }
}

struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Dec)
    }
}
impl Decode for Dec {
    type Io<'a> = DecodeIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: DecodeIo<'_>) -> Result<(), NodeError> {
        io.set_payload(body.clone());
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkConfig {
    #[serde(default)]
    suffix: String,
}

struct Work {
    _suffix: String,
}
impl Build for Work {
    type Config = WorkConfig;
    fn build(c: WorkConfig) -> Result<Self, BuildError> {
        if c.suffix.len() > 8 {
            return Err(BuildError::msg("suffix longer than 8 bytes"));
        }
        Ok(Work { _suffix: c.suffix })
    }
}
impl Module for Work {
    type Io<'a> = WorkIo<'a>;
    async fn call(&self, _: &Ctx, mut io: WorkIo<'_>) -> Result<(), NodeError> {
        io.set_result_text(String::new());
        Ok(())
    }
}

struct Number;
impl Build for Number {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Number)
    }
}
impl Module for Number {
    type Io<'a> = NumberIo<'a>;
    async fn call(&self, _: &Ctx, mut io: NumberIo<'_>) -> Result<(), NodeError> {
        io.set_result_text(1);
        Ok(())
    }
}

struct Enc;
impl Build for Enc {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Enc)
    }
}
impl Encode for Enc {
    type Io<'a> = EncodeIo<'a>;
    fn encode(&self, _: &Ctx, io: EncodeIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(io.result_text().clone()))
    }
}

struct Err0;
impl Build for Err0 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Err0)
    }
}
impl Terminal for Err0 {
    type Io<'a> = forkline_core::Empty<'a>;
    fn respond(&self, _: &Ctx, _: Self::Io<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.to_string()))
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct ErrorNeedsIo { read result_text: String }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct ErrorMayIo { read result_text: Option<String> }
}

/// A terminal that requires `result_text`: rejected, since it can run
/// after a failure anywhere.
struct ErrNeeds;
impl Build for ErrNeeds {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(ErrNeeds)
    }
}
impl Terminal for ErrNeeds {
    type Io<'a> = ErrorNeedsIo<'a>;
    fn respond(&self, _: &Ctx, io: Self::Io<'_>, _: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::ok(io.result_text().clone()))
    }
}

/// A terminal that reads `result_text` if it is there.
struct ErrMay;
impl Build for ErrMay {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(ErrMay)
    }
}
impl Terminal for ErrMay {
    type Io<'a> = ErrorMayIo<'a>;
    fn respond(&self, _: &Ctx, io: Self::Io<'_>, _: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::ok(io.result_text().cloned().unwrap_or_default()))
    }
}

struct J;
impl Build for J {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(J)
    }
}
impl Join for J {
    type Io<'a> = forkline_core::Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Self::Io<'_>, _: Self::Io<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

struct Pick;
impl Build for Pick {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Branch for Pick {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<&'static str, NodeError> {
        Ok("x")
    }
}

fn registry() -> Registry {
    Registry::builder()
        .decode::<Dec>("Dec")
        .branch::<Pick>("Pick")
        .multi_branch::<Both>("Both")
        .module::<Work>("Work")
        .module::<Number>("Number")
        .module::<Noop>("Noop")
        .join::<J>("J")
        .encode::<Enc>("Enc")
        .terminal::<Err0>("Err")
        .build()
        .unwrap()
}

fn errors(text: &str) -> Vec<String> {
    let file = PlansFile::from_toml_str(text).unwrap();
    match compile_all(&file, &registry()) {
        Ok(_) => Vec::new(),
        Err(d) => d.iter().map(ToString::to_string).collect(),
    }
}

const CHAIN: &str = r#"
    [plans.echo]
    root = "decode"
    terminal = "error"
    time_budget_ms = 50
    links = ["decode -> work", "work -> encode"]
    [plans.echo.nodes]
    decode = { module = "Dec" }
    work   = { module = "Work", config = { suffix = "!" } }
    encode = { module = "Enc" }
    error  = { module = "Err" }
"#;

#[test]
fn a_valid_chain_compiles_with_shared_slots() {
    let file = PlansFile::from_toml_str(CHAIN).unwrap();
    let plan = compile("echo", &file.plans["echo"], &registry()).unwrap();
    assert_eq!(plan.keys.len(), 2, "payload and result_text");
    let payload = plan.keys.slot("payload").unwrap();
    let resp = plan.keys.slot("result_text").unwrap();
    let decode = &plan.nodes[plan.root];
    assert_eq!(&*decode.name, "decode");
    assert_eq!(&*decode.slots, &[payload]);
    let work = plan.nodes.iter().find(|n| &*n.name == "work").unwrap();
    assert_eq!(&*work.slots, &[payload, resp]);
    assert_eq!(plan.time_budget.as_millis(), 50);
}

#[test]
fn unknown_modules_and_wrong_positions_are_reported() {
    let text =
        CHAIN.replace(r#"work   = { module = "Work", config = { suffix = "!" } }"#, r#"work = { module = "Nope" }"#);
    assert_eq!(errors(&text), vec!["plan `echo`, node `work`: module `Nope` is not registered"]);

    let text = CHAIN.replace(r#"decode = { module = "Dec" }"#, r#"decode = { module = "Enc" }"#);
    let e = errors(&text);
    assert!(e.iter().any(|m| m.contains("the root must be a decode module")), "{e:?}");
    assert!(e.iter().any(|m| m.contains("more than one encode node")), "{e:?}");
}

#[test]
fn module_config_errors_are_reported() {
    let text = CHAIN.replace(r#"suffix = "!""#, r#"suffix = "much too long""#);
    assert_eq!(errors(&text), vec!["plan `echo`, node `work`: module `Work`: suffix longer than 8 bytes"]);

    let text = CHAIN.replace(r#"suffix = "!""#, r#"colour = "red""#);
    let e = errors(&text);
    assert!(e.len() == 1 && e[0].contains("invalid config") && e[0].contains("colour"), "{e:?}");
}

#[test]
fn key_type_conflicts_are_reported() {
    let text = r#"
        [plans.p]
        root = "decode"
        terminal = "error"
        links = ["decode -> a", "a -> b", "b -> encode"]
        [plans.p.nodes]
        decode = { module = "Dec" }
        a      = { module = "Work" }
        b      = { module = "Number" }
        encode = { module = "Enc" }
        error  = { module = "Err" }
    "#;
    let e = errors(text);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("key `result_text` is `i64` here but `alloc::string::String` elsewhere"), "{e:?}");

    // A rename resolves it.
    let fixed = text.replace(
        r#"b      = { module = "Number" }"#,
        r#"b = { module = "Number", rename = { result_text = "count" } }"#,
    );
    assert_eq!(errors(&fixed), Vec::<String>::new());
}

#[test]
fn bad_renames_are_reported() {
    let text = CHAIN.replace(
        r#"work   = { module = "Work", config = { suffix = "!" } }"#,
        r#"work = { module = "Work", rename = { nope = "x", result_text = "payload" } }"#,
    );
    let e = errors(&text);
    assert!(e.iter().any(|m| m.contains("rename of `nope`")), "{e:?}");
    assert!(e.iter().any(|m| m.contains("both map to plan key `payload`")), "{e:?}");
}

#[test]
fn joins_need_two_parents_and_multi_parent_nodes_must_be_joins() {
    let text = r#"
        [plans.p]
        root = "decode"
        terminal = "error"
        links = ["decode -> a", "decode -> b", "a -> encode", "b -> encode"]
        [plans.p.nodes]
        decode = { module = "Dec" }
        a      = { module = "Work" }
        b      = { module = "Work" }
        encode = { module = "Enc" }
        error  = { module = "Err" }
    "#;
    let e = errors(text);
    assert!(
        e.iter().any(|m| m.contains(
            "node `encode`: has 2 incoming links, and the paths through `a` and `b` can both arrive in one request \
             (after fork `decode`), so it must be a join module"
        )),
        "{e:?}"
    );

    let text = CHAIN
        .replace(r#""work -> encode""#, r#""work -> j", "j -> encode""#)
        .replace(r#"encode = { module = "Enc" }"#, "encode = { module = \"Enc\" }\nj = { module = \"J\" }");
    let e = errors(&text);
    assert!(e.iter().any(|m| m.contains("a join needs at least two incoming links")), "{e:?}");
}

#[test]
fn spawn_only_on_forks() {
    let text = CHAIN.replace(r#"suffix = "!" }"#, r#"suffix = "!" }, spawn = true"#);
    let e = errors(&text);
    assert!(e.iter().any(|m| m.contains("`spawn = true` only applies to a fork or a multibranch")), "{e:?}");
    // A branch runs one path, so there is nothing to spawn alongside it.
    let text = CHAIN
        .replace(r#""decode -> work""#, r#""decode -> pick", "pick -> work : a", "pick -> other : b""#)
        .replace(r#""work -> encode""#, r#""work -> j", "other -> j", "j -> encode""#)
        .replace(
            r#"error  = { module = "Err" }"#,
            "error = { module = \"Err\" }\npick = { module = \"Pick\", spawn = true }\n\
             other = { module = \"Work\", config = { suffix = \"?\" } }\nj = { module = \"J\" }",
        );
    let e = errors(&text);
    assert!(e.iter().any(|m| m.contains("node `pick`: `spawn = true` only applies")), "{e:?}");
}

/// The load-time warnings of every plan in `text`, which must compile.
fn warnings(text: &str) -> Vec<String> {
    let file = PlansFile::from_toml_str(text).unwrap();
    let plans = compile_all(&file, &registry()).unwrap_or_else(|d| panic!("{d}"));
    plans.values().flat_map(|p| p.warnings.iter().map(ToString::to_string)).collect()
}

const WORK_NODE: &str = r#"work   = { module = "Work", config = { suffix = "!" } }"#;

#[test]
fn a_branch_arm_that_always_fails_the_request_is_a_warning() {
    // Every path to the reply passes `pick`, and its `y` arm ends early.
    let text = CHAIN
        .replace(r#""decode -> work""#, r#""decode -> pick", "pick -> work : x", "pick -> stop : y""#)
        .replace(WORK_NODE, &format!("{WORK_NODE}\npick = {{ module = \"Pick\" }}\nstop = {{ module = \"Work\" }}"));
    let w = warnings(&text);
    assert_eq!(
        w,
        ["plan `echo`, node `pick`: choosing `y` always fails the request: `stop` can't reach the encode node, \
          and every path to the reply passes this branch"],
    );
}

#[test]
fn branches_off_the_only_route_to_the_reply_are_not_warned_about() {
    // A branch on a detached path: the reply has its own path.
    let text = CHAIN
        .replace(r#""work -> encode""#, r#""work -> encode", "decode -> pick", "pick -> w1 : x", "pick -> w2 : y""#)
        .replace(
            WORK_NODE,
            &format!(
                "{WORK_NODE}\npick = {{ module = \"Pick\" }}\nw1 = {{ module = \"Work\" }}\nw2 = {{ module = \"Work\" }}"
            ),
        );
    assert_eq!(warnings(&text), Vec::<String>::new());
    // A branch beside another path to the same join: choosing `y` leaves `work`.
    let text = CHAIN
        .replace(
            r#""work -> encode""#,
            r#""work -> j", "decode -> pick", "pick -> b : x", "pick -> stop : y", "b -> j", "j -> encode""#,
        )
        .replace(
            WORK_NODE,
            &format!(
                "{WORK_NODE}\npick = {{ module = \"Pick\" }}\nb = {{ module = \"Noop\" }}\n\
                 stop = {{ module = \"Noop\" }}\nj = {{ module = \"J\" }}"
            ),
        );
    assert_eq!(warnings(&text), Vec::<String>::new());
    // A plain chain has nothing to warn about.
    assert_eq!(warnings(CHAIN), Vec::<String>::new());
}

/// A plan `p` from links and extra node lines; decode, encode and error exist.
fn plan_with(links: &str, nodes: &str) -> String {
    format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\nlinks = [{links}]\n[plans.p.nodes]\n\
         decode = {{ module = \"Dec\" }}\nencode = {{ module = \"Enc\" }}\nerror = {{ module = \"Err\" }}\n{nodes}"
    )
}

#[test]
fn a_branchs_arms_may_meet_at_an_ordinary_node() {
    // One arm runs, so one path reaches `encode`: no join needed.
    let simple = plan_with(
        r#""decode -> pick", "pick -> a : x", "pick -> b : y", "a -> encode", "b -> encode""#,
        "pick = { module = \"Pick\" }\na = { module = \"Work\" }\nb = { module = \"Work\" }",
    );
    assert_eq!(errors(&simple), Vec::<String>::new());
    // Nested branches: still one path.
    let nested = plan_with(
        r#""decode -> pick", "pick -> inner : x", "pick -> b : y", "inner -> c : x", "inner -> d : y",
            "c -> encode", "d -> encode", "b -> encode""#,
        "pick = { module = \"Pick\" }\ninner = { module = \"Pick\" }\nb = { module = \"Work\" }\n\
         c = { module = \"Work\" }\nd = { module = \"Work\" }",
    );
    assert_eq!(errors(&nested), Vec::<String>::new());
    // A fork inside an arm, closed by its own join before the meeting point.
    let closed = plan_with(
        r#""decode -> pick", "pick -> f : x", "pick -> b : y", "f -> g", "f -> h", "g -> j", "h -> j",
            "j -> encode", "b -> encode""#,
        "pick = { module = \"Pick\" }\nf = { module = \"Work\" }\ng = { module = \"Noop\" }\n\
         h = { module = \"Noop\" }\nj = { module = \"J\" }\nb = { module = \"Work\" }",
    );
    assert_eq!(errors(&closed), Vec::<String>::new());
}

#[test]
fn where_two_paths_can_arrive_a_join_is_still_required() {
    // An arm that forks and sends both paths to the meeting point.
    let open = plan_with(
        r#""decode -> pick", "pick -> f : x", "pick -> b : y", "f -> g", "f -> h", "g -> encode", "h -> encode",
            "b -> encode""#,
        "pick = { module = \"Pick\" }\nf = { module = \"Work\" }\ng = { module = \"Work\" }\n\
         h = { module = \"Work\" }\nb = { module = \"Work\" }",
    );
    let e = errors(&open);
    assert!(
        e.iter().any(|m| m.contains("the paths through `g` and `h` can both arrive in one request (after fork `f`)")),
        "{e:?}"
    );
    // A multibranch may run both arms.
    let multi = plan_with(
        r#""decode -> mb", "mb -> a : x", "mb -> b : y", "a -> encode", "b -> encode""#,
        "mb = { module = \"Both\" }\na = { module = \"Work\" }\nb = { module = \"Work\" }",
    );
    let e = errors(&multi);
    assert!(e.iter().any(|m| m.contains("(after multibranch `mb`), so it must be a join module")), "{e:?}");
}

#[test]
fn duplicate_registration_fails() {
    let err = Registry::builder().decode::<Dec>("X").module::<Work>("X").build().unwrap_err();
    assert!(err.to_string().contains('X'));
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct ReadsIo {
        read result_text: String,
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct UnsetIo {
        erased result_text: String,
    }
}

struct Reads;
impl Build for Reads {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Reads)
    }
}
impl Module for Reads {
    type Io<'a> = ReadsIo<'a>;
    async fn call(&self, _: &Ctx, _: ReadsIo<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct FoldIo {
        erased result_text: String,
    }
}

/// Reads `result_text` if present, then erases it.
struct Fold;
impl Build for Fold {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Fold)
    }
}
impl Module for Fold {
    type Io<'a> = FoldIo<'a>;
    async fn call(&self, _: &Ctx, mut io: FoldIo<'_>) -> Result<(), NodeError> {
        let _ = io.result_text();
        io.erase_result_text();
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct DraftIo {
        tentative result_text: String,
    }
}

/// Writes `result_text` tentatively: later nodes may change or erase it.
struct Draft;
impl Build for Draft {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Draft)
    }
}
impl Module for Draft {
    type Io<'a> = DraftIo<'a>;
    async fn call(&self, _: &Ctx, mut io: DraftIo<'_>) -> Result<(), NodeError> {
        io.set_result_text("draft".into());
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct SettleIo {
        engraved result_text: String,
    }
}

/// A join that engraves `result_text` from whatever its paths wrote.
struct Settle;
impl Build for Settle {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Settle)
    }
}
impl Join for Settle {
    type Io<'a> = SettleIo<'a>;
    fn on_path(&self, _: &Ctx, path: &SettleIo<'_>, mut merged: SettleIo<'_>) -> Result<(), NodeError> {
        let text = path.result_text().cloned().unwrap_or_default();
        merged.set_result_text(text);
        Ok(())
    }
}

struct Clear;
impl Build for Clear {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Clear)
    }
}
impl Module for Clear {
    type Io<'a> = UnsetIo<'a>;
    async fn call(&self, _: &Ctx, mut io: UnsetIo<'_>) -> Result<(), NodeError> {
        io.erase_result_text();
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct JoinReadsIo {
        read result_text: String,
    }
}

/// A join that reads `result_text` in `on_path`.
struct JoinReads;
impl Build for JoinReads {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(JoinReads)
    }
}
impl Join for JoinReads {
    type Io<'a> = JoinReadsIo<'a>;
    fn on_path(&self, _: &Ctx, path: &JoinReadsIo<'_>, _: JoinReadsIo<'_>) -> Result<(), NodeError> {
        let _ = path.result_text();
        Ok(())
    }
}

/// First answer wins.
struct First;
impl Build for First {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(First)
    }
}
impl PartialJoin for First {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Done)
    }
}

fn flow_registry() -> Registry {
    Registry::builder()
        .decode::<Dec>("Dec")
        .module::<Work>("Work")
        .module::<Reads>("Reads")
        .module::<Clear>("Clear")
        .module::<Fold>("Fold")
        .module::<Maybe>("Maybe")
        .module::<Noop>("Noop")
        .module::<Draft>("Draft")
        .branch::<Pick>("Pick")
        .multi_branch::<Both>("Both")
        .join::<J>("J")
        .join::<Settle>("Settle")
        .join::<JoinReads>("JoinReads")
        .partial_join::<First>("First")
        .encode::<Enc>("Enc")
        .terminal::<Err0>("Err")
        .terminal::<ErrNeeds>("ErrNeeds")
        .terminal::<ErrMay>("ErrMay")
        .build()
        .unwrap()
}

fn flow_errors(links: &str, nodes: &str) -> Vec<String> {
    flow_errors_on(links, nodes, "error")
}

fn flow_errors_on(links: &str, nodes: &str, on_conflict: &str) -> Vec<String> {
    flow_errors_with(links, nodes, &format!("on_conflict = \"{on_conflict}\""))
}

/// `settings`: plan-level lines, such as `choice_cases = 4`.
fn flow_errors_with(links: &str, nodes: &str, settings: &str) -> Vec<String> {
    let text = format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\n{settings}\nlinks = [{links}]\n[plans.p.nodes]\n\
         decode = {{ module = \"Dec\" }}\nencode = {{ module = \"Enc\" }}\nerror = {{ module = \"Err\" }}\n{nodes}"
    );
    let file = PlansFile::from_toml_str(&text).unwrap();
    match compile_all(&file, &flow_registry()) {
        Ok(_) => Vec::new(),
        Err(d) => d.iter().map(ToString::to_string).collect(),
    }
}

#[test]
fn the_terminal_may_only_read_keys_as_option() {
    // Even with `result_text` written before every node, the terminal can
    // run after a failure at `decode`, before anything is written.
    let plan = |terminal: &str| {
        format!(
            "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\nlinks = [\"decode -> w\", \"w -> encode\"]\n\
             [plans.p.nodes]\ndecode = {{ module = \"Dec\" }}\nw = {{ module = \"Work\" }}\n\
             encode = {{ module = \"Enc\" }}\nerror = {{ module = \"{terminal}\" }}\n"
        )
    };
    let errors = |text: String| match compile_all(&PlansFile::from_toml_str(&text).unwrap(), &flow_registry()) {
        Ok(_) => Vec::new(),
        Err(d) => d.iter().map(ToString::to_string).collect::<Vec<_>>(),
    };
    assert_eq!(
        errors(plan("ErrNeeds")),
        ["plan `p`, node `error`: reads `result_text`, but the terminal can run after a failure anywhere, so no key \
          is sure to be there (read it as an `Option`)"]
    );
    assert!(errors(plan("ErrMay")).is_empty());
}

#[test]
fn reads_need_an_upstream_write() {
    // `encode` reads result_text, but nothing writes it.
    let e = flow_errors(r#""decode -> encode""#, "");
    assert_eq!(
        e,
        vec![
            "plan `p`, node `encode`: reads `result_text`, but it is not written upstream on every path \
             (read it as an `Option` if it may be absent)"
        ]
    );
    // Written upstream: fine.
    assert!(flow_errors(r#""decode -> w", "w -> encode""#, r#"w = { module = "Work" }"#).is_empty());
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct MaybeIo {
        erased result_text: String,
    }
}

/// Touches no keys.
struct Noop;
impl Build for Noop {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Noop)
    }
}
impl Module for Noop {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

/// Picks arm `x`.
struct Both;
impl Build for Both {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Both)
    }
}
impl MultiBranch for Both {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<Vec<&'static str>, NodeError> {
        Ok(vec!["x", "y"])
    }
}

/// Erases `result_text`.
struct Maybe;
impl Build for Maybe {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Maybe)
    }
}
impl Module for Maybe {
    type Io<'a> = MaybeIo<'a>;
    async fn call(&self, _: &Ctx, mut io: MaybeIo<'_>) -> Result<(), NodeError> {
        io.erase_result_text();
        Ok(())
    }
}

const ROUTE: &str = "route = { module = \"Pick\" }\nj = { module = \"J\" }\n";

#[test]
fn after_a_branch_a_key_must_be_written_on_every_arm() {
    // `c` doesn't write result_text: when `route` picks `y`, `encode` has none.
    let e = flow_errors(
        r#""decode -> route", "route -> w : x", "route -> c : y", "w -> j", "c -> j", "j -> encode""#,
        &format!("{ROUTE}w = {{ module = \"Work\" }}\nc = {{ module = \"Noop\" }}"),
    );
    assert_eq!(
        e,
        ["plan `p`, node `encode`: reads `result_text`, but when `route` picks `y`, nothing on the way writes it \
          (read it as an `Option` if it may be absent)"],
        "{e:?}"
    );
    // Both arms write it: fine.
    let e = flow_errors(
        r#""decode -> route", "route -> w : x", "route -> v : y", "w -> j", "v -> j", "j -> encode""#,
        &format!("{ROUTE}w = {{ module = \"Work\" }}\nv = {{ module = \"Work\" }}"),
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn after_a_fork_a_key_written_on_any_path_counts() {
    let e = flow_errors(
        r#""decode -> w", "decode -> n", "w -> j", "n -> j", "j -> encode""#,
        "w = { module = \"Work\" }\nn = { module = \"Noop\" }\nj = { module = \"J\" }",
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn after_a_multibranch_a_key_must_be_engraved_before_it_or_on_every_arm_it_runs() {
    let links = r#""decode -> mb", "mb -> w : x", "mb -> v : y", "w -> j", "v -> j", "j -> encode""#;
    // Both arms engraving it: they can both run, and meet at `j`.
    let nodes =
        "mb = { module = \"Both\" }\nw = { module = \"Work\" }\nv = { module = \"Work\" }\nj = { module = \"J\" }";
    let e = flow_errors(links, nodes);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("node `w`: writes `result_text`, which `v` engraves"), "{e:?}");
    // An arm that doesn't write it: chosen alone, `j` doesn't have it.
    let e = flow_errors(links, &nodes.replace("v = { module = \"Work\" }", "v = { module = \"Noop\" }"));
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("when `mb` picks only `y`, nothing on the way writes it"), "{e:?}");
    // Engraved before the multibranch: fine.
    let e = flow_errors(
        r#""decode -> w", "w -> mb", "mb -> a : x", "mb -> b : y", "a -> j", "b -> j", "j -> encode""#,
        "w = { module = \"Work\" }\nmb = { module = \"Both\" }\na = { module = \"Noop\" }\n\
         b = { module = \"Noop\" }\nj = { module = \"J\" }",
    );
    assert!(e.is_empty(), "{e:?}");
    // Written tentatively on both arms, then engraved by the join: fine.
    let e = flow_errors(links, &nodes.replace("\"Work\"", "\"Draft\"").replace("\"J\"", "\"Settle\""));
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn a_fork_inside_a_branch_arm_counts_what_any_of_its_paths_wrote() {
    // Arm `x` forks into `w` and `n` and joins at `j1`: it wrote result_text.
    // Arm `y` goes through `v`, which writes it too.
    let links = r#""decode -> route", "route -> f : x", "route -> v : y", "f -> w", "f -> n", "w -> j1", "n -> j1",
                   "j1 -> j", "v -> j", "j -> encode""#;
    let nodes = format!(
        "{ROUTE}f = {{ module = \"Noop\" }}\nw = {{ module = \"Work\" }}\nn = {{ module = \"Noop\" }}\n\
         j1 = {{ module = \"J\" }}\nv = {{ module = \"Work\" }}"
    );
    assert!(flow_errors(links, &nodes).is_empty());
    // If `v` writes nothing, arm `y` doesn't have it.
    let e = flow_errors(links, &nodes.replace("v = { module = \"Work\" }", "v = { module = \"Noop\" }"));
    assert_eq!(e.len(), 1, "{e:?}");
}

#[test]
fn an_erasure_reads_the_key_only_if_it_is_there_and_leaves_it_gone() {
    // Nothing writes result_text before `f`: fine, it may be absent there.
    // After `f` it is gone, so `encode`, which needs it, is reported.
    let e = flow_errors(r#""decode -> f", "f -> encode""#, "f = { module = \"Fold\" }");
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("node `encode`: reads `result_text`"), "{e:?}");
    // Written again after `f`: available to `encode`.
    let e = flow_errors(
        r#""decode -> f", "f -> w", "w -> encode""#,
        "f = { module = \"Fold\" }\nw = { module = \"Work\" }",
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn reads_before_the_write_on_the_same_path_are_caught() {
    let e = flow_errors(
        r#""decode -> r", "r -> w", "w -> encode""#,
        "r = { module = \"Reads\" }\nw = { module = \"Work\" }",
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("node `r`: reads `result_text`"), "{e:?}");
}

#[test]
fn one_engraving_reaching_a_join_on_two_links_is_one_write() {
    // `w` engraves result_text. Its path reaches `j2` directly and, if `mb`
    // chooses `x`, through `j1` too; `j1` otherwise holds the unchanged base.
    // Either way every changed value at `j2` is `w`'s: one write, under
    // either conflict policy.
    for on_conflict in ["error", "drop"] {
        let e = flow_errors_on(
            r#""decode -> w", "decode -> j1", "w -> mb", "mb -> j1 : x", "mb -> leaf : y", "w -> j2", "j1 -> j2",
               "j2 -> encode""#,
            "w = { module = \"Work\" }\nmb = { module = \"Both\" }\nleaf = { module = \"Noop\" }\n\
             j1 = { module = \"J\" }\nj2 = { module = \"J\" }",
            on_conflict,
        );
        assert!(e.is_empty(), "{on_conflict}: {e:?}");
    }
}

#[test]
fn a_joins_own_reads_are_checked_before_the_merge() {
    // `on_path` sees each path's map, and the map at the fork: `result_text`,
    // written on one path only, isn't there on `n`'s arrival.
    let e = flow_errors(
        r#""decode -> w", "decode -> n", "w -> j", "n -> j", "j -> encode""#,
        "w = { module = \"Work\" }\nn = { module = \"Noop\" }\nj = { module = \"JoinReads\" }",
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("node `j`: reads `result_text`"), "{e:?}");
    assert!(e[0].contains("before the paths are merged"), "{e:?}");
    assert!(e[0].contains("the path through `n` doesn't have it"), "{e:?}");
    // Written before the fork, it is in every path's map and in the fork's.
    let e = flow_errors(
        r#""decode -> w", "w -> a", "w -> b", "a -> j", "b -> j", "j -> encode""#,
        "w = { module = \"Work\" }\na = { module = \"Noop\" }\nb = { module = \"Noop\" }\nj = { module = \"JoinReads\" }",
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn after_a_partial_join_a_key_must_be_on_every_path() {
    // `first` may continue on `n`'s path alone.
    let links = r#""decode -> w", "decode -> n", "w -> j", "n -> j", "j -> encode""#;
    let e = flow_errors(links, "w = { module = \"Work\" }\nn = { module = \"Noop\" }\nj = { module = \"First\" }");
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("node `encode`: reads `result_text`"), "{e:?}");
    // The same plan with a join that waits for every path is fine.
    assert!(
        flow_errors(links, "w = { module = \"Work\" }\nn = { module = \"Noop\" }\nj = { module = \"J\" }").is_empty()
    );
    // Every path engraving it: rejected, since they meet at `j`.
    let e = flow_errors(links, "w = { module = \"Work\" }\nn = { module = \"Work\" }\nj = { module = \"First\" }");
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("node `w`: writes `result_text`, which `n` engraves"), "{e:?}");
}

#[test]
fn a_fork_path_that_may_stop_before_the_join_does_not_bring_the_key() {
    // `w` writes result_text, then branch `route` sends the path to `j` or
    // to a leaf. If it goes to the leaf, only `n`'s path arrives.
    let e = flow_errors(
        r#""decode -> w", "decode -> n", "w -> route", "route -> j : x", "route -> leaf : y", "n -> j", "j -> encode""#,
        &format!("{ROUTE}w = {{ module = \"Work\" }}\nn = {{ module = \"Noop\" }}\nleaf = {{ module = \"Noop\" }}"),
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("node `encode`: reads `result_text`"), "{e:?}");
}

#[test]
fn branch_arms_nested_in_a_shared_arm_may_meet_at_an_ordinary_node() {
    // `outer` sends both `inner`'s arms into `n`, but `inner` takes one, so
    // only one path ever arrives: `n` needn't be a join.
    let e = flow_errors(
        r#""decode -> outer", "outer -> inner : x", "outer -> other : y", "inner -> w : x", "inner -> n : y",
           "w -> n", "n -> encode", "other -> encode""#,
        "outer = { module = \"Pick\" }\ninner = { module = \"Pick\" }\nw = { module = \"Noop\" }\n\
         n = { module = \"Work\" }\nother = { module = \"Work\" }",
    );
    assert!(e.is_empty(), "{e:?}");
}

/// `route` sends arm `x` through join `j` and arm `y` straight to `j2`, which
/// `j` feeds. `decode` also forks a path straight into `j`.
const CROSSED: &str = r#""decode -> route", "decode -> j", "route -> std : x", "route -> exp : y", "std -> j",
                         "exp -> j2", "j -> j2", "j2 -> encode""#;

#[test]
fn a_branch_whose_arms_reach_a_read_through_two_joins_is_tried_arm_by_arm() {
    // With `x`, `std`'s write reaches `j`, and `j2` gets only `j`'s path.
    // With `y`, `j` gets only `decode`'s path, and `j2` merges it with
    // `exp`'s write. Either way `encode` has result_text, though after `j`
    // alone it is not sure to be there.
    let nodes =
        format!("{ROUTE}std = {{ module = \"Work\" }}\nexp = {{ module = \"Work\" }}\nj2 = {{ module = \"J\" }}");
    assert_eq!(flow_errors(CROSSED, &nodes), Vec::<String>::new());
    // `exp` doesn't write it: choosing `y` leaves it missing, and the message
    // says so.
    let e = flow_errors(CROSSED, &nodes.replace("exp = { module = \"Work\" }", "exp = { module = \"Noop\" }"));
    assert_eq!(
        e,
        ["plan `p`, node `encode`: reads `result_text`, but when `route` picks `y`, the path through `exp` may not \
          have it (read it as an `Option` if it may be absent)"]
    );
}

#[test]
fn a_rejected_read_names_the_multibranch_arms_it_was_tried_with() {
    let links = r#""decode -> mb", "mb -> w : x", "mb -> v : y", "w -> j", "v -> j", "j -> encode""#;
    let nodes =
        "mb = { module = \"Both\" }\nw = { module = \"Work\" }\nv = { module = \"Noop\" }\nj = { module = \"J\" }";
    let e = flow_errors(links, nodes);
    assert_eq!(
        e,
        ["plan `p`, node `encode`: reads `result_text`, but when `mb` picks only `y`, nothing on the way writes it \
          (read it as an `Option` if it may be absent)"]
    );
}

#[test]
fn a_choice_a_case_has_made_unreachable_is_not_tried() {
    // When `a` picks `y`, `b` never runs, so the case is just `a` picking `y`.
    let e = flow_errors(
        r#""decode -> a", "a -> b : x", "a -> q : y", "b -> w : x", "b -> v : y", "w -> j", "v -> j", "q -> j",
           "j -> encode""#,
        "a = { module = \"Pick\" }\nb = { module = \"Pick\" }\nw = { module = \"Work\" }\nv = { module = \"Work\" }\n\
         q = { module = \"Noop\" }\nj = { module = \"J\" }",
    );
    assert_eq!(
        e,
        ["plan `p`, node `encode`: reads `result_text`, but when `a` picks `y`, nothing on the way writes it \
          (read it as an `Option` if it may be absent)"]
    );
}

#[test]
fn a_multibranch_that_picks_no_arm_stops_its_path_while_a_join_further_on_runs() {
    // `w`'s write reaches `j` only through `mb`. Picking no arm, or only `y`,
    // leaves `j` with `n`'s path alone.
    let e = flow_errors(
        r#""decode -> w", "decode -> n", "w -> mb", "mb -> j : x", "mb -> leaf : y", "n -> j", "j -> encode""#,
        "w = { module = \"Work\" }\nn = { module = \"Noop\" }\nmb = { module = \"Both\" }\nleaf = { module = \"Noop\" }\n\
         j = { module = \"J\" }",
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("when `mb` picks no arm, nothing on the way writes it"), "{e:?}");
}

#[test]
fn choices_are_fixed_one_after_another() {
    // Arm `x` of `a` holds the crossed joins, behind fork `f`; arm `y` writes
    // the key itself. Settling the read needs `a` and then `route` fixed.
    let e = flow_errors(
        r#""decode -> a", "a -> f : x", "a -> v : y", "f -> route", "f -> j", "route -> std : x",
           "route -> exp : y", "std -> j", "exp -> j2", "j -> j2", "j2 -> m", "v -> m", "m -> encode""#,
        &format!(
            "{ROUTE}a = {{ module = \"Pick\" }}\nf = {{ module = \"Noop\" }}\nv = {{ module = \"Work\" }}\n\
             std = {{ module = \"Work\" }}\nexp = {{ module = \"Work\" }}\nj2 = {{ module = \"J\" }}\n\
             m = {{ module = \"Noop\" }}"
        ),
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn a_choice_that_cant_reach_the_read_is_not_named() {
    // `side` runs on a path of its own that ends at `s1` or `s2`.
    let nodes = format!(
        "{ROUTE}std = {{ module = \"Work\" }}\nexp = {{ module = \"Noop\" }}\nj2 = {{ module = \"J\" }}\n\
         side = {{ module = \"Pick\" }}\ns1 = {{ module = \"Noop\" }}\ns2 = {{ module = \"Noop\" }}"
    );
    let links = format!(r#"{CROSSED}, "decode -> side", "side -> s1 : x", "side -> s2 : y""#);
    let e = flow_errors(&links, &nodes);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("but when `route` picks `y`, the path through"), "{e:?}");
}

#[test]
fn choice_cases_caps_the_cases_tried_for_one_read() {
    let nodes =
        format!("{ROUTE}std = {{ module = \"Work\" }}\nexp = {{ module = \"Work\" }}\nj2 = {{ module = \"J\" }}");
    // Two cases are needed; one is allowed.
    let e = flow_errors_with(CROSSED, &nodes, "choice_cases = 1");
    assert_eq!(
        e,
        ["plan `p`, node `encode`: reads `result_text`, but it is not written upstream on every path: the path \
          through `j` may not have it (stopped after `choice_cases` = 1 cases of branch choices; raise it, or \
          read it as an `Option` if it may be absent)"]
    );
    assert!(flow_errors_with(CROSSED, &nodes, "choice_cases = 2").is_empty());
    // 0 turns the cases off: the quick rules alone decide.
    let e = flow_errors_with(CROSSED, &nodes, "choice_cases = 0");
    assert_eq!(
        e,
        ["plan `p`, node `encode`: reads `result_text`, but it is not written upstream on every path: the path \
          through `j` may not have it (read it as an `Option` if it may be absent)"]
    );
}

fn assert_reported(text: &str, needle: &str) {
    let e = errors(text);
    assert!(e.iter().any(|m| m.contains(needle)), "expected {needle:?} in {e:?}");
}

#[test]
fn each_module_kind_must_sit_where_the_plan_allows_it() {
    let work = r#"work   = { module = "Work", config = { suffix = "!" } }"#;
    assert_reported(
        &CHAIN.replace(work, r#"work = { module = "Dec" }"#),
        "node `work`: a decode module can only be the root",
    );
    assert_reported(
        &CHAIN.replace(work, r#"work = { module = "Err" }"#),
        "node `work`: a terminal module can only be the plan's terminal",
    );
    assert_reported(
        &CHAIN.replace(r#"error  = { module = "Err" }"#, r#"error = { module = "Work" }"#),
        "node `error`: the terminal must be a terminal module, `Work` is a module",
    );
    assert_reported(
        &CHAIN.replace(r#"encode = { module = "Enc" }"#, r#"encode = { module = "Work" }"#),
        "plan `echo`: the plan has no encode node",
    );
}

#[test]
fn labelled_links_belong_to_branches_and_branches_need_labels() {
    assert_reported(
        &CHAIN.replace(r#""decode -> work""#, r#""decode -> work : x""#),
        "node `decode`: has labelled links, so it must be a branch or multibranch module, `Dec` is a decode",
    );
    let work = r#"work   = { module = "Work", config = { suffix = "!" } }"#;
    assert_reported(
        &CHAIN.replace(work, r#"work = { module = "Pick" }"#),
        "node `work`: links out of a branch must carry labels",
    );
    // A branch at the end of a detached path has nowhere to go.
    let text = CHAIN
        .replace(r#""work -> encode""#, r#""work -> encode", "decode -> pick""#)
        .replace(r#"error  = { module = "Err" }"#, "error = { module = \"Err\" }\npick = { module = \"Pick\" }");
    assert_reported(&text, "node `pick`: a branch needs at least one labelled link");
}

#[test]
fn plans_files_that_cannot_be_read_name_the_path() {
    let err = PlansFile::load("/nonexistent/plans.toml").unwrap_err().to_string();
    assert!(err.contains("/nonexistent/plans.toml"), "{err}");
}

// ------------------------------------------------------------ written once

#[test]
fn no_write_may_follow_an_engraving() {
    // Writing, erasing, or engraving again after `w` engraved it.
    for (module, verb) in [("Work", "writes"), ("Draft", "writes"), ("Clear", "erases"), ("Fold", "erases")] {
        let e = flow_errors(
            r#""decode -> w", "w -> c", "c -> encode""#,
            &format!("w = {{ module = \"Work\" }}\nc = {{ module = \"{module}\" }}"),
        );
        assert_eq!(
            e[0],
            format!(
                "plan `p`, node `c`: {verb} `result_text` after `w` engraved it (make every write of it `tentative`, \
                 or engrave it only once)"
            ),
            "{module}: {e:?}"
        );
    }
    // Further on too, past a fork and its join.
    let e = flow_errors(
        r#""decode -> w", "w -> a", "w -> b", "a -> j", "b -> j", "j -> c", "c -> encode""#,
        "w = { module = \"Work\" }\na = { module = \"Noop\" }\nb = { module = \"Noop\" }\nj = { module = \"J\" }\n\
         c = { module = \"Clear\" }",
    );
    assert!(e[0].contains("node `c`: erases `result_text` after `w` engraved it"), "{e:?}");
}

#[test]
fn writes_that_can_run_together_and_meet_are_rejected_when_one_engraves() {
    // Two fork paths: engrave and erase, engrave twice, engrave and write
    // tentatively. Each pair meets at `j`.
    for other in ["Clear", "Work", "Draft"] {
        let e = flow_errors(
            r#""decode -> w", "decode -> v", "w -> j", "v -> j", "j -> encode""#,
            &format!("w = {{ module = \"Work\" }}\nv = {{ module = \"{other}\" }}\nj = {{ module = \"J\" }}"),
        );
        // Reported at the other writer; between two engravings, at the
        // later one in run order.
        let (at, engraver, verb) = match other {
            "Clear" => ("v", "w", "erases"),
            "Work" => ("w", "v", "writes"),
            _ => ("v", "w", "writes"),
        };
        assert_eq!(
            e[0],
            format!(
                "plan `p`, node `{at}`: {verb} `result_text`, which `{engraver}` engraves; both can run in one \
                 request, and their paths meet at `j` (make every write of it `tentative`, or engrave it only once)"
            ),
            "{other}: {e:?}"
        );
    }
    // Through a branch inside one of the paths: still both can run.
    let e = flow_errors(
        r#""decode -> w", "decode -> pick", "pick -> v : x", "pick -> n : y", "w -> j", "v -> j", "n -> j",
           "j -> encode""#,
        "w = { module = \"Work\" }\npick = { module = \"Pick\" }\nv = { module = \"Work\" }\nn = { module = \"Noop\" }\n\
         j = { module = \"J\" }",
    );
    assert!(e.iter().any(|m| m.contains("node `w`: writes `result_text`, which `v` engraves")), "{e:?}");
}

#[test]
fn engravings_that_never_meet_in_one_request_are_fine() {
    // Arms of one branch: one runs.
    let e = flow_errors(
        r#""decode -> pick", "pick -> a : x", "pick -> b : y", "a -> encode", "b -> encode""#,
        "pick = { module = \"Pick\" }\na = { module = \"Work\" }\nb = { module = \"Work\" }",
    );
    assert!(e.is_empty(), "{e:?}");
    // A detached path: its map never merges back.
    let e = flow_errors(
        r#""decode -> w", "decode -> v", "w -> encode""#,
        "w = { module = \"Work\" }\nv = { module = \"Work\" }",
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn tentative_writes_and_erasures_may_come_before_the_engraving() {
    // Written, erased, written again, then engraved: `encode` can rely on it.
    let e = flow_errors(
        r#""decode -> d", "d -> c", "c -> d2", "d2 -> w", "w -> encode""#,
        "d = { module = \"Draft\" }\nc = { module = \"Clear\" }\nd2 = { module = \"Draft\" }\nw = { module = \"Work\" }",
    );
    assert!(e.is_empty(), "{e:?}");
    // Without the engraving, nothing makes it sure to be there.
    let e = flow_errors(
        r#""decode -> d", "d -> c", "c -> d2", "d2 -> encode""#,
        "d = { module = \"Draft\" }\nc = { module = \"Clear\" }\nd2 = { module = \"Draft\" }",
    );
    assert!(e[0].contains("node `encode`: reads `result_text`"), "{e:?}");
    // Fork paths writing it tentatively, settled by a join that engraves it.
    let e = flow_errors(
        r#""decode -> a", "decode -> b", "a -> j", "b -> j", "j -> encode""#,
        "a = { module = \"Draft\" }\nb = { module = \"Draft\" }\nj = { module = \"Settle\" }",
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn a_write_before_the_engraving_may_not_go_round_it_to_a_join() {
    // `d` writes it, `s` engraves it after `d`, but `d`'s path also goes
    // straight to `j`, where the two values meet.
    let e = flow_errors(
        r#""decode -> d", "decode -> s", "d -> s", "d -> j", "s -> j", "j -> encode""#,
        "d = { module = \"Draft\" }\ns = { module = \"Settle\" }\nj = { module = \"J\" }",
    );
    assert_eq!(
        e,
        ["plan `p`, node `d`: writes `result_text` before `s` engraves it, and its value also goes round `s` to \
          meet the engraved one at `j` (make every write of it `tentative`, or engrave it only once)"]
    );
    // `s` runs even when `pick` sends `d`'s path round it: `a` reaches `s`
    // too. So both values can arrive at `j` in one request.
    let links = r#""decode -> d", "decode -> a", "d -> pick", "pick -> x : x", "pick -> j : y", "a -> s", "x -> s",
                   "s -> j", "j -> encode""#;
    let nodes = "d = { module = \"Draft\" }\na = { module = \"Noop\" }\npick = { module = \"Pick\" }\n\
                 x = { module = \"Noop\" }\ns = { module = \"Settle\" }\nj = { module = \"J\" }";
    let e = flow_errors(links, nodes);
    assert!(e.iter().any(|m| m.contains("node `d`: writes `result_text` before `s` engraves it")), "{e:?}");
    // Without `a`, only `d`'s path leads to `s`: through arm `x` it is
    // engraved, through arm `y` it isn't, and the two never meet.
    let e = flow_errors(
        r#""decode -> d", "d -> pick", "pick -> s : x", "pick -> y : y", "s -> j", "y -> j", "j -> encode""#,
        "d = { module = \"Draft\" }\npick = { module = \"Pick\" }\ns = { module = \"Work\" }\ny = { module = \"Noop\" }\n\
         j = { module = \"J\" }",
    );
    assert!(!e.iter().any(|m| m.contains("engrave")), "{e:?}");
}

#[test]
fn a_value_goes_round_the_engraving_through_a_join_that_may_continue_without_it() {
    // `f` is a partial join: it may continue with `d`'s path before `s`'s
    // arrives, so `d`'s value goes on through `x` and meets `s`'s at `j2`.
    let links = r#""decode -> a", "decode -> d", "d -> s", "a -> j1", "s -> j1", "d -> f", "s -> f", "f -> x",
                   "j1 -> j2", "x -> j2", "j2 -> encode""#;
    let nodes = |f: &str| {
        format!(
            "a = {{ module = \"Noop\" }}\nd = {{ module = \"Draft\" }}\ns = {{ module = \"Work\" }}\n\
             j1 = {{ module = \"J\" }}\nf = {{ module = \"{f}\" }}\nx = {{ module = \"Noop\" }}\nj2 = {{ module = \"J\" }}"
        )
    };
    let e = flow_errors(links, &nodes("First"));
    assert!(
        e.iter().any(|m| m.contains(
            "node `d`: writes `result_text` before `s` engraves it, and its value also \
                                         goes round `s` to meet the engraved one at `j2`"
        )),
        "{e:?}"
    );
    // A join that waits for every path takes `s`'s value: nothing goes round.
    let e = flow_errors(links, &nodes("J"));
    assert!(!e.iter().any(|m| m.contains("engrave")), "{e:?}");

    // The same when a branch after `s` may send its path away from `k`:
    // then `k` continues with `d`'s value alone, which meets `s`'s at `j`.
    let e = flow_errors(
        r#""decode -> d", "decode -> z", "d -> s", "d -> k", "s -> pick", "pick -> k : x", "pick -> y : y",
           "k -> j", "y -> j", "z -> j", "j -> encode""#,
        "d = { module = \"Draft\" }\nz = { module = \"Noop\" }\ns = { module = \"Work\" }\nk = { module = \"J\" }\n\
         pick = { module = \"Pick\" }\ny = { module = \"Noop\" }\nj = { module = \"J\" }",
    );
    assert!(
        e.iter().any(|m| m.contains(
            "node `d`: writes `result_text` before `s` engraves it, and its value also \
                                         goes round `s` to meet the engraved one at `j`"
        )),
        "{e:?}"
    );
}

#[test]
fn a_partial_join_passes_on_one_value_whichever_paths_it_continues_with() {
    // `f` continues with `j1`'s path, carrying `d`'s value, or with `s`'s,
    // carrying the engraved one. Both links into `j3` come from `f`, one
    // through `j2`, so they bring the same value: nothing clashes.
    let e = flow_errors(
        r#""decode -> d", "decode -> a", "d -> j1", "a -> j1", "j1 -> s", "j1 -> f", "s -> f", "a -> b",
           "b -> j2", "f -> j2", "f -> j3", "j2 -> j3", "j3 -> encode""#,
        "d = { module = \"Draft\" }\na = { module = \"Noop\" }\nj1 = { module = \"J\" }\ns = { module = \"Work\" }\n\
         f = { module = \"First\" }\nb = { module = \"Noop\" }\nj2 = { module = \"J\" }\nj3 = { module = \"J\" }",
    );
    assert!(!e.iter().any(|m| m.contains("engrave")), "{e:?}");
}

#[test]
fn a_value_written_before_the_paths_part_is_no_change_where_they_meet() {
    // `d`'s value is in the map at `f`, where the paths part, so the path
    // through `x` brings no change to `j`: only `e`'s engraving does.
    let e = flow_errors(
        r#""decode -> d", "d -> f", "f -> e", "f -> x", "e -> j", "x -> j", "j -> encode""#,
        "d = { module = \"Draft\" }\nf = { module = \"Noop\" }\ne = { module = \"Work\" }\nx = { module = \"Noop\" }\n\
         j = { module = \"J\" }",
    );
    assert!(e.is_empty(), "{e:?}");
    // The same when `d` itself is where the paths part.
    let e = flow_errors(
        r#""decode -> d", "d -> e", "d -> j", "e -> j", "j -> encode""#,
        "d = { module = \"Draft\" }\ne = { module = \"Work\" }\nj = { module = \"J\" }",
    );
    assert!(e.is_empty(), "{e:?}");
}

#[test]
fn a_write_is_judged_with_each_choice_before_it_is_rejected() {
    // `d` writes it and `pick` decides: with `x`, `e` engraves it; with `y`,
    // `d`'s value goes round `e` through `j1`. Looked at once, both could
    // reach `j2`. But with `x`, `j1` gets only `decode`'s path, without
    // `d`'s value; with `y`, `e` doesn't run. So they never meet.
    let links = r#""decode -> d", "d -> pick", "pick -> e : x", "pick -> j1 : y", "decode -> j1", "e -> j2",
                   "j1 -> j2", "j2 -> encode""#;
    let nodes = "d = { module = \"Draft\" }\npick = { module = \"Pick\" }\ne = { module = \"Work\" }\n\
                 j1 = { module = \"J\" }\nj2 = { module = \"J\" }";
    let once = |e: Vec<String>| e.into_iter().filter(|m| m.contains("engrave")).collect::<Vec<_>>();
    assert_eq!(once(flow_errors(links, nodes)), Vec::<String>::new());
    // With the cases capped too low, it is rejected, and the message says why.
    let e = once(flow_errors_with(links, nodes, "choice_cases = 1"));
    assert_eq!(
        e,
        ["plan `p`, node `d`: writes `result_text` before `e` engraves it, and its value also goes round `e` to \
          meet the engraved one at `j2` (stopped after `choice_cases` = 1 cases of branch choices; raise it, or \
          make every write of it `tentative`, or engrave it only once)"]
    );
    // With no cases tried, the quick rules alone decide.
    assert_eq!(once(flow_errors_with(links, nodes, "choice_cases = 0")).len(), 1);
}

#[test]
fn a_case_judges_changes_against_the_joins_owner_in_the_whole_plan() {
    // With `x`, `d` writes it and forks: `e` engraves it, and `d`'s value
    // also goes straight to `j`. In what that case leaves, `d` looks like
    // `j`'s owner, so its value would look unchanged. But at run time `j`
    // merges against `pick`, its owner in the whole plan, where the key
    // isn't written: both values are changes, and they meet.
    let e = flow_errors(
        r#""decode -> pick", "pick -> d : x", "pick -> e : y", "d -> e", "d -> j", "e -> j", "j -> encode""#,
        "pick = { module = \"Pick\" }\nd = { module = \"Draft\" }\ne = { module = \"Work\" }\nj = { module = \"J\" }",
    );
    assert!(e.iter().any(|m| m.contains("node `d`: writes `result_text` before `e` engraves it")), "{e:?}");
}
