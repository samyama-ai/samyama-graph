//! Prep and check a reviewable entity-mapping file (#319).
//!
//! ```text
//! # Prep: read distinct values of the given fields, cluster them, write a file
//! # in which every entry is `decision: pending`.
//! cargo run --release --example entity_mapping -- prep \
//!     --snap faers=~/samyama/faers-full.sgsnap --snap chembl=~/samyama/chembl.sgsnap \
//!     --field Drug.name --field Drug.pref_name \
//!     [--previous reviewed.yaml]            # keep the decisions already made
//!     [--propose-cmd "my-llm-adapter --x"]  # optional: proposals for the residual
//!     [--model MODEL_ID] [--prompt-version 3] [--batch-size 200]
//!     --out map.yaml
//!
//! # Validate: what the accepted entries would do to these snapshots, without importing.
//! cargo run --release --example entity_mapping -- validate \
//!     --snap faers=... --snap chembl=... --mapping map.yaml [--mapping overrides.yaml]
//! ```
//!
//! The merge itself is `unified_benchmark --mapping map.yaml ...`: it imports
//! with only the accepted entries applied and prints the mappings' digest.
//!
//! `--propose-cmd` is split on whitespace (no shell quoting). The command reads
//! `{"label": ..., "terms": [...]}` on stdin and prints a JSON array of
//! proposals; see `samyama::snapshot::mapping::CommandProposer`. Without it
//! prep uses only deterministic matchers and calls nothing.

use std::path::PathBuf;

use samyama::snapshot::mapping::{
    prepare, CommandProposer, FieldSpec, MappingFile, MappingProposer, MappingSet, Validator,
    Vocabulary,
};

fn values<'a>(args: &'a [String], flag: &str) -> Result<Vec<&'a str>, String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == flag {
            match args.get(i + 1) {
                Some(v) if !v.starts_with("--") => out.push(v.as_str()),
                _ => return Err(format!("{flag} needs a value")),
            }
            i += 1;
        }
        i += 1;
    }
    Ok(out)
}

fn value<'a>(args: &'a [String], flag: &str) -> Result<Option<&'a str>, String> {
    Ok(values(args, flag)?.pop())
}

fn snaps(args: &[String]) -> Result<Vec<(String, PathBuf)>, String> {
    let mut out = Vec::new();
    for v in values(args, "--snap")? {
        let (name, path) = v
            .split_once('=')
            .ok_or_else(|| format!("--snap needs NAME=PATH, got `{v}`"))?;
        if name.is_empty() || path.is_empty() {
            return Err(format!("--snap needs NAME=PATH, got `{v}`"));
        }
        out.push((name.to_string(), PathBuf::from(path)));
    }
    if out.is_empty() {
        return Err("give at least one --snap NAME=PATH".into());
    }
    Ok(out)
}

fn open(path: &PathBuf) -> Result<std::io::BufReader<std::fs::File>, Box<dyn std::error::Error>> {
    let f =
        std::fs::File::open(path).map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    Ok(std::io::BufReader::new(f))
}

fn prep(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let sources = snaps(args)?;
    let fields: Vec<FieldSpec> = values(args, "--field")?
        .into_iter()
        .map(FieldSpec::parse)
        .collect::<Result<_, _>>()?;
    if fields.is_empty() {
        return Err("give at least one --field Label.key".into());
    }
    let out = value(args, "--out")?.ok_or("--out FILE is required")?;

    let mut vocab = Vocabulary::new();
    for (name, path) in &sources {
        let n = vocab.add_snapshot(name, open(path)?, &fields)?;
        eprintln!(
            "{name}: {n} nodes read, {} distinct values so far",
            vocab.len()
        );
    }

    let proposer: Option<CommandProposer> = match value(args, "--propose-cmd")? {
        None => None,
        Some(cmd) => {
            let mut parts = cmd.split_whitespace().map(str::to_string);
            let program = parts.next().ok_or("--propose-cmd is empty")?;
            Some(CommandProposer {
                program,
                args: parts.collect(),
                model: value(args, "--model")?.map(str::to_string),
                prompt_version: value(args, "--prompt-version")?
                    .map(str::parse)
                    .transpose()?,
                batch_size: value(args, "--batch-size")?
                    .map(str::parse)
                    .transpose()?
                    .unwrap_or(200),
            })
        }
    };
    let result = prepare(&vocab, proposer.as_ref().map(|p| p as &dyn MappingProposer))?;
    let mut file = result.file;
    if let Some(prev) = value(args, "--previous")? {
        let previous = MappingFile::read(prev.as_ref())?;
        let carried = file.carry_over_reviews(&previous);
        eprintln!("{carried} decisions carried over from {prev}");
    }
    file.write(out.as_ref())?;
    eprintln!(
        "{} entity mappings written to {out} (all new ones pending); {} values left unclustered; {} proposed members dropped",
        file.entity_mappings.len(),
        result.residual,
        result.dropped_members
    );
    Ok(())
}

fn validate(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let sources = snaps(args)?;
    let paths = values(args, "--mapping")?;
    if paths.is_empty() {
        return Err("give at least one --mapping FILE".into());
    }
    let set = MappingSet::from_paths(&paths)?;
    let index = set.index()?;
    println!("mapping digest: {}", set.digest());
    let mut v = Validator::new(&index);
    for (name, path) in &sources {
        v.add_snapshot(name, open(path)?)?;
    }
    print!("{}", v.report());
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() == 1 {
        eprintln!("SKIP: entity_mapping needs a subcommand (prep or validate) and input CSVs");
        return;
    }
    let result = match args.get(1).map(String::as_str) {
        Some("prep") => prep(&args[2..]),
        Some("validate") => validate(&args[2..]),
        _ => Err("usage: entity_mapping prep|validate ... (see the file header)".into()),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(2);
    }
}
