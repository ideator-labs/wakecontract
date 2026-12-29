use std::env;
use std::fs;
use std::process;
use wakecontract::store::Store;

fn arg_val(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| w[1].clone())
}

fn has_flag(args: &[String], flag: &str) -> bool {
    args.iter().any(|a| a == flag)
}

fn usage() -> ! {
    eprintln!(
        "wakecontract — durable event-driven continuation engine for coding agents

Usage:
  wakecontract --db <path> sleep --objective <id> --contract <file> --checkpoint <json> --now <ms> [--crash-after-outbox] [--naive]
  wakecontract --db <path> reconcile
  wakecontract --db <path> watermark --source <name> --activated <ms> --watermark <ms>
  wakecontract --db <path> observe --source <name> --event <type> --ts <ms> --payload <json>
  wakecontract --db <path> eval --objective <id> --now <ms> [--naive]
  wakecontract --db <path> wakes --objective <id>
  wakecontract --db <path> ack --wake-id <id>
  wakecontract --db <path> status --objective <id>
  wakecontract --db <path> complete --objective <id>"
    );
    process::exit(2);
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() || has_flag(&args, "--help") || has_flag(&args, "-h") {
        usage();
    }
    let db_path = arg_val(&args, "--db").ok_or("missing --db <path>")?;
    let cmd = args
        .iter()
        .enumerate()
        .find(|(i, a)| {
            !a.starts_with("--")
                && (*i == 0 || !args[i - 1].starts_with("--"))
        })
        .map(|(_, s)| s.as_str())
        .ok_or("missing subcommand")?;

    let mut store = Store::open(&db_path)?;

    match cmd {
        "sleep" => {
            let objective = arg_val(&args, "--objective").ok_or("missing --objective")?;
            let contract_path = arg_val(&args, "--contract").ok_or("missing --contract")?;
            let checkpoint = arg_val(&args, "--checkpoint").unwrap_or_else(|| "{}".into());
            let now_ms: i64 = arg_val(&args, "--now")
                .ok_or("missing --now <ms>")?
                .parse()
                .map_err(|_| "invalid --now")?;
            let crash = has_flag(&args, "--crash-after-outbox");
            let naive = has_flag(&args, "--naive");
            let dsl = fs::read_to_string(&contract_path)
                .map_err(|e| format!("read contract '{}': {}", contract_path, e))?;
            let obj = store.sleep(&objective, &dsl, &checkpoint, now_ms, crash, naive)?;
            println!("{}", serde_json::to_string_pretty(&obj).unwrap());
        }
        "reconcile" => {
            let recovered = store.reconcile()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({ "recovered": recovered })).unwrap()
            );
        }
        "watermark" => {
            let source = arg_val(&args, "--source").ok_or("missing --source")?;
            let activated: i64 = arg_val(&args, "--activated")
                .ok_or("missing --activated <ms>")?
                .parse()
                .map_err(|_| "invalid --activated")?;
            let wm: i64 = arg_val(&args, "--watermark")
                .ok_or("missing --watermark <ms>")?
                .parse()
                .map_err(|_| "invalid --watermark")?;
            let res = store.set_watermark(&source, activated, wm)?;
            println!("{}", serde_json::to_string_pretty(&res).unwrap());
        }
        "observe" => {
            let source = arg_val(&args, "--source").ok_or("missing --source")?;
            let event = arg_val(&args, "--event").ok_or("missing --event")?;
            let ts: i64 = arg_val(&args, "--ts")
                .ok_or("missing --ts <ms>")?
                .parse()
                .map_err(|_| "invalid --ts")?;
            let payload = arg_val(&args, "--payload").ok_or("missing --payload <json>")?;
            let obs = store.observe(&source, &event, ts, &payload)?;
            println!("{}", serde_json::to_string_pretty(&obs).unwrap());
        }
        "eval" => {
            let objective = arg_val(&args, "--objective").ok_or("missing --objective")?;
            let now_ms: i64 = arg_val(&args, "--now")
                .ok_or("missing --now <ms>")?
                .parse()
                .map_err(|_| "invalid --now")?;
            let naive = has_flag(&args, "--naive");
            let report = store.eval(&objective, now_ms, naive)?;
            println!("{}", serde_json::to_string_pretty(&report).unwrap());
        }
        "wakes" => {
            let objective = arg_val(&args, "--objective").ok_or("missing --objective")?;
            let wakes = store.list_wakes(&objective, None)?;
            println!("{}", serde_json::to_string_pretty(&wakes).unwrap());
        }
        "ack" => {
            let wake_id = arg_val(&args, "--wake-id").ok_or("missing --wake-id")?;
            store.ack_wake(&wake_id)?;
            println!("{}", serde_json::json!({ "acked": wake_id }));
        }
        "status" => {
            let objective = arg_val(&args, "--objective").ok_or("missing --objective")?;
            let obj = store.get_objective(&objective)?;
            println!("{}", serde_json::to_string_pretty(&obj).unwrap());
        }
        "complete" => {
            let objective = arg_val(&args, "--objective").ok_or("missing --objective")?;
            let obj = store.complete_objective(&objective)?;
            println!("{}", serde_json::to_string_pretty(&obj).unwrap());
        }
        other => return Err(format!("unknown subcommand: {}", other)),
    }
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {}", e);
        process::exit(1);
    }
}
