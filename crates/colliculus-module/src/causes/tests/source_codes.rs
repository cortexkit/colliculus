use super::*;
use std::path::Path;
use syn::{visit::Visit, Expr, Lit, Member};

// These are protocol bookkeeping, not a way for a person to solve a problem.
const BOOKKEEPING: &[&str] = &[
    // Reused or out-of-sequence IDs are defects in the calling program.
    "call_id_reuse",
    "client_job_id_reuse",
    "stream_id_reuse",
    "stream_seq_mismatch",
    // These describe internal worker and usage-feed state, not the work's outcome.
    "admission_missing",
    "attempt_already_started",
    "attempt_not_started",
    "attempt_stopped",
    "invalid_usage_record",
    "job_not_done",
    "job_not_running",
    "job_not_terminal",
    "usage_unavailable",
    "work_not_running",
    // Accounting failures in tool jobs are answered by the tool provider.
    "attempt_accounting_failed",
    // Late frames on a closed stream and explicit caller cancellations stop the transport.
    "cancelled",
    "stream_closed",
];

#[derive(Default)]
struct CodeSources {
    constants: BTreeMap<String, String>,
    codes: BTreeSet<String>,
    constant_uses: BTreeSet<String>,
}

impl CodeSources {
    fn code(&mut self, expr: &Expr) {
        match expr {
            Expr::Lit(expr) => {
                if let Lit::Str(value) = &expr.lit {
                    self.codes.insert(value.value());
                }
            }
            Expr::MethodCall(expr)
                if matches!(
                    expr.method.to_string().as_str(),
                    "into" | "to_owned" | "to_string"
                ) =>
            {
                self.code(&expr.receiver)
            }
            Expr::Reference(expr) => self.code(&expr.expr),
            Expr::Path(expr) => {
                if let Some(last) = expr.path.segments.last() {
                    let name = last.ident.to_string();
                    if name
                        .bytes()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
                    {
                        self.constant_uses.insert(name);
                    }
                }
            }
            _ => {}
        }
    }
}

impl<'ast> Visit<'ast> for CodeSources {
    fn visit_item_const(&mut self, item: &'ast syn::ItemConst) {
        if let Expr::Lit(expr) = item.expr.as_ref() {
            if let Lit::Str(value) = &expr.lit {
                self.constants.insert(item.ident.to_string(), value.value());
            }
        }
        syn::visit::visit_item_const(self, item);
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let Expr::Path(function) = call.func.as_ref() {
            let mut names = function.path.segments.iter().rev();
            let name = names.next().map(|name| name.ident.to_string());
            let owner = names.next().map(|name| name.ident.to_string());
            let producer = match name.as_deref() {
                Some("new") => {
                    matches!(owner.as_deref(), Some("Refusal" | "Failure" | "CheckError"))
                }
                Some("permanent") => call.args.len() == 1,
                Some("refusal" | "refuse" | "field_error" | "failure" | "unavailable") => true,
                _ => false,
            };
            if producer {
                if let Some(code) = call.args.first() {
                    self.code(code);
                }
            }
        }
        syn::visit::visit_expr_call(self, call);
    }

    fn visit_expr_assign(&mut self, assign: &'ast syn::ExprAssign) {
        if let Expr::Field(field) = assign.left.as_ref() {
            if matches!(&field.member, Member::Named(name) if name == "code") {
                self.code(&assign.right);
            }
        }
        syn::visit::visit_expr_assign(self, assign);
    }

    fn visit_local(&mut self, local: &'ast syn::Local) {
        // The vendor classifier builds (code, message, class, retry) tuples.
        if let syn::Pat::Tuple(tuple) = &local.pat {
            if matches!(tuple.elems.first(), Some(syn::Pat::Ident(pat)) if pat.ident == "code") {
                if let Some(init) = &local.init {
                    if let Expr::Match(classifier) = init.expr.as_ref() {
                        for arm in &classifier.arms {
                            if let Expr::Tuple(fields) = arm.body.as_ref() {
                                self.code(fields.elems.first().expect("code tuple has a code"));
                            }
                        }
                    }
                }
            }
        }
        syn::visit::visit_local(self, local);
    }

    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        if !item.attrs.iter().any(|attr| {
            attr.path().is_ident("cfg")
                && attr
                    .parse_args::<syn::Path>()
                    .is_ok_and(|path| path.is_ident("test"))
        }) {
            syn::visit::visit_item_mod(self, item);
        }
    }
}

fn scan(path: &Path, collector: &mut CodeSources) {
    for entry in path.read_dir().unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if path.is_dir() {
            // These directories serve tools, local operator builds or test fakes,
            // not the app management route in the released program.
            if !matches!(
                name,
                "tests" | "media_tool_tests" | "eval" | "media_tools" | "fake" | "causes"
            ) {
                scan(&path, collector);
            }
        } else if name.ends_with(".rs")
            && !name.ends_with("_tests.rs")
            && !matches!(name, "tests.rs" | "fake.rs" | "causes.rs")
        {
            let file = std::fs::read_to_string(path).unwrap();
            collector.visit_file(&syn::parse_file(&file).unwrap());
        }
    }
}

#[test]
fn causes_cover_the_codes_sent_by_management_sources() {
    let module = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut source = CodeSources::default();
    scan(&module.join("src"), &mut source);
    scan(&module.join("../colliculus-core/src"), &mut source);

    // Include errors from the Media and Spending Tracker contract crates.
    use cortexkit_role_media::errors;
    source.codes.extend([
        errors::PRIVACY_LOCAL_ONLY.to_owned(),
        errors::PROTOCOL_UNSUPPORTED.to_owned(),
        errors::offer_sdp_invalid().code,
        errors::purpose_unsupported().code,
        // check_object_facts forwards this code through the object store.
        "object_mismatch".to_owned(),
    ]);
    source.constants.insert(
        "SPEND_LIMIT_REACHED".into(),
        errors::SPEND_LIMIT_REACHED.into(),
    );
    source.constants.insert(
        "SPENDING_UNSETTLED".into(),
        errors::SPENDING_UNSETTLED.into(),
    );
    for name in source.constant_uses {
        let code = source
            .constants
            .get(&name)
            .unwrap_or_else(|| panic!("unresolved refusal code constant: {name}"));
        source.codes.insert(code.clone());
    }
    assert!(
        source.codes.len() > 45,
        "the source check must exercise all producers"
    );
    let missing: Vec<_> = source
        .codes
        .iter()
        .filter(|code| {
            let refusal = refusal(code, json!({"class":"permanent"}));
            for_refusal(&refusal, Context::default()).is_none()
                && !BOOKKEEPING.contains(&code.as_str())
        })
        .collect();
    assert!(missing.is_empty(), "codes with no cause: {missing:?}");
}
