use std::path::Path;

use proc_macro2::{TokenStream, TokenTree};
use syn::visit::Visit;

fn test_only(attributes: &[syn::Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        attribute.path().is_ident("cfg")
            && attribute
                .parse_args::<syn::Path>()
                .is_ok_and(|path| path.is_ident("test"))
    })
}

#[derive(Default)]
struct ExplicitIdentity {
    found: bool,
}

impl ExplicitIdentity {
    fn tokens(&mut self, tokens: TokenStream) {
        for token in tokens {
            match token {
                TokenTree::Ident(ident) => self.visit_ident(&ident),
                TokenTree::Group(group) => self.tokens(group.stream()),
                TokenTree::Literal(literal) => self.literal(&literal.to_string()),
                _ => {}
            }
        }
    }

    fn literal(&mut self, value: &str) {
        self.found |= value
            .split(|character: char| !character.is_alphanumeric() && character != '_')
            .any(|token| token == "consumer_identity");
    }
}

impl<'ast> Visit<'ast> for ExplicitIdentity {
    fn visit_ident(&mut self, ident: &'ast proc_macro2::Ident) {
        self.found |= ident == "consumer_identity" || ident == "r#consumer_identity";
    }

    fn visit_lit_str(&mut self, literal: &'ast syn::LitStr) {
        self.literal(&literal.value());
    }

    fn visit_item(&mut self, item: &'ast syn::Item) {
        let attributes = match item {
            syn::Item::Const(item) => &item.attrs,
            syn::Item::Enum(item) => &item.attrs,
            syn::Item::ExternCrate(item) => &item.attrs,
            syn::Item::Fn(item) => &item.attrs,
            syn::Item::ForeignMod(item) => &item.attrs,
            syn::Item::Impl(item) => &item.attrs,
            syn::Item::Macro(item) => &item.attrs,
            syn::Item::Mod(item) => &item.attrs,
            syn::Item::Static(item) => &item.attrs,
            syn::Item::Struct(item) => &item.attrs,
            syn::Item::Trait(item) => &item.attrs,
            syn::Item::TraitAlias(item) => &item.attrs,
            syn::Item::Type(item) => &item.attrs,
            syn::Item::Union(item) => &item.attrs,
            syn::Item::Use(item) => &item.attrs,
            syn::Item::Verbatim(tokens) => return self.tokens(tokens.clone()),
            _ => panic!("unhandled Rust item in source contract"),
        };
        if !test_only(attributes) {
            syn::visit::visit_item(self, item);
        }
    }

    fn visit_impl_item(&mut self, item: &'ast syn::ImplItem) {
        let attributes = match item {
            syn::ImplItem::Const(item) => &item.attrs,
            syn::ImplItem::Fn(item) => &item.attrs,
            syn::ImplItem::Type(item) => &item.attrs,
            syn::ImplItem::Macro(item) => &item.attrs,
            syn::ImplItem::Verbatim(tokens) => return self.tokens(tokens.clone()),
            _ => panic!("unhandled Rust impl item in source contract"),
        };
        if !test_only(attributes) {
            syn::visit::visit_impl_item(self, item);
        }
    }

    fn visit_trait_item(&mut self, item: &'ast syn::TraitItem) {
        let attributes = match item {
            syn::TraitItem::Const(item) => &item.attrs,
            syn::TraitItem::Fn(item) => &item.attrs,
            syn::TraitItem::Type(item) => &item.attrs,
            syn::TraitItem::Macro(item) => &item.attrs,
            syn::TraitItem::Verbatim(tokens) => return self.tokens(tokens.clone()),
            _ => panic!("unhandled Rust trait item in source contract"),
        };
        if !test_only(attributes) {
            syn::visit::visit_trait_item(self, item);
        }
    }

    fn visit_foreign_item(&mut self, item: &'ast syn::ForeignItem) {
        let attributes = match item {
            syn::ForeignItem::Fn(item) => &item.attrs,
            syn::ForeignItem::Static(item) => &item.attrs,
            syn::ForeignItem::Type(item) => &item.attrs,
            syn::ForeignItem::Macro(item) => &item.attrs,
            syn::ForeignItem::Verbatim(tokens) => return self.tokens(tokens.clone()),
            _ => panic!("unhandled Rust foreign item in source contract"),
        };
        if !test_only(attributes) {
            syn::visit::visit_foreign_item(self, item);
        }
    }

    fn visit_macro(&mut self, item: &'ast syn::Macro) {
        syn::visit::visit_macro(self, item);
        self.tokens(item.tokens.clone());
    }
}

fn names_explicit_identity(source: &str) -> bool {
    let file = syn::parse_file(source).expect("valid Rust source");
    let mut visitor = ExplicitIdentity::default();
    visitor.visit_file(&file);
    visitor.found
}

fn check_sources(path: &Path, checked: &mut usize, violations: &mut Vec<String>) {
    for entry in std::fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if path.is_dir() {
            if name != "tests" {
                check_sources(&path, checked, violations);
            }
        } else if path.extension().is_some_and(|extension| extension == "rs")
            && name != "tests.rs"
            && !name.ends_with("_tests.rs")
            && !name.ends_with("_test.rs")
        {
            *checked += 1;
            if names_explicit_identity(&std::fs::read_to_string(&path).unwrap()) {
                violations.push(path.display().to_string());
            }
        }
    }
}

#[test]
fn shipped_sources_never_name_consumer_identity() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut checked = 0;
    let mut violations = Vec::new();
    for entry in std::fs::read_dir(crates).unwrap() {
        let source = entry.unwrap().path().join("src");
        if source.is_dir() {
            check_sources(&source, &mut checked, &mut violations);
        }
    }
    assert!(checked > 0, "source guard must inspect workspace sources");
    assert!(
        violations.is_empty(),
        "shipped code names consumer_identity; let the SDK bind the connection: {violations:?}"
    );
}

#[test]
fn source_guard_excludes_test_items_but_checks_following_code_and_macros() {
    assert!(!names_explicit_identity(
        "#[cfg(test)] mod tests { fn check() { options.consumer_identity; } }"
    ));
    assert!(!names_explicit_identity(
        "impl Client { #[cfg(test)] fn check() { options.consumer_identity; } }"
    ));
    assert!(names_explicit_identity(
        "#[cfg(test)] mod tests {} fn shipped() { options.consumer_identity; }"
    ));
    assert!(names_explicit_identity(
        "fn shipped() { configure!(consumer_identity: None); }"
    ));
    assert!(names_explicit_identity(
        "fn shipped() { options.r#consumer_identity; }"
    ));
    assert!(names_explicit_identity(
        "fn shipped() { json!({\"consumer_identity\": null}); }"
    ));
}
